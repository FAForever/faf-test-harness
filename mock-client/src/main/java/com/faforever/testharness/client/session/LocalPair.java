package com.faforever.testharness.client.session;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.faforever.testharness.client.config.IceAdapterFlavour;
import com.faforever.testharness.client.config.IceAdapterSettings;
import com.faforever.testharness.client.config.MockGameSettings;
import com.faforever.testharness.client.ice.AdapterConnections;
import com.faforever.testharness.client.ice.IceAdapterConnection;
import com.faforever.testharness.client.process.IceAdapterLaunchException;
import com.faforever.testharness.client.process.IceAdapterLauncher;
import com.faforever.testharness.client.process.LaunchIdentity;
import com.faforever.testharness.client.process.MockGameLaunchException;
import com.faforever.testharness.client.process.MockGameLauncher;
import com.faforever.testharness.shared.logging.LoggingSetup;
import com.faforever.testharness.shared.process.SubprocessManager;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Two players on one machine with no lobby: two adapters, two mock games, and this class in the
 * lobby server's place (the {@code pair} subcommand).
 *
 * <p>A {@code session} needs a FAF lobby and an account per peer. The adapter's own path does not:
 * what the lobby contributes is telling each game who hosts, who joins and whom to connect to, and,
 * for the Java adapter, relaying ICE candidates. This class does both itself, so an adapter can be
 * driven through a full two-player connection and a stretch of game traffic with nothing but the
 * adapter binary, mock-game, and, for faf-pioneer, a faf-icebreaker that accepts the two tokens.
 *
 * <p>What it asserts, in order, each with a stage name in the verdict line:
 *
 * <ol>
 *   <li>{@code launch}: both adapters started and their client links came up.
 *   <li>{@code lobby}: both games reached {@code GameState Lobby}.
 *   <li>{@code connected}: each adapter reported the other player connected ({@code onConnected},
 *       which for pioneer is its {@code peer.state Connected} lifecycle line).
 *   <li>{@code traffic}: each game received the other's datagrams with an advancing sequence, as
 *       {@code session} checks it ({@link TrafficEvidence}).
 *   <li>{@code stutter}: after {@code duration} more of traffic, the games are stopped, and each
 *       game's {@code peer traffic summary} line is reported. With a gap limit, a direction whose
 *       longest gap between arrivals exceeds it fails the run.
 * </ol>
 *
 * <p>The Java adapter's candidates are relayed between the two adapters directly ({@code onIceMsg}
 * from one becomes {@code iceMsg} on the other), which is what the lobby does for it. Pioneer
 * signals through faf-icebreaker on its own.
 */
public final class LocalPair {

    /** SLF4J logger. */
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(LocalPair.class);

    /** The map the host announces; mock-game does not read it. */
    private static final String MAP = "SCMP_001";

    /** The summary line mock-game logs per sender as it ends. */
    private static final Pattern SUMMARY =
            Pattern.compile("peer traffic summary: player=(\\d+) sender=(\\d+) .*");

    /** Group of the receiving player in {@link #SUMMARY}. */
    private static final int SUMMARY_RECEIVER = 1;

    /** Group of the sending player in {@link #SUMMARY}. */
    private static final int SUMMARY_SENDER = 2;

    /** {@code maxGapMs} in a summary line. */
    private static final Pattern MAX_GAP = Pattern.compile("maxGapMs=(\\d+)");

    /** {@code lastArrivalEpochMs} in a summary line. */
    private static final Pattern LAST_ARRIVAL = Pattern.compile("lastArrivalEpochMs=(\\d+)");

    /** How long one game command to an adapter may take. */
    private static final long COMMAND_TIMEOUT_SECONDS = 5;

    /** How often the traffic evidence is polled. */
    private static final long TRAFFIC_POLL_MILLIS = 200;

    /** Grace for each game to log its summary on SIGTERM. */
    private static final Duration GAME_STOP_GRACE = Duration.ofSeconds(5);

    /**
     * What one run is to do.
     *
     * @param flavour which adapter
     * @param adapterBinary the adapter binary
     * @param gameBinary the mock-game binary
     * @param gameId the game id both adapters are launched for (and pioneer's tokens name)
     * @param playerIds the two players' ids, host first
     * @param tokenFiles for pioneer, each player's access token file, host first; empty for java
     * @param base adapter settings every player shares: api root, extra args, log level
     * @param gameBase game settings every player shares: the traffic shape and faults
     * @param timeout how long the connection and the first traffic may take
     * @param duration how long the traffic runs once proven
     * @param maxGapMillis the longest gap between arrivals a direction may show, or negative for no
     *     limit
     */
    public record Plan(
            IceAdapterFlavour flavour,
            Path adapterBinary,
            Path gameBinary,
            int gameId,
            List<Integer> playerIds,
            List<Path> tokenFiles,
            IceAdapterSettings base,
            MockGameSettings gameBase,
            Duration timeout,
            Duration duration,
            long maxGapMillis) {}

    /**
     * How a run ended.
     *
     * @param passed whether every stage passed
     * @param line the verdict line, {@code pair: PASS ...} or {@code pair: FAIL <stage>: ...}
     * @param summaries each game's summary lines, as logged
     */
    public record Outcome(boolean passed, String line, List<String> summaries) {}

    /** One player's processes and link. */
    private static final class Player {
        /** The instance label, {@code A} for the host and {@code B} for the joiner. */
        private final String label;

        /** The player's id. */
        private final int id;

        /** The player's login. */
        private final String login;

        /** The client's link to the player's adapter. */
        private final IceAdapterConnection link;

        /** Completes once the player's game reported {@code GameState Lobby}. */
        private final CompletableFuture<Void> inLobby = new CompletableFuture<>();

        /** Completes per remote player once the adapter reported that link up. */
        private final Map<Long, CompletableFuture<Void>> connectedTo = new ConcurrentHashMap<>();

        /** The adapter process, once started. */
        private SubprocessManager adapter;

        /** The game process, once started. */
        private SubprocessManager game;

        Player(final String label, final int id, final IceAdapterConnection link) {
            this.label = label;
            this.id = id;
            this.login = "player" + id;
            this.link = link;
        }

        CompletableFuture<Void> connectedTo(final long remote) {
            return connectedTo.computeIfAbsent(remote, ignored -> new CompletableFuture<>());
        }

        MDC.MDCCloseable labelled() {
            return MDC.putCloseable(LoggingSetup.INSTANCE_MDC_KEY, label);
        }
    }

    /** Collects the games' summary lines from the log. */
    private static final class Summaries extends AppenderBase<ILoggingEvent> {
        /** The summary lines seen, without their log prefix. */
        private final List<String> lines = new java.util.concurrent.CopyOnWriteArrayList<>();

        @Override
        protected void append(final ILoggingEvent event) {
            String message = event.getFormattedMessage();
            int at = message == null ? -1 : message.indexOf("peer traffic summary:");
            if (at >= 0) {
                lines.add(message.substring(at));
            }
        }
    }

    /** The run's plan. */
    private final Plan plan;

    /**
     * Wall-clock end of the traffic measurement: the end of {@link Plan#duration()}, before any
     * process is stopped. {@code 0} until the run gets that far.
     */
    private volatile long measurementEndMillis;

    /**
     * Creates a run.
     *
     * @param plan what to run
     */
    public LocalPair(final Plan plan) {
        this.plan = plan;
    }

    /**
     * Whether this JVM logs the games' output at INFO, which the {@code traffic} stage reads. A
     * caller checks it once logging is configured, before any process starts.
     *
     * @return {@code true} if the games' traffic lines reach the log
     */
    public static boolean trafficCapturable() {
        return TrafficEvidence.capturable();
    }

    /**
     * Runs the pair and stops every process it started, on every path.
     *
     * @return the outcome
     * @throws InterruptedException if interrupted
     */
    public Outcome run() throws InterruptedException {
        TrafficEvidence traffic = new TrafficEvidence();
        Summaries summaries = new Summaries();
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Logger root = context.getLogger(Logger.ROOT_LOGGER_NAME);
        summaries.setContext(context);
        summaries.start();
        root.addAppender(summaries);
        traffic.attach();
        List<Player> players = new ArrayList<>();
        String failure;
        try {
            failure = drive(players, traffic);
        } finally {
            stop(players);
            traffic.detach();
            root.detachAppender(summaries);
            summaries.stop();
        }
        List<String> lines = List.copyOf(summaries.lines);
        if (failure == null) {
            failure = checkSummaries(players, lines);
        }
        if (failure != null) {
            return new Outcome(false, "pair: FAIL " + failure, lines);
        }
        return new Outcome(
                true,
                "pair: PASS "
                        + plan.flavour().id()
                        + " adapters connected players "
                        + plan.playerIds().get(0)
                        + " and "
                        + plan.playerIds().get(1)
                        + ", both games received each other's traffic",
                lines);
    }

    /**
     * Brings both players up and plays the lobby's part.
     *
     * @param players filled with the players as they are started, for {@link #stop}
     * @param traffic the games' traffic evidence
     * @return the failure as {@code <stage>: <detail>}, or {@code null}
     * @throws InterruptedException if interrupted
     */
    private String drive(final List<Player> players, final TrafficEvidence traffic)
            throws InterruptedException {
        long deadline = System.nanoTime() + plan.timeout().toNanos();
        for (int i = 0; i < 2; i++) {
            String label = String.valueOf((char) ('A' + i));
            Player player;
            try (MDC.MDCCloseable ignored =
                    MDC.putCloseable(LoggingSetup.INSTANCE_MDC_KEY, label)) {
                MultiPeerSession.AdapterPorts ports;
                try {
                    ports = MultiPeerSession.freeAdapterPorts();
                } catch (IOException e) {
                    return "launch: no free ports: " + e.getMessage();
                }
                // The connect may take what is left of the pair's budget, not the transport's
                // default window.
                player =
                        new Player(
                                label,
                                plan.playerIds().get(i),
                                AdapterConnections.forFlavour(
                                        plan.flavour(), ports.rpc(), remaining(deadline)));
                players.add(player);
                String failure = start(player, i, ports, deadline);
                if (failure != null) {
                    return failure;
                }
            }
        }
        Player host = players.get(0);
        Player joiner = players.get(1);
        if (plan.flavour() == IceAdapterFlavour.JAVA) {
            relayIce(host, joiner);
            relayIce(joiner, host);
        }
        for (Player player : players) {
            if (!await(player.inLobby, deadline)) {
                return "lobby: player " + player.id + "'s game did not reach GameState Lobby";
            }
        }
        LOG.info("pair: both games are in the lobby; {} hosts, {} joins", host.id, joiner.id);
        try {
            host.link.call("hostGame", MAP).get(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            joiner.link
                    .call("joinGame", host.login, host.id)
                    .get(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            host.link
                    .call("connectToPeer", joiner.login, joiner.id, true)
                    .get(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            return "lobby: a game command failed: " + e;
        }
        for (Player player : players) {
            Player other = player == host ? joiner : host;
            if (!await(player.connectedTo(other.id), deadline)) {
                return "connected: player "
                        + player.id
                        + "'s adapter never reported player "
                        + other.id
                        + " connected";
            }
        }
        LOG.info("pair: both adapters report the other player connected");
        while (System.nanoTime() < deadline
                && !(traffic.proven(host.id, joiner.id) && traffic.proven(joiner.id, host.id))) {
            Thread.sleep(TRAFFIC_POLL_MILLIS);
        }
        for (Player player : players) {
            Player other = player == host ? joiner : host;
            if (!traffic.proven(player.id, other.id)) {
                return "traffic: player "
                        + player.id
                        + "'s game did not receive player "
                        + other.id
                        + "'s traffic; seen "
                        + traffic.seen(player.id, other.id);
            }
        }
        LOG.info(
                "pair: traffic flows both ways; running {} s more before stopping the games",
                plan.duration().toSeconds());
        Thread.sleep(plan.duration().toMillis());
        measurementEndMillis = System.currentTimeMillis();
        for (Player player : players) {
            if (player.adapter != null && !player.adapter.isAlive()) {
                return "traffic: player "
                        + player.id
                        + "'s adapter exited during the run; exit code "
                        + player.adapter.exitCode().orElse(-1);
            }
        }
        return null;
    }

    /**
     * Starts one player's adapter and game.
     *
     * @param player the player
     * @param index its position, for its token file
     * @param ports its ports
     * @param deadline the {@link System#nanoTime()} by which the connection must be up
     * @return the failure, or {@code null}
     * @throws InterruptedException if interrupted
     */
    private String start(
            final Player player,
            final int index,
            final MultiPeerSession.AdapterPorts ports,
            final long deadline)
            throws InterruptedException {
        IceAdapterSettings base = plan.base();
        IceAdapterSettings settings =
                new IceAdapterSettings(
                        plan.adapterBinary(),
                        ports.rpc(),
                        ports.gpgnet(),
                        ports.lobby(),
                        plan.gameId(),
                        java.util.OptionalInt.of(player.id),
                        player.login,
                        base.logLevel(),
                        base.logFile(),
                        plan.flavour(),
                        base.icebreakerApiRoot(),
                        plan.tokenFiles().isEmpty()
                                ? Optional.empty()
                                : Optional.of(plan.tokenFiles().get(index)),
                        base.extraArgs());
        LaunchIdentity identity = new LaunchIdentity(player.id, player.login, plan.gameId());
        IceAdapterConnection link = player.link;
        link.registerNotification(
                "onGpgNetMessageReceived",
                node -> {
                    JsonNode params = node.path("params");
                    if ("GameState".equals(params.path(0).asText())
                            && "Lobby".equals(params.path(1).path(0).asText())) {
                        player.inLobby.complete(null);
                    }
                });
        link.registerNotification(
                "onConnected",
                node -> {
                    JsonNode params = node.path("params");
                    if (params.path(2).asBoolean(false)) {
                        player.connectedTo(params.path(1).asLong()).complete(null);
                    }
                });
        IceAdapterLauncher launcher = new IceAdapterLauncher(settings);
        try {
            link.prepareForLaunch(player.id, player.login);
            launcher.observeOutput(link::acceptAdapterOutput);
            player.adapter = launcher.start(identity);
        } catch (IOException | IceAdapterLaunchException e) {
            return "launch: player " + player.id + "'s adapter: " + e.getMessage();
        }
        try {
            CompletableFuture.anyOf(link.connect(), player.adapter.onExit())
                    .get(remaining(deadline).toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException e) {
            // Judged below.
        }
        if (!link.isOpen()) {
            return "launch: player "
                    + player.id
                    + "'s adapter link did not come up"
                    + (player.adapter.isAlive()
                            ? ""
                            : "; the adapter exited with code "
                                    + player.adapter.exitCode().orElse(-1));
        }
        if (plan.flavour() == IceAdapterFlavour.JAVA) {
            try {
                link.call("setLobbyInitMode", "normal")
                        .get(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                link.call("setIceServers", (Object) new Object[0])
                        .get(COMMAND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException | TimeoutException e) {
                return "launch: player " + player.id + "'s adapter refused its setup: " + e;
            }
        }
        MockGameSettings game = plan.gameBase();
        MockGameSettings settingsForGame =
                new MockGameSettings(
                        plan.gameBinary(),
                        ports.gpgnet(),
                        ports.lobby(),
                        plan.gameId(),
                        java.util.OptionalInt.of(player.id),
                        player.login,
                        -1,
                        game.mockGameUdpDropPercent(),
                        game.mockGameCrashAfterSeconds(),
                        Map.of(),
                        game.logLevel(),
                        game.logFile(),
                        game.sendIntervalMs(),
                        game.packetBytes(),
                        game.burstSize(),
                        game.burstIntervalMs());
        try {
            player.game = new MockGameLauncher(settingsForGame).start(identity);
        } catch (MockGameLaunchException e) {
            return "launch: player " + player.id + "'s game: " + e.getMessage();
        }
        return null;
    }

    /**
     * Relays one Java adapter's ICE messages to the other, as the lobby would.
     *
     * @param from the adapter whose {@code onIceMsg} is relayed
     * @param to the adapter that receives it as {@code iceMsg}
     */
    private static void relayIce(final Player from, final Player to) {
        from.link.registerNotification(
                "onIceMsg",
                node -> {
                    JsonNode payload = node.path("params").path(2);
                    String message = payload.isTextual() ? payload.asText() : payload.toString();
                    to.link.call("iceMsg", from.id, message);
                });
    }

    /**
     * Stops the games first, so each logs its summary while its adapter is still up, then the
     * adapters.
     *
     * @param players the players started so far
     */
    private static void stop(final List<Player> players) {
        for (Player player : players) {
            if (player.game != null) {
                try (MDC.MDCCloseable ignored = player.labelled()) {
                    player.game.terminate(GAME_STOP_GRACE);
                }
            }
        }
        for (Player player : players) {
            try (MDC.MDCCloseable ignored = player.labelled()) {
                player.link.close();
                if (player.adapter != null) {
                    player.adapter.terminate();
                }
            }
        }
    }

    /**
     * Checks that both games reported a summary for each other, and the gap limit if one is set.
     *
     * @param players the players
     * @param lines the summary lines
     * @return the failure, or {@code null}
     */
    private String checkSummaries(final List<Player> players, final List<String> lines) {
        for (Player player : players) {
            for (Player other : players) {
                if (other == player) {
                    continue;
                }
                Optional<String> line = summaryFor(lines, player.id, other.id);
                if (line.isEmpty()) {
                    return "stutter: player "
                            + player.id
                            + "'s game logged no traffic summary for player "
                            + other.id;
                }
                String stutter =
                        stutter(
                                plan.maxGapMillis(),
                                measurementEndMillis,
                                player.id,
                                other.id,
                                line.get());
                if (stutter != null) {
                    return stutter;
                }
            }
        }
        return null;
    }

    /**
     * Checks one direction's summary against the gap limit: its longest gap between arrivals, and
     * the silence from its last arrival to the end of the measurement, which {@code maxGapMs}
     * cannot show for a stream that stopped and never resumed. The teardown after that end is not
     * counted, since stopping one game silences the other.
     *
     * @param limitMillis the gap limit, or negative for none
     * @param endMillis the wall-clock end of the measurement, or {@code 0} if unknown
     * @param receiver the receiving player
     * @param sender the sending player
     * @param line the receiver's summary line for that sender
     * @return the failure, or {@code null}
     */
    static String stutter(
            final long limitMillis,
            final long endMillis,
            final long receiver,
            final long sender,
            final String line) {
        if (limitMillis < 0) {
            return null;
        }
        Matcher gap = MAX_GAP.matcher(line);
        if (gap.find() && Long.parseLong(gap.group(1)) > limitMillis) {
            return "stutter: player "
                    + receiver
                    + " went "
                    + gap.group(1)
                    + " ms without data from player "
                    + sender
                    + ", over the limit of "
                    + limitMillis
                    + " ms: "
                    + line;
        }
        Matcher last = LAST_ARRIVAL.matcher(line);
        if (endMillis > 0 && last.find()) {
            long silence = endMillis - Long.parseLong(last.group(1));
            if (silence > limitMillis) {
                return "stutter: player "
                        + receiver
                        + " had no data from player "
                        + sender
                        + " for the last "
                        + silence
                        + " ms of the run, over the limit of "
                        + limitMillis
                        + " ms: "
                        + line;
            }
        }
        return null;
    }

    private static Duration remaining(final long deadline) {
        return Duration.ofNanos(
                Math.max(TimeUnit.MILLISECONDS.toNanos(1), deadline - System.nanoTime()));
    }

    private static Optional<String> summaryFor(
            final List<String> lines, final long receiver, final long sender) {
        for (String line : lines) {
            Matcher matcher = SUMMARY.matcher(line);
            if (matcher.find()
                    && Long.parseLong(matcher.group(SUMMARY_RECEIVER)) == receiver
                    && Long.parseLong(matcher.group(SUMMARY_SENDER)) == sender) {
                return Optional.of(line);
            }
        }
        return Optional.empty();
    }

    private static boolean await(final CompletableFuture<Void> future, final long deadline)
            throws InterruptedException {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            return future.isDone();
        }
        try {
            future.get(left, TimeUnit.NANOSECONDS);
            return true;
        } catch (ExecutionException | TimeoutException e) {
            return false;
        }
    }
}
