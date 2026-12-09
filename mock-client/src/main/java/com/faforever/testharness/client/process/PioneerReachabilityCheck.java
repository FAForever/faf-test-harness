package com.faforever.testharness.client.process;

import com.faforever.testharness.client.config.IceAdapterSettings;
import com.faforever.testharness.client.ice.GpgNetWire;
import com.faforever.testharness.client.ice.PioneerAdapterConnection;
import com.faforever.testharness.client.process.IceReachabilityCheck.Result;
import com.faforever.testharness.client.process.IceReachabilityCheck.Verdict;
import com.faforever.testharness.shared.process.SubprocessManager;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@code ice-smoke} for faf-pioneer: launch it, prove the client's and the game's GPGNet links both
 * carry a message through it, tear it down.
 *
 * <p>Pioneer has no RPC to ask, so the proof is a round trip through it, the one every session
 * starts with:
 *
 * <ol>
 *   <li><b>Pre-flight.</b> The client port (pioneer's {@code --gpgnet-client-port}, the harness's
 *       {@code --ice-adapter-rpc-port}) and pioneer's GPGNet port must be free, so whatever answers
 *       later is the process this check started.
 *   <li><b>Launch</b>, with the client's GPGNet server already listening.
 *   <li><b>Client link.</b> Pioneer connects to the client's server once faf-icebreaker has given
 *       it a session for the game, so this phase also proves the access token, the API root and the
 *       icebreaker. A token the icebreaker refuses makes pioneer exit, and its last log lines,
 *       which reach the harness log, say why.
 *   <li><b>Game link.</b> A probe connects to pioneer's GPGNet port as the game does and says
 *       {@code GameState Idle}. The client side must see that frame forwarded, answer with {@code
 *       CreateLobby}, and the probe must receive that {@code CreateLobby} with the port rewritten
 *       to pioneer's own UDP proxy port: game to client and client to game, both through pioneer.
 * </ol>
 *
 * <p>The verdicts are {@link IceReachabilityCheck}'s, so {@code ice-smoke} reports both flavours
 * the same way. {@link Verdict#RPC_UNREACHABLE} here means pioneer never connected to the client's
 * server, {@link Verdict#GPGNET_UNCONFIRMED} that the round trip did not complete.
 */
public final class PioneerReachabilityCheck {

    /** SLF4J logger; the access token never passes through here. */
    private static final Logger LOG = LoggerFactory.getLogger(PioneerReachabilityCheck.class);

    /** Loopback, where pioneer serves its GPGNet port. */
    private static final String LOOPBACK = "127.0.0.1";

    /** Reserved after the client link for the game round trip. */
    private static final Duration GAME_PHASE_RESERVE = Duration.ofSeconds(5);

    /** Delay between attempts to reach pioneer's GPGNet port while it starts listening. */
    private static final Duration GAME_CONNECT_RETRY = Duration.ofMillis(100);

    /** Bound on one connect attempt to pioneer's GPGNet port. */
    private static final int GAME_CONNECT_TIMEOUT_MILLIS = 500;

    /** Slack on top of the client window for the wait on its future, which times itself out. */
    private static final long CONNECT_SLACK_MILLIS = 1000;

    /** Grace between SIGTERM and SIGKILL at teardown. */
    private static final Duration TEARDOWN_GRACE = Duration.ofSeconds(2);

    /** The adapter to launch, on which ports. */
    private final IceAdapterSettings settings;

    /** Wall-clock budget for the whole check. */
    private final Duration budget;

    /**
     * Creates a check bound to {@code settings}, to complete within {@code budget}.
     *
     * @param settings which pioneer to launch, on which ports, with which token; must not be {@code
     *     null}
     * @param budget total wall-clock budget; must be positive
     * @throws IllegalArgumentException if {@code budget} is not positive
     */
    public PioneerReachabilityCheck(final IceAdapterSettings settings, final Duration budget) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.budget = Objects.requireNonNull(budget, "budget");
        if (budget.isZero() || budget.isNegative()) {
            throw new IllegalArgumentException("budget must be positive; got " + budget);
        }
    }

    /**
     * Runs the check. Pioneer is stopped before this returns, on every path.
     *
     * @return the outcome, with a one-line detail naming the phase that decided it
     */
    public Result run() {
        long deadline = System.nanoTime() + budget.toNanos();
        for (int port : new int[] {settings.rpcPort(), settings.gpgNetPort()}) {
            String busy = IceReachabilityCheck.whyPortIsBusy(port);
            if (busy != null) {
                return new Result(
                        Verdict.PORTS_IN_USE,
                        "port pre-flight: port " + port + " is already in use (" + busy + ")");
            }
        }

        IceAdapterLauncher launcher = new IceAdapterLauncher(settings);
        LaunchIdentity identity = launcher.configIdentity();
        PioneerAdapterConnection client =
                new PioneerAdapterConnection(settings.rpcPort(), clientWindow(deadline));
        CompletableFuture<JsonNode> idleForwarded = new CompletableFuture<>();
        client.registerNotification(
                "onGpgNetMessageReceived",
                node -> {
                    JsonNode params = node.path("params");
                    if ("GameState".equals(params.path(0).asText())
                            && "Idle".equals(params.path(1).path(0).asText())) {
                        idleForwarded.complete(node);
                    }
                });
        try {
            client.prepareForLaunch(identity.playerId(), identity.login());
        } catch (IOException e) {
            client.close();
            return new Result(Verdict.PORTS_IN_USE, "client GPGNet server: " + e.getMessage());
        }
        launcher.observeOutput(client::acceptAdapterOutput);
        SubprocessManager adapter;
        try {
            adapter = launcher.start(identity);
        } catch (IceAdapterLaunchException e) {
            client.close();
            return new Result(Verdict.LAUNCH_FAILED, e.getMessage());
        }
        try {
            return probe(adapter, client, idleForwarded, deadline);
        } finally {
            client.close();
            adapter.terminate(TEARDOWN_GRACE);
            OptionalInt code = adapter.exitCode();
            LOG.info(
                    "ice-smoke: faf-pioneer stopped; exit code {}",
                    code.isPresent() ? code.getAsInt() : "unknown");
        }
    }

    /**
     * The client-link and game-link phases against a running pioneer.
     *
     * @param adapter the pioneer process
     * @param client the client's GPGNet server
     * @param idleForwarded completes when the client side sees the probe's {@code GameState Idle}
     * @param deadline nanoTime the check must finish by
     * @return the outcome
     */
    private Result probe(
            final SubprocessManager adapter,
            final PioneerAdapterConnection client,
            final CompletableFuture<JsonNode> idleForwarded,
            final long deadline) {
        Duration window = clientWindow(deadline);
        LOG.info(
                "ice-smoke: waiting for faf-pioneer to connect to the client on port {}"
                        + " (within {})",
                settings.rpcPort(),
                window);
        try {
            CompletableFuture.anyOf(client.connect(), adapter.onExit())
                    .get(window.toMillis() + CONNECT_SLACK_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Result(Verdict.INTERRUPTED, "client link: interrupted");
        } catch (ExecutionException | TimeoutException e) {
            // Judged below.
        }
        if (!client.isOpen()) {
            if (!adapter.isAlive()) {
                return exited(adapter, "client link");
            }
            return new Result(
                    Verdict.RPC_UNREACHABLE,
                    "client link: faf-pioneer did not connect to the client's GPGNet server on"
                            + " port "
                            + settings.rpcPort()
                            + " within "
                            + window
                            + " (adapter still running; it connects once faf-icebreaker gave it a"
                            + " session)");
        }
        return probeGame(adapter, idleForwarded, deadline);
    }

    /**
     * Connects to pioneer as the game, says {@code GameState Idle}, and waits for the round trip.
     *
     * @param adapter the pioneer process
     * @param idleForwarded completes when the client side sees the probe's frame
     * @param deadline nanoTime the check must finish by
     * @return the outcome
     */
    private Result probeGame(
            final SubprocessManager adapter,
            final CompletableFuture<JsonNode> idleForwarded,
            final long deadline) {
        Socket game = connectAsGame(adapter, deadline);
        if (game == null) {
            return adapter.isAlive()
                    ? new Result(
                            Verdict.GPGNET_UNREACHABLE,
                            "game link: nothing accepted on "
                                    + LOOPBACK
                                    + ":"
                                    + settings.gpgNetPort())
                    : exited(adapter, "game link");
        }
        try (Socket probe = game) {
            OutputStream out = probe.getOutputStream();
            out.write(GpgNetWire.encode(GpgNetWire.Frame.of("GameState", "Idle")));
            out.flush();
            Duration left = remaining(deadline);
            probe.setSoTimeout((int) Math.max(1, left.toMillis()));
            InputStream in = new BufferedInputStream(probe.getInputStream());
            GpgNetWire.Frame reply = GpgNetWire.read(in);
            if (!"CreateLobby".equals(reply.command()) || reply.args().size() < 2) {
                return new Result(
                        Verdict.GPGNET_UNCONFIRMED,
                        "game link: expected CreateLobby, got " + reply.command() + reply.args());
            }
            Object port = reply.args().get(1);
            if (!(port instanceof Integer udpPort) || udpPort <= 0) {
                return new Result(
                        Verdict.GPGNET_UNCONFIRMED,
                        "game link: CreateLobby reached the game without pioneer's UDP port: "
                                + reply.args());
            }
            idleForwarded.get(remaining(deadline).toMillis() + 1, TimeUnit.MILLISECONDS);
            if (!adapter.isAlive()) {
                return exited(adapter, "verdict");
            }
            return new Result(
                    Verdict.REACHABLE,
                    "faf-pioneer reachable: it connected to the client on port "
                            + settings.rpcPort()
                            + ", forwarded the game's GameState Idle from port "
                            + settings.gpgNetPort()
                            + ", and delivered CreateLobby with its UDP port "
                            + udpPort);
        } catch (SocketTimeoutException | TimeoutException e) {
            return new Result(
                    Verdict.GPGNET_UNCONFIRMED,
                    "game link: the GameState Idle / CreateLobby round trip through faf-pioneer"
                            + " did not complete within the budget");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Result(Verdict.INTERRUPTED, "game link: interrupted");
        } catch (IOException | ExecutionException e) {
            return adapter.isAlive()
                    ? new Result(Verdict.GPGNET_UNCONFIRMED, "game link: " + e.getMessage())
                    : exited(adapter, "game link");
        }
    }

    /**
     * Connects to pioneer's GPGNet port, retrying while it starts listening.
     *
     * @param adapter the pioneer process, to stop retrying once it is gone
     * @param deadline nanoTime the check must finish by
     * @return the connected socket, or {@code null}
     */
    private Socket connectAsGame(final SubprocessManager adapter, final long deadline) {
        while (adapter.isAlive() && remaining(deadline).compareTo(GAME_CONNECT_RETRY) > 0) {
            Socket socket = new Socket();
            try {
                socket.connect(
                        new InetSocketAddress(LOOPBACK, settings.gpgNetPort()),
                        GAME_CONNECT_TIMEOUT_MILLIS);
                return socket;
            } catch (IOException e) {
                try {
                    socket.close();
                    Thread.sleep(GAME_CONNECT_RETRY.toMillis());
                } catch (IOException ignored) {
                    // Nothing to close.
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return null;
                }
            }
        }
        return null;
    }

    private static Result exited(final SubprocessManager adapter, final String phase) {
        OptionalInt code = adapter.exitCode();
        return new Result(
                Verdict.ADAPTER_EXITED,
                phase
                        + ": faf-pioneer exited before the check completed"
                        + (code.isPresent() ? "; exit code " + code.getAsInt() : "")
                        + ". Its last log lines above say why; a refused access token or an"
                        + " unreachable --icebreaker-api-root ends it this way.");
    }

    /**
     * The client-link phase's window: what is left, less what the game phase needs.
     *
     * @param deadline nanoTime the check must finish by
     * @return the window
     */
    private static Duration clientWindow(final long deadline) {
        Duration left = remaining(deadline);
        Duration afterReserve = left.minus(GAME_PHASE_RESERVE);
        return afterReserve.isNegative() || afterReserve.isZero()
                ? left.dividedBy(2)
                : afterReserve;
    }

    private static Duration remaining(final long deadline) {
        long left = deadline - System.nanoTime();
        return left <= 0 ? Duration.ZERO : Duration.ofNanos(left);
    }
}
