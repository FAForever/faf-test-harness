package com.faforever.testharness.client.cli;

import ch.qos.logback.classic.Level;
import com.faforever.testharness.client.config.IceAdapterFlavour;
import com.faforever.testharness.client.config.IceAdapterSettings;
import com.faforever.testharness.client.config.MockClientCli;
import com.faforever.testharness.client.config.MockGameSettings;
import com.faforever.testharness.client.config.VersionProvider;
import com.faforever.testharness.client.session.LocalPair;
import com.faforever.testharness.shared.logging.LoggingSetup;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine.Command;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.ParentCommand;
import picocli.CommandLine.Spec;

/**
 * {@code pair} subcommand: two adapters and two mock games on this machine, connected to each other
 * with no lobby, and a verdict on the connection and on the traffic between the games.
 *
 * <p>The harness plays the lobby server's part ({@link LocalPair}), so the check needs no FAF
 * account. For faf-pioneer it needs a faf-icebreaker at {@code --icebreaker-api-root} and an access
 * token per player for the same game, whose {@code sub} is that player's id; a faf-icebreaker in
 * its dev profile accepts tokens signed with its published dev key.
 *
 * <p>Exit codes: {@link ExitCodes#OK} when both adapters reported each other connected, both games
 * received each other's traffic, and no direction went longer than {@code --max-arrival-gap-ms}
 * without data; {@link ExitCodes#RUNTIME} otherwise, after a {@code pair: FAIL <stage>: ...} line;
 * {@link ExitCodes#USAGE} for a bad invocation.
 */
@Command(
        name = "pair",
        mixinStandardHelpOptions = true,
        versionProvider = VersionProvider.class,
        exitCodeOnExecutionException = ExitCodes.RUNTIME,
        description =
                "Two adapters and two mock games on this machine, connected with no lobby: the "
                        + "harness plays the lobby. Passes when both adapters report each other "
                        + "connected and both games receive each other's traffic. Needs no FAF "
                        + "account; pioneer needs a faf-icebreaker and a token per player.")
public final class PairCommand implements Callable<Integer> {

    /** Picocli auto-injects the root command so the subcommand can read the populated config. */
    @ParentCommand private MockClientCli parent;

    /** Picocli auto-injects the active {@link CommandSpec} for scoped error reporting. */
    @Spec private CommandSpec spec;

    /** The two players' ids, host first. */
    @Option(
            names = "--player-ids",
            split = ",",
            defaultValue = "1,2",
            description =
                    "The two players' ids, host first (default: ${DEFAULT-VALUE}). With pioneer "
                            + "they must be the sub of each player's token.")
    private List<Integer> playerIds;

    /** Each pioneer's access token file, host first. */
    @Option(
            names = "--peer-ice-adapter-access-token-file",
            split = ",",
            description =
                    "Each player's access token file for pioneer, host first: two, for the "
                            + "--ice-adapter-game-id game. Repeat it or separate with commas.")
    private List<Path> tokenFiles = new ArrayList<>();

    /** How long the connection and the first traffic may take. */
    @Option(
            names = "--timeout-seconds",
            defaultValue = "90",
            description =
                    "Seconds the adapters may take to connect and the first traffic to flow "
                            + "(default: ${DEFAULT-VALUE}).")
    private int timeoutSeconds;

    /** How long the traffic runs once it flows both ways. */
    @Option(
            names = "--duration-seconds",
            defaultValue = "20",
            description =
                    "Seconds of game traffic after it flows both ways, before the games are "
                            + "stopped and their summaries read (default: ${DEFAULT-VALUE}).")
    private int durationSeconds;

    /** The longest gap between arrivals a direction may show. */
    @Option(
            names = "--max-arrival-gap-ms",
            defaultValue = "-1",
            description =
                    "Fail when either game went longer than this many milliseconds without data "
                            + "from the other, its summary's maxGapMs (default: ${DEFAULT-VALUE}, "
                            + "no limit).")
    private long maxArrivalGapMs;

    /**
     * Runs the pair.
     *
     * @return {@link ExitCodes#OK} on a pass, otherwise {@link ExitCodes#RUNTIME}
     * @throws ParameterException for a bad invocation, rendered as a usage error
     * @throws InterruptedException if interrupted
     */
    @Override
    public Integer call() throws InterruptedException {
        IceAdapterSettings adapter = parent.toValidatedAdapterSettings(spec, false);
        MockGameSettings game = parent.toValidatedGameSettings(spec);
        List<String> problems = new ArrayList<>();
        if (playerIds.size() != 2 || playerIds.get(0).equals(playerIds.get(1))) {
            problems.add("--player-ids needs two different ids; got " + playerIds);
        } else if (playerIds.stream().anyMatch(id -> id < 1)) {
            problems.add("--player-ids must be positive; got " + playerIds);
        }
        if (adapter.flavour() == IceAdapterFlavour.PIONEER) {
            if (tokenFiles.size() != 2) {
                problems.add(
                        "pioneer needs --peer-ice-adapter-access-token-file twice, one per player;"
                                + " got "
                                + tokenFiles.size());
            }
            for (Path file : tokenFiles) {
                if (!Files.isReadable(file)) {
                    problems.add("cannot read token file " + file);
                }
            }
        }
        if (timeoutSeconds < 1 || durationSeconds < 1) {
            problems.add("--timeout-seconds and --duration-seconds must be positive");
        }
        // The traffic stage reads the games' INFO progress lines, which no level above INFO logs.
        // Logback reads an unrecognised level as DEBUG.
        if (!Level.INFO.isGreaterOrEqual(Level.toLevel(game.logLevel(), Level.DEBUG))) {
            problems.add(
                    "--log-level must be INFO or finer for pair, which reads game traffic from the"
                            + " games' INFO lines; got "
                            + game.logLevel());
        }
        if (!Files.isRegularFile(game.binaryPath())) {
            problems.add("--mock-game-binary-path is not a file: " + game.binaryPath());
        }
        if (!problems.isEmpty()) {
            throw new ParameterException(spec.commandLine(), String.join("; ", problems));
        }
        MockClientCli.applyLoggingProperties(adapter);
        LoggingSetup.configure(MockClientCli.COMPONENT_NAME);
        Logger log = LoggerFactory.getLogger(PairCommand.class);
        if (!LocalPair.trafficCapturable()) {
            throw new ParameterException(
                    spec.commandLine(),
                    "this JVM does not log subprocess output at INFO, so game traffic cannot be"
                            + " seen; set LOG_LEVEL to INFO or finer");
        }

        LocalPair.Outcome outcome =
                new LocalPair(
                                new LocalPair.Plan(
                                        adapter.flavour(),
                                        adapter.binaryPath(),
                                        game.binaryPath(),
                                        adapter.gameId(),
                                        List.copyOf(playerIds),
                                        adapter.flavour() == IceAdapterFlavour.PIONEER
                                                ? List.copyOf(tokenFiles)
                                                : List.of(),
                                        adapter,
                                        game,
                                        Duration.ofSeconds(timeoutSeconds),
                                        Duration.ofSeconds(durationSeconds),
                                        maxArrivalGapMs))
                        .run();
        for (String summary : outcome.summaries()) {
            log.info("pair: {}", summary);
        }
        if (outcome.passed()) {
            log.info("{}", outcome.line());
            return ExitCodes.OK;
        }
        log.error("{}", outcome.line());
        return ExitCodes.RUNTIME;
    }
}
