package com.faforever.testharness.client.process;

import com.faforever.testharness.client.config.IceAdapterFlavour;
import com.faforever.testharness.client.config.IceAdapterSettings;
import com.faforever.testharness.client.config.MockClientConfig;
import com.faforever.testharness.client.ice.IceAdapterConnection;
import com.faforever.testharness.client.lobby.RememberingTokenSource;
import com.faforever.testharness.client.lobby.TokenSource;
import com.faforever.testharness.shared.logging.InstanceLabel;
import com.faforever.testharness.shared.logging.LoggingSetup;
import com.faforever.testharness.shared.process.SubprocessManager;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Launches the external {@code faf-ice-adapter} binary as a child process (WBS-3.1.2.2).
 *
 * <p>This class only <em>spawns and reaps</em>: it builds the adapter's argument list from {@link
 * IceAdapterSettings} and hands a fully-configured {@link ProcessBuilder} to {@link
 * SubprocessManager}, which owns output capture, the JVM shutdown hook, and SIGTERM/SIGKILL
 * teardown. Lifecycle decisions ("launch the adapter when entering matchmaking") belong to the FSM
 * orchestration tasks and are deliberately out of scope here.
 *
 * <p>Those settings arrive by one of two routes: narrowed out of a full {@link MockClientConfig}
 * (the lobby-driven session), or built straight from CLI options by the no-lobby {@code ice-smoke}
 * diagnostic, which has no lobby leg to configure. Both produce the same argument list.
 *
 * <p>Argument list (subprocess-orchestration-spec §2.6, json-rpc-spec §8). {@code --id} and {@code
 * --login} are emitted first because the upstream synopsis lists them first.
 *
 * <pre>{@code
 * <binary> --id <id> --login <login> --game-id <uid>
 *          --rpc-port <rpc> --gpgnet-port <gpgnet> --lobby-port <lobby>
 *          --telemetry-server <TELEMETRY_SERVER>
 * }</pre>
 *
 * <p>Those three identity values have two sources (WBS-3.1.2.9). {@link #start(LaunchIdentity)} is
 * the orchestrated path and takes the id, login, and game uid the lobby assigned. {@link #start()}
 * is the {@code launch-ice} diagnostic path and falls back to config values, which is also the only
 * place {@code playerIdOverride} applies.
 *
 * <p>If the configured binary path ends in {@code .jar} it is launched via {@code java -jar} on the
 * same JRE as the parent (spec §2.2); otherwise it is executed directly. Log level is passed to the
 * child through the {@code LOG_LEVEL} environment variable, not a CLI flag, because the adapter has
 * no log-level flag. Upstream does not read the variable either: its bundled {@code logback.xml}
 * hardcodes a {@code DEBUG} root level. {@code LOG_LEVEL} takes effect only through the
 * console-only config below, whose root level is {@code ${LOG_LEVEL:-INFO}}, so it has no effect on
 * a non-jar adapter (spec §2.3).
 *
 * <p>For a {@code .jar} adapter the launcher also injects {@code -Dlogback.configurationFile}
 * pointing at a console-only config it writes under {@link #LOG_DIR}. The upstream {@code -nojfx}
 * jar's bundled {@code logback.xml} wires in a JavaFX {@code TextAreaLogAppender}, which crashes a
 * JavaFX-less JRE with {@code NoClassDefFoundError: javafx/application/Application} on the first
 * log line; the override keeps the adapter fully headless. The adapter is also passed {@code
 * --game-id} (required by faf-ice-adapter 3.3.x and later, which otherwise prints usage and exits).
 *
 * <p>Side effect of the override: under a {@code .jar} launch the adapter no longer writes its own
 * {@code <LOG_DIR>/ice-adapter.log} (the console-only config has no file appender); its output is
 * preserved only via the harness {@code ProcessOutputLogger} capture. The config path and {@link
 * #LOG_DIR} are fixed, so concurrent harness instances share them — the contents are identical, so
 * the shared write is benign; per-session isolation is future work (spec §2.4).
 *
 * <p><b>faf-pioneer.</b> With {@link IceAdapterFlavour#PIONEER} the same launcher starts pioneer
 * instead, with the command line downlords-faf-client's pioneer branch builds ({@code
 * IceAdapter.buildCommand}):
 *
 * <pre>{@code
 * <binary> --user-id <id> --user-name <login> --game-id <uid> --gpgnet-port <gpgnet>
 *          --gpgnet-client-port <rpc> --api-root <icebreaker> --access-token <token>
 *          --log-level <0|-1> --log-path <LOG_DIR>
 * }</pre>
 *
 * <p>{@code --gpgnet-client-port} is where the client's GPGNet server listens, which is the
 * harness's {@code --ice-adapter-rpc-port}: the port of the client's control channel to the adapter
 * in either flavour. Pioneer picks its own UDP port for the game, so {@code
 * --ice-adapter-lobby-port} does not reach it, and it has no telemetry flag. The access token comes
 * from {@code --ice-adapter-access-token-file} when set, and otherwise from {@link
 * #useAccessToken}, which a lobby session points at its own lobby token. It is passed on the
 * command line because that is the only way pioneer takes it, so it is visible in the process table
 * like the real client's; the launch line this class logs redacts it.
 *
 * <p>{@link IceAdapterSettings#extraArgs()} are appended to either command line.
 *
 * <p>Not thread-safe; a launcher is expected to be used by a single caller for a single launch.
 */
public class IceAdapterLauncher {

    /** MDC component tag applied to every captured adapter log line. */
    public static final String COMPONENT_TAG = "ICEAdapter";

    /** Player id used when {@link MockClientConfig#playerIdOverride()} is empty. */
    static final int DEFAULT_PLAYER_ID = 1;

    /**
     * Where the adapter reports its telemetry: FAF's test service, never production. Left to
     * itself, 3.3.14 dials {@code wss://ice-telemetry.faforever.com}, and the harness only ever
     * targets FAF's test environment, as it does for the lobby. It has to be a live server: a
     * connect that fails unregisters the adapter's telemetry debugger, which hides the first-frame
     * crash of gpgnet-format-spec.md §8.1 that mock-game's 500 ms wait guards against.
     */
    static final String TELEMETRY_SERVER = "wss://ice-telemetry.faforever.xyz";

    /** What the launch line shows in place of an access token. */
    static final String REDACTED = "<redacted>";

    /**
     * Diagnostic logger for the launcher itself; adapter output is tagged {@link #COMPONENT_TAG}.
     */
    private static final Logger LOG = LoggerFactory.getLogger(IceAdapterLauncher.class);

    /** pioneer's {@code --log-level} for {@code TRACE} and {@code DEBUG}: its trace level. */
    private static final String PIONEER_TRACE = "-1";

    /** pioneer's {@code --log-level} for everything else: its info level. */
    private static final String PIONEER_INFO = "0";

    /** Grace between SIGTERM and SIGKILL for the adapter (spec §5.3). */
    private static final Duration TERMINATE_GRACE = Duration.ofSeconds(5);

    /** Per-child log directory handed to the adapter via {@code LOG_DIR} (spec §2.3). */
    private static final Path LOG_DIR = Path.of("logs", "ice-adapter");

    /** File name of the headless logback config materialised under {@link #LOG_DIR}. */
    private static final String HEADLESS_LOGBACK_FILE = "logback-headless.xml";

    /**
     * Console-only logback config written for the adapter child JVM. The upstream {@code -nojfx}
     * jar bundles a {@code logback.xml} that wires in a JavaFX {@code TextAreaLogAppender}; on a
     * JavaFX-less JRE the first log line then fails with {@code NoClassDefFoundError:
     * javafx/application/Application}. Pointing the child at this config (via {@code
     * -Dlogback.configurationFile}) keeps the adapter headless; its output still reaches the
     * harness through {@code ProcessOutputLogger}.
     */
    private static final String HEADLESS_LOGBACK_XML =
            """
            <?xml version="1.0" encoding="UTF-8"?>
            <configuration>
              <appender name="STDOUT" class="ch.qos.logback.core.ConsoleAppender">
                <encoder>
                  <pattern>%d{HH:mm:ss.SSS} [%thread] %-5level %logger{24} - %msg%n</pattern>
                </encoder>
              </appender>
              <root level="${LOG_LEVEL:-INFO}">
                <appender-ref ref="STDOUT"/>
              </root>
            </configuration>
            """;

    /** Adapter-relevant settings the argument list is built from. */
    private final IceAdapterSettings settings;

    /**
     * The constructing thread's instance label (WBS-4.3.3), applied while the adapter is started so
     * its captured output is attributed to this launcher's instance whichever thread launches it.
     * The adapter itself is third-party and gets no {@code INSTANCE_NAME}.
     */
    private final InstanceLabel label;

    /** Receives every line of the adapter's output; see {@link #observeOutput}. */
    private Consumer<String> outputObserver = line -> {};

    /** Supplies the access token when no token file is configured; see {@link #useAccessToken}. */
    private Supplier<Optional<String>> accessToken = Optional::empty;

    /**
     * Creates a launcher bound to {@code config}. The session path: everything the launcher needs
     * is narrowed out of the full configuration by {@link
     * IceAdapterSettings#from(MockClientConfig)}.
     *
     * @param config the validated Mock Client configuration; must not be {@code null}
     */
    public IceAdapterLauncher(final MockClientConfig config) {
        this(IceAdapterSettings.from(Objects.requireNonNull(config, "config")));
    }

    /**
     * Creates a launcher bound to {@code settings}. The no-lobby path (WBS-3.1.4.3): {@code
     * ice-smoke} builds these settings straight from its CLI options, so an adapter-only check does
     * not have to satisfy the lobby and OAuth fields a full session needs.
     *
     * @param settings the validated adapter settings; must not be {@code null}
     */
    public IceAdapterLauncher(final IceAdapterSettings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.label = InstanceLabel.capture();
    }

    /**
     * Hands every line the adapter writes to {@code observer} as well as to the log. An adapter
     * that reports through its output, as faf-pioneer does, is read this way ({@link
     * com.faforever.testharness.client.ice.IceAdapterConnection#acceptAdapterOutput}). Set it
     * before {@link #start}.
     *
     * @param observer called on the output reader threads with each raw line; must not block
     */
    public void observeOutput(final Consumer<String> observer) {
        this.outputObserver = Objects.requireNonNull(observer, "observer");
    }

    /**
     * Wraps a lobby session's token source so that a pioneer launch is given the token the lobby
     * accepted, as the real client gives faf-pioneer its own lobby token. For the Java adapter the
     * token is never read.
     *
     * @param source the session's token source
     * @return the source to hand the session instead
     */
    public TokenSource sharingToken(final TokenSource source) {
        RememberingTokenSource remembering = new RememberingTokenSource(source);
        useAccessToken(remembering::last);
        return remembering;
    }

    /**
     * Where a pioneer launch takes its access token from when {@code
     * --ice-adapter-access-token-file} is not set: a lobby session's own token. Read at {@link
     * #start}.
     *
     * @param token supplies the token, or empty when there is none
     */
    public void useAccessToken(final Supplier<Optional<String>> token) {
        this.accessToken = Objects.requireNonNull(token, "token");
    }

    /**
     * Launches the adapter under {@code identity} with {@code link} ready for it: an adapter that
     * dials the client (faf-pioneer) needs the client listening before it starts, and reports
     * through its output. For the Java adapter both are no-ops.
     *
     * @param identity the session identity to launch under
     * @param link the client's link to this adapter, not yet connected
     * @return the manager wrapping the started adapter process
     * @throws IceAdapterLaunchException if the link cannot be made ready, or the launch fails as
     *     {@link #start(LaunchIdentity)} does
     */
    public SubprocessManager start(final LaunchIdentity identity, final IceAdapterConnection link)
            throws IceAdapterLaunchException {
        try {
            link.prepareForLaunch(identity.playerId(), identity.login());
        } catch (IOException e) {
            throw new IceAdapterLaunchException(e.getMessage(), e);
        }
        observeOutput(link::acceptAdapterOutput);
        return start(identity);
    }

    /**
     * Resolves and launches the {@code faf-ice-adapter} binary, returning the {@link
     * SubprocessManager} that owns its lifecycle.
     *
     * <p>The returned manager has already wired stdout/stderr capture (tagged {@link
     * #COMPONENT_TAG}) and registered itself with the JVM shutdown hook, so a Ctrl-C of the parent
     * tears the adapter down with it — no zombie process. Callers terminate it explicitly via
     * {@link SubprocessManager#terminate()}.
     *
     * @return the manager wrapping the started adapter process
     * @throws IceAdapterLaunchException if the binary path is not a regular file ("binary not
     *     found") or the process could not be started ("binary failed to start")
     */
    public SubprocessManager start() throws IceAdapterLaunchException {
        return start(configIdentity());
    }

    /**
     * Launches the adapter under {@code identity} rather than under the config defaults.
     *
     * <p>This is the orchestrated path (WBS-3.1.2.9). The lifecycle calls it once the lobby has
     * answered with a {@code welcome} and a {@code game_launch}, so the adapter is started as the
     * player the lobby actually authenticated, for the game the lobby actually assigned. Everything
     * else about the launch is identical to {@link #start()}.
     *
     * @param identity the session identity to launch under; must not be {@code null}
     * @return the manager wrapping the started adapter process
     * @throws IceAdapterLaunchException if the binary path is not a regular file ("binary not
     *     found") or the process could not be started ("binary failed to start")
     */
    public SubprocessManager start(final LaunchIdentity identity) throws IceAdapterLaunchException {
        Path binary = resolveBinary();
        boolean pioneer = settings.flavour() == IceAdapterFlavour.PIONEER;
        String token = pioneer ? resolveAccessToken() : null;
        List<String> argv =
                pioneer ? buildPioneerArgv(binary, identity, token) : buildArgv(binary, identity);

        ProcessBuilder pb = new ProcessBuilder(argv);
        // Spec §2.3: per-child LOG_DIR, and LOG_LEVEL set from the harness config, overwriting
        // any inherited value, so a .jar adapter logs at the same level as the Mock Client. Only
        // a .jar adapter: the level reaches it through the headless config written below.
        pb.environment().put("LOG_DIR", LOG_DIR + "/");
        pb.environment().put(LoggingSetup.LOG_LEVEL_ENV, settings.logLevel());
        // Note: redirectErrorStream is intentionally NOT set — SubprocessManager keeps stdout and
        // stderr separate so stderr can be routed to WARN (spec §4 / §5.3).
        createLogDir();
        if (BinaryLaunchCommand.isJar(binary)) {
            writeHeadlessLogbackConfig();
        }

        LOG.info("Launching ICE adapter: {}", String.join(" ", redacted(argv)));
        try (InstanceLabel.Scope ignored = label.apply()) {
            SubprocessManager manager =
                    SubprocessManager.start(pb, COMPONENT_TAG, TERMINATE_GRACE, outputObserver);
            LOG.info("ICE adapter started, pid={}", manager.pid());
            return manager;
        } catch (IOException e) {
            throw new IceAdapterLaunchException(
                    "faf-ice-adapter binary failed to start: "
                            + binary.toAbsolutePath()
                            + " ("
                            + e.getMessage()
                            + ")",
                    e);
        }
    }

    /**
     * Resolves the configured adapter binary path and verifies it points at an existing regular
     * file that can be started ({@link BinaryLaunchCommand#canExecute}).
     *
     * @return the configured binary path
     * @throws IceAdapterLaunchException if the path is missing, not a regular file, or a native
     *     binary this process may not execute
     */
    Path resolveBinary() throws IceAdapterLaunchException {
        Path binary = settings.binaryPath();
        if (!Files.isRegularFile(binary)) {
            throw new IceAdapterLaunchException(
                    "faf-ice-adapter binary not found: " + binary.toAbsolutePath());
        }
        if (!BinaryLaunchCommand.canExecute(binary)) {
            throw new IceAdapterLaunchException(
                    "faf-ice-adapter binary failed to start: "
                            + binary.toAbsolutePath()
                            + " is not executable");
        }
        return binary;
    }

    /**
     * The identity the diagnostic launch path uses, assembled from {@link MockClientConfig}. {@code
     * playerIdOverride} is honoured here and only here, since a session launch is bound to the
     * identity the lobby assigned.
     *
     * @return the config-derived launch identity
     */
    public LaunchIdentity configIdentity() {
        return LaunchIdentity.fromSettings(settings, DEFAULT_PLAYER_ID);
    }

    /**
     * Builds the adapter argument list for {@code binary} under the config identity.
     *
     * @param binary the resolved adapter binary path
     * @return the argv list, ready to hand to {@link ProcessBuilder}
     */
    List<String> buildArgv(final Path binary) {
        return buildArgv(binary, configIdentity());
    }

    /**
     * Builds the adapter argument list for {@code binary} under {@code identity}.
     *
     * @param binary the resolved adapter binary path
     * @param identity the identity the adapter is launched under
     * @return the argv list, ready to hand to {@link ProcessBuilder}
     */
    List<String> buildArgv(final Path binary, final LaunchIdentity identity) {
        // Spec §2.2: JAR → java -jar on the same JRE; native binary → exec directly. The headless
        // logback override is handed to commandPrefix so it lands right after the `java` token and
        // reaches the JVM, not the setpriv launch prefix (spec §7.3) in front of it.
        List<String> jvmArgs =
                BinaryLaunchCommand.isJar(binary)
                        ? List.of("-Dlogback.configurationFile=" + headlessLogbackPath())
                        : List.of();
        List<String> argv = new ArrayList<>(BinaryLaunchCommand.commandPrefix(binary, jvmArgs));

        // Spec §2.6, --id and --login must precede every other flag.
        argv.add("--id");
        argv.add(Integer.toString(identity.playerId()));
        argv.add("--login");
        argv.add(identity.login());
        // Required by faf-ice-adapter 3.3.x and later. Without it the adapter prints usage and
        // exits, and exits 0 while doing so (its main discards picocli's return value), so a
        // missing --game-id never surfaces as a non-zero exit code.
        argv.add("--game-id");
        argv.add(Integer.toString(identity.gameUid()));
        argv.add("--rpc-port");
        argv.add(Integer.toString(settings.rpcPort()));
        argv.add("--gpgnet-port");
        argv.add(Integer.toString(settings.gpgNetPort()));
        argv.add("--lobby-port");
        argv.add(Integer.toString(settings.lobbyPort()));
        argv.add("--telemetry-server");
        argv.add(TELEMETRY_SERVER);
        argv.addAll(settings.extraArgs());
        return argv;
    }

    /**
     * Builds faf-pioneer's argument list, as downlords-faf-client's pioneer branch does.
     *
     * @param binary the resolved adapter binary path
     * @param identity the identity the adapter is launched under
     * @param token the access token pioneer exchanges for an icebreaker session
     * @return the argv list, ready to hand to {@link ProcessBuilder}
     * @throws IceAdapterLaunchException if no icebreaker API root is configured
     */
    List<String> buildPioneerArgv(
            final Path binary, final LaunchIdentity identity, final String token)
            throws IceAdapterLaunchException {
        String apiRoot =
                settings.icebreakerApiRoot()
                        .map(Object::toString)
                        .orElseThrow(
                                () ->
                                        new IceAdapterLaunchException(
                                                "faf-pioneer needs --icebreaker-api-root"));
        List<String> argv = new ArrayList<>(BinaryLaunchCommand.commandPrefix(binary));
        argv.add("--user-id");
        argv.add(Integer.toString(identity.playerId()));
        argv.add("--user-name");
        argv.add(identity.login());
        argv.add("--game-id");
        argv.add(Integer.toString(identity.gameUid()));
        argv.add("--gpgnet-port");
        argv.add(Integer.toString(settings.gpgNetPort()));
        argv.add("--gpgnet-client-port");
        argv.add(Integer.toString(settings.rpcPort()));
        argv.add("--api-root");
        argv.add(apiRoot);
        argv.add("--access-token");
        argv.add(token);
        argv.add("--log-level");
        String level = settings.logLevel().toUpperCase(Locale.ROOT);
        argv.add(level.equals("TRACE") || level.equals("DEBUG") ? PIONEER_TRACE : PIONEER_INFO);
        argv.add("--log-path");
        argv.add(LOG_DIR.toAbsolutePath().toString());
        argv.addAll(settings.extraArgs());
        return argv;
    }

    /**
     * The access token a pioneer launch is given: the configured file's content, or the token a
     * lobby session handed over.
     *
     * @return the token
     * @throws IceAdapterLaunchException if neither is available, or the file cannot be read
     */
    private String resolveAccessToken() throws IceAdapterLaunchException {
        Optional<Path> file = settings.accessTokenFile();
        if (file.isPresent()) {
            try {
                String token = Files.readString(file.get()).trim();
                if (token.isEmpty()) {
                    throw new IceAdapterLaunchException(
                            "faf-pioneer access token file is empty: " + file.get());
                }
                return token;
            } catch (IOException e) {
                throw new IceAdapterLaunchException(
                        "cannot read the faf-pioneer access token file "
                                + file.get()
                                + ": "
                                + e.getMessage(),
                        e);
            }
        }
        return accessToken
                .get()
                .filter(token -> !token.isBlank())
                .orElseThrow(
                        () ->
                                new IceAdapterLaunchException(
                                        "faf-pioneer needs an access token: set"
                                                + " --ice-adapter-access-token-file, or run it in"
                                                + " a lobby session"));
    }

    /**
     * The argument list as it may be logged: the token in {@code --access-token VALUE} and in
     * {@code --access-token=VALUE} replaced. The second form can only come in through {@code
     * --ice-adapter-extra-args}.
     *
     * @param argv the argument list
     * @return a copy with the token redacted
     */
    static List<String> redacted(final List<String> argv) {
        List<String> copy = new ArrayList<>(argv);
        for (int i = 0; i < copy.size(); i++) {
            String arg = copy.get(i);
            if ("--access-token".equals(arg) && i + 1 < copy.size()) {
                copy.set(i + 1, REDACTED);
            } else if (arg.startsWith("--access-token=")) {
                copy.set(i, "--access-token=" + REDACTED);
            }
        }
        return copy;
    }

    /** Best-effort creation of the per-child log directory; a failure here is not fatal. */
    private void createLogDir() {
        try {
            Files.createDirectories(LOG_DIR);
        } catch (IOException e) {
            LOG.debug("Could not create ICE adapter log directory {}: {}", LOG_DIR, e.getMessage());
        }
    }

    /**
     * Absolute path of the headless logback config handed to the adapter child JVM via {@code
     * -Dlogback.configurationFile} (see {@link #HEADLESS_LOGBACK_XML}).
     *
     * @return the absolute path of the materialised config under {@link #LOG_DIR}
     */
    private static Path headlessLogbackPath() {
        return LOG_DIR.resolve(HEADLESS_LOGBACK_FILE).toAbsolutePath();
    }

    /**
     * Writes {@link #HEADLESS_LOGBACK_XML} to {@link #headlessLogbackPath()} so the {@code .jar}
     * adapter can be pointed at it. Best-effort: if the write fails, logback simply falls back to a
     * built-in console default (still JavaFX-free), so the adapter remains launchable.
     */
    private void writeHeadlessLogbackConfig() {
        Path target = headlessLogbackPath();
        try {
            Files.writeString(target, HEADLESS_LOGBACK_XML);
        } catch (IOException e) {
            LOG.warn("Could not write headless logback config {}: {}", target, e.getMessage());
        }
    }
}
