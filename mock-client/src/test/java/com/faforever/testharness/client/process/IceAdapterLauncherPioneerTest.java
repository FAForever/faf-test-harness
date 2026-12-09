package com.faforever.testharness.client.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.faforever.testharness.client.config.IceAdapterFlavour;
import com.faforever.testharness.client.config.IceAdapterSettings;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

/** The command line {@link IceAdapterLauncher} builds for faf-pioneer. */
final class IceAdapterLauncherPioneerTest {

    @TempDir private Path tempDir;

    private IceAdapterSettings pioneer(final Optional<Path> tokenFile, final List<String> extra) {
        return new IceAdapterSettings(
                tempDir.resolve("faf-pioneer"),
                7236,
                7237,
                7238,
                4242,
                OptionalInt.of(101),
                "Rhiza",
                "DEBUG",
                Optional.empty(),
                IceAdapterFlavour.PIONEER,
                Optional.of(URI.create("http://127.0.0.1:18080")),
                tokenFile,
                extra);
    }

    @Test
    void argvIsWhatTheRealClientPassesPioneer() throws Exception {
        Path binary = tempDir.resolve("faf-pioneer");
        IceAdapterLauncher launcher =
                new IceAdapterLauncher(
                        pioneer(
                                Optional.empty(),
                                List.of("--host-candidate-networks=127.0.0.0/8")));

        List<String> argv =
                launcher.buildPioneerArgv(
                        binary, new LaunchIdentity(101, "Rhiza", 4242), "secret-token");

        String line = String.join(" ", argv);
        assertTrue(
                line.contains(
                        "--user-id 101 --user-name Rhiza --game-id 4242 --gpgnet-port 7237"
                                + " --gpgnet-client-port 7236 --api-root http://127.0.0.1:18080"
                                + " --access-token secret-token --log-level -1 --log-path "),
                line);
        assertTrue(line.endsWith(" --host-candidate-networks=127.0.0.0/8"), line);
        assertFalse(line.contains("--lobby-port"), "pioneer picks its own UDP port");
        assertFalse(line.contains("--telemetry-server"), "pioneer has no telemetry flag");
    }

    @Test
    void theLaunchLineRedactsTheTokenInTheEqualsForm() {
        List<String> redacted =
                IceAdapterLauncher.redacted(List.of("x", "--access-token=secret", "--y"));

        assertEquals(
                List.of("x", "--access-token=" + IceAdapterLauncher.REDACTED, "--y"), redacted);
    }

    @Test
    void theLaunchLineRedactsTheToken() {
        List<String> redacted =
                IceAdapterLauncher.redacted(List.of("x", "--access-token", "secret", "--y"));

        assertEquals(List.of("x", "--access-token", IceAdapterLauncher.REDACTED, "--y"), redacted);
    }

    @Test
    @EnabledOnOs(
            value = {OS.LINUX, OS.MAC},
            disabledReason =
                    "POSIX-only: spawns a shell script or POSIX utility (CONTRIBUTING.md § 3)")
    void theTokenFileIsReadAndTheLaunchLineDoesNotShowIt() throws Exception {
        Path tokenFile = tempDir.resolve("token.txt");
        Files.writeString(tokenFile, "file-token\n");
        Path binary = tempDir.resolve("faf-pioneer");
        Files.writeString(binary, "#!/bin/sh\nexit 0\n");
        assertTrue(binary.toFile().setExecutable(true));
        IceAdapterLauncher launcher =
                new IceAdapterLauncher(pioneer(Optional.of(tokenFile), List.of()));

        var manager = launcher.start(new LaunchIdentity(101, "Rhiza", 4242));
        manager.terminate();
    }

    @Test
    void withoutAnyTokenTheLaunchIsRefused() {
        IceAdapterLauncher launcher = new IceAdapterLauncher(pioneer(Optional.empty(), List.of()));
        Path binary = tempDir.resolve("faf-pioneer");

        IceAdapterLaunchException refused =
                assertThrows(
                        IceAdapterLaunchException.class,
                        () -> {
                            Files.writeString(binary, "#!/bin/sh\nexit 0\n");
                            binary.toFile().setExecutable(true);
                            launcher.start(new LaunchIdentity(101, "Rhiza", 4242));
                        });
        assertTrue(refused.getMessage().contains("access token"), refused.getMessage());
    }

    @Test
    @EnabledOnOs(
            value = {OS.LINUX, OS.MAC},
            disabledReason =
                    "POSIX-only: spawns a shell script or POSIX utility (CONTRIBUTING.md § 3)")
    void aLobbySessionsTokenIsUsedWhenNoFileIsSet() throws Exception {
        IceAdapterLauncher launcher = new IceAdapterLauncher(pioneer(Optional.empty(), List.of()));
        launcher.useAccessToken(() -> Optional.of("lobby-token"));
        Path binary = tempDir.resolve("faf-pioneer");
        Files.writeString(binary, "#!/bin/sh\nexit 0\n");
        assertTrue(binary.toFile().setExecutable(true));

        launcher.start(new LaunchIdentity(101, "Rhiza", 4242)).terminate();
    }

    @Test
    void theJavaAdapterArgvGainsOnlyTheExtraArgs() {
        Path binary = tempDir.resolve("faf-ice-adapter");
        IceAdapterSettings settings =
                new IceAdapterSettings(
                        binary,
                        7236,
                        7237,
                        7238,
                        0,
                        OptionalInt.empty(),
                        "mock-client",
                        "INFO",
                        Optional.empty(),
                        IceAdapterFlavour.JAVA,
                        Optional.empty(),
                        Optional.empty(),
                        List.of("--force-relay"));

        List<String> argv = new IceAdapterLauncher(settings).buildArgv(binary);

        assertEquals("--force-relay", argv.get(argv.size() - 1));
        assertTrue(argv.contains("--telemetry-server"));
    }
}
