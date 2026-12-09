package com.faforever.testharness.client.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.faforever.testharness.client.config.MockGameSettings;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

/** The mock-game traffic options on the command line {@link MockGameLauncher} builds. */
final class MockGameLauncherTrafficTest {

    private static final Path BINARY = Path.of("mock-game.jar");

    private static MockGameSettings settings(
            final int interval, final int bytes, final int burst, final int burstInterval) {
        return new MockGameSettings(
                BINARY,
                7237,
                7238,
                0,
                OptionalInt.empty(),
                "mock-client",
                -1,
                0,
                -1,
                Map.of(),
                "INFO",
                Optional.empty(),
                interval,
                bytes,
                burst,
                burstInterval);
    }

    private static String line(final MockGameSettings settings) {
        return String.join(" ", new MockGameLauncher(settings).buildArgv(BINARY));
    }

    @Test
    void theDefaultTrafficAddsNothingToTheCommandLine() {
        String line = line(settings(100, 20, 0, 1000));

        List<String> flags =
                List.of(
                        "--send-interval-ms",
                        "--packet-bytes",
                        "--burst-size",
                        "--burst-interval-ms");
        for (String flag : flags) {
            assertFalse(line.contains(flag), flag + " in " + line);
        }
    }

    @Test
    void aChangedShapeIsPassedThrough() {
        String line = line(settings(33, 512, 5, 250));

        assertEquals(
                true,
                line.endsWith(
                        "--send-interval-ms 33 --packet-bytes 512 --burst-size 5"
                                + " --burst-interval-ms 250"),
                line);
    }
}
