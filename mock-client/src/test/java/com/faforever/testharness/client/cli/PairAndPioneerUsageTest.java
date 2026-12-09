package com.faforever.testharness.client.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.faforever.testharness.client.config.ConfigLoader;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Map;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

/**
 * Usage errors of the pioneer flavour on the no-lobby commands, and of {@code pair}: each is
 * refused before any process starts.
 */
final class PairAndPioneerUsageTest {

    private static final String PIONEER = "--ice-adapter-flavour=pioneer";

    private static final String API_ROOT = "--icebreaker-api-root=http://127.0.0.1:18080";

    /** Captured stderr of the last {@link #execute}. */
    private String err;

    private int execute(final String... args) {
        CommandLine cmd = ConfigLoader.newCommandLine(args, Map.of());
        StringWriter errors = new StringWriter();
        cmd.setOut(new PrintWriter(new StringWriter()));
        cmd.setErr(new PrintWriter(errors));
        int exit = cmd.execute(args);
        err = errors.toString();
        return exit;
    }

    @Test
    void iceSmokeOnPioneerNeedsAnApiRootATokenAndAGame() {
        int exit = execute(PIONEER, "ice-smoke");

        assertEquals(ExitCodes.USAGE, exit);
        assertTrue(err.contains("--icebreaker-api-root"), err);
        assertTrue(err.contains("--ice-adapter-access-token-file"), err);
        assertTrue(err.contains("--ice-adapter-game-id"), err);
    }

    @Test
    void launchIceOnPioneerNeedsAToken() {
        int exit = execute(PIONEER, API_ROOT, "--ice-adapter-game-id=7", "launch-ice");

        assertEquals(ExitCodes.USAGE, exit);
        assertTrue(err.contains("--ice-adapter-access-token-file"), err);
    }

    @Test
    void pairOnPioneerNeedsATokenFilePerPlayer() {
        int exit = execute(PIONEER, API_ROOT, "--ice-adapter-game-id=7", "pair");

        assertEquals(ExitCodes.USAGE, exit);
        assertTrue(err.contains("--peer-ice-adapter-access-token-file twice"), err);
    }

    @Test
    void pairNeedsTwoDifferentPlayers() {
        int exit = execute("pair", "--player-ids=5,5");

        assertEquals(ExitCodes.USAGE, exit);
        assertTrue(err.contains("two different ids"), err);
    }

    /** Above INFO the games' traffic lines are not logged, so a healthy pair could never pass. */
    @Test
    void pairRefusesALogLevelThatHidesTheTraffic() {
        int exit = execute("--log-level=WARN", "pair");

        assertEquals(ExitCodes.USAGE, exit);
        assertTrue(err.contains("--log-level must be INFO or finer"), err);
    }

    @Test
    void anUnknownFlavourIsAUsageError() {
        int exit = execute("--ice-adapter-flavour=rust", "ice-smoke");

        assertEquals(ExitCodes.USAGE, exit);
        assertTrue(err.contains("java, pioneer"), err);
    }
}
