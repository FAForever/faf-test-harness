package com.faforever.testharness.client.session;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** {@link LocalPair}'s gap-limit check on one direction's summary line. */
final class LocalPairStutterTest {

    /** The end of the measurement, as a wall-clock time. */
    private static final long END = 1_765_300_020_000L;

    private static String line(final long maxGapMs, final long lastArrival) {
        return "peer traffic summary: player=2 sender=1 received=480 highestSequence=499 lost=20"
                + " lossPercent=4.0 outOfOrder=0 maxGapMs="
                + maxGapMs
                + " stalls=0 transitAvgMs=1.3 transitMaxMs=40 lastArrivalEpochMs="
                + lastArrival;
    }

    @Test
    void aSteadyStreamPasses() {
        assertNull(LocalPair.stutter(250, END, 2, 1, line(120, END - 100)));
    }

    @Test
    void aGapBetweenArrivalsOverTheLimitFails() {
        String failure = LocalPair.stutter(250, END, 2, 1, line(612, END - 100));

        assertNotNull(failure);
        assertTrue(failure.contains("went 612 ms without data from player 1"), failure);
    }

    /**
     * A stream that stopped 20 s before the end and never resumed has a small maxGapMs, since no
     * later datagram closed the gap; its silence up to the end of the measurement still fails.
     */
    @Test
    void aStreamThatStoppedAndNeverResumedFails() {
        String failure = LocalPair.stutter(250, END, 2, 1, line(120, END - 20_000));

        assertNotNull(failure);
        assertTrue(failure.contains("for the last 20000 ms of the run"), failure);
    }

    @Test
    void withoutALimitNothingFails() {
        assertNull(LocalPair.stutter(-1, END, 2, 1, line(5000, END - 20_000)));
    }

    @Test
    void aSummaryWithoutTheLastArrivalIsJudgedOnItsGapAlone() {
        String older =
                "peer traffic summary: player=2 sender=1 received=480 highestSequence=499"
                        + " maxGapMs=120";

        assertNull(LocalPair.stutter(250, END, 2, 1, older));
    }
}
