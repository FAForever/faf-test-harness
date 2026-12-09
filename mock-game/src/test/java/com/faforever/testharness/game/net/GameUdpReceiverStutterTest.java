package com.faforever.testharness.game.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests for what {@link GameUdpReceiver} measures beyond loss: the longest gap between arrivals,
 * stalls, arrivals out of order, padded datagrams, and the summary line built from them.
 */
@Timeout(20)
final class GameUdpReceiverStutterTest {

    /** The game's lobby socket. */
    private DatagramSocket lobbySocket;

    /** Stands in for the adapter forwarding a peer's datagrams. */
    private DatagramSocket adapterSocket;

    /** The receiver under test. */
    private GameUdpReceiver receiver;

    @BeforeEach
    void setUp() throws Exception {
        lobbySocket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
        adapterSocket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
        receiver = new GameUdpReceiver(lobbySocket);
        receiver.start();
    }

    @AfterEach
    void tearDown() {
        lobbySocket.close();
        adapterSocket.close();
    }

    private void forward(final long sequence, final int size) throws Exception {
        byte[] payload = new GameDatagram(42, sequence, System.currentTimeMillis()).toBytes(size);
        adapterSocket.send(
                new DatagramPacket(
                        payload,
                        payload.length,
                        new InetSocketAddress("127.0.0.1", lobbySocket.getLocalPort())));
    }

    private static boolean await(final BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(5);
        }
        return condition.getAsBoolean();
    }

    @Test
    void aPauseBetweenArrivalsIsTheLongestGapAndAStall() throws Exception {
        forward(0, GameDatagram.BYTES);
        forward(1, GameDatagram.BYTES);
        assertTrue(await(() -> receiver.received(42) == 2));
        Thread.sleep(GameUdpReceiver.STALL_THRESHOLD.toMillis() + 100);
        forward(2, GameDatagram.BYTES);
        assertTrue(await(() -> receiver.received(42) == 3));

        GameUdpReceiver.Stats stats = receiver.stats(42);
        assertTrue(
                stats.maxArrivalGap().compareTo(GameUdpReceiver.STALL_THRESHOLD) >= 0,
                "the pause is the longest gap: " + stats.maxArrivalGap());
        assertEquals(1, stats.stalls(), "one pause over the threshold");
        assertEquals(0, stats.lost(), "a stall is not loss");
    }

    @Test
    void aLateArrivalCountsAsOutOfOrderAndNotAsLost() throws Exception {
        forward(0, GameDatagram.BYTES);
        forward(2, GameDatagram.BYTES);
        forward(1, GameDatagram.BYTES);
        assertTrue(await(() -> receiver.received(42) == 3));

        GameUdpReceiver.Stats stats = receiver.stats(42);
        assertEquals(1, stats.outOfOrder());
        assertEquals(0, stats.lost());
        assertEquals(2, stats.highestSequence());
    }

    /** A duplicate is one more datagram, not one more sequence number: sequence 1 is still lost. */
    @Test
    void aDuplicateDoesNotHideALoss() throws Exception {
        forward(0, GameDatagram.BYTES);
        forward(2, GameDatagram.BYTES);
        forward(2, GameDatagram.BYTES);
        assertTrue(await(() -> receiver.received(42) == 3));

        GameUdpReceiver.Stats stats = receiver.stats(42);
        assertEquals(1, stats.lost(), "sequence 1 never arrived");
        assertEquals(100.0 / 3, stats.lossPercent(), 0.001);
        assertEquals(2, stats.uniqueReceived());
    }

    @Test
    void lossIsTheSequenceNumbersThatNeverArrived() throws Exception {
        forward(0, GameDatagram.BYTES);
        forward(4, GameDatagram.BYTES);
        assertTrue(await(() -> receiver.received(42) == 2));

        GameUdpReceiver.Stats stats = receiver.stats(42);
        assertEquals(3, stats.lost());
        assertEquals(60.0, stats.lossPercent(), 0.001);
    }

    @Test
    void paddedDatagramsAreCountedLikeBareOnes() throws Exception {
        forward(0, GameDatagram.MAX_BYTES);
        forward(1, 200);
        assertTrue(await(() -> receiver.received(42) == 2));
        assertEquals(0, receiver.stats(42).lost());
    }

    @Test
    void summaryLineIsStableKeyValuePairs() {
        GameUdpReceiver.Stats stats =
                new GameUdpReceiver.Stats(
                        480, 480, 499, 3, 2, Duration.ofMillis(612), 1, 1.25, 40, 1765300000000L);

        assertEquals(
                "peer traffic summary: player=2 sender=1 received=480 highestSequence=499 lost=20"
                        + " lossPercent=4.0 outOfOrder=2 maxGapMs=612 stalls=1 transitAvgMs=1.3"
                        + " transitMaxMs=40 lastArrivalEpochMs=1765300000000",
                GameTrafficSession.summaryLine(2, 1, stats));
    }

    @Test
    void anUnknownSenderHasEmptyStats() {
        GameUdpReceiver.Stats stats = receiver.stats(99);
        assertEquals(0, stats.received());
        assertEquals(-1, stats.highestSequence());
        assertEquals(0, stats.lost());
    }
}
