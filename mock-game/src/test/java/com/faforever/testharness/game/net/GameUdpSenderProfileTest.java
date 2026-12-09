package com.faforever.testharness.game.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Tests for the {@link TrafficProfile} half of {@link GameUdpSender}: datagram size and bursts. */
@Timeout(20)
final class GameUdpSenderProfileTest {

    /** The game's lobby socket. */
    private DatagramSocket senderSocket;

    /** Stands in for the adapter's local socket for one peer. */
    private DatagramSocket peer;

    /** The sender under test. */
    private GameUdpSender sender;

    @BeforeEach
    void setUp() throws Exception {
        senderSocket = new DatagramSocket(0);
        peer = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
        peer.setSoTimeout(500);
    }

    @AfterEach
    void tearDown() {
        if (sender != null) {
            sender.stop();
        }
        senderSocket.close();
        peer.close();
    }

    private DatagramPacket receive() throws Exception {
        byte[] buffer = new byte[2048];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        peer.receive(packet);
        return packet;
    }

    @Test
    void everyDatagramHasTheProfilesSize() throws Exception {
        sender =
                new GameUdpSender(
                        42,
                        senderSocket,
                        new TrafficProfile(Duration.ofSeconds(10), 512, 0, Duration.ZERO),
                        0);
        sender.registerPeer("127.0.0.1:" + peer.getLocalPort(), 7);

        sender.sendRound();
        DatagramPacket packet = receive();

        assertEquals(512, packet.getLength());
        assertEquals(0, GameDatagram.parse(packet.getData(), packet.getLength()).sequence());
    }

    @Test
    void aBurstSendsItsSizeInConsecutiveSequenceNumbers() throws Exception {
        sender =
                new GameUdpSender(
                        42,
                        senderSocket,
                        new TrafficProfile(Duration.ofSeconds(10), 100, 4, Duration.ofSeconds(10)),
                        0);
        sender.registerPeer("127.0.0.1:" + peer.getLocalPort(), 7);

        sender.sendBurst();

        for (long expected = 0; expected < 4; expected++) {
            DatagramPacket packet = receive();
            assertEquals(
                    expected, GameDatagram.parse(packet.getData(), packet.getLength()).sequence());
        }
        assertThrows(SocketTimeoutException.class, this::receive, "a burst is exactly its size");
    }

    @Test
    void theBurstTimerRunsBesideTheRegularCadence() throws Exception {
        sender =
                new GameUdpSender(
                        42,
                        senderSocket,
                        new TrafficProfile(Duration.ofSeconds(10), 20, 5, Duration.ofMillis(100)),
                        0);
        sender.registerPeer("127.0.0.1:" + peer.getLocalPort(), 7);
        sender.start();

        // The regular round is ten seconds away, so everything here came from the first burst.
        for (int i = 0; i < 5; i++) {
            receive();
        }
    }

    @Test
    void theDefaultProfileDescribesItselfAsTheLineAlwaysRead() {
        assertEquals("one datagram per peer every 100 ms", TrafficProfile.DEFAULT.describe());
        assertEquals(
                "one 512-byte datagram per peer every 50 ms, and a burst of 3 per peer every 1000"
                        + " ms",
                new TrafficProfile(Duration.ofMillis(50), 512, 3, Duration.ofSeconds(1))
                        .describe());
    }

    @Test
    void profileRejectsOutOfRangeValues() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new TrafficProfile(Duration.ZERO, 20, 0, Duration.ZERO));
        assertThrows(
                IllegalArgumentException.class,
                () -> new TrafficProfile(Duration.ofMillis(1), 513, 0, Duration.ZERO));
        assertThrows(
                IllegalArgumentException.class,
                () -> new TrafficProfile(Duration.ofMillis(1), 20, 2, Duration.ZERO));
    }
}
