package com.faforever.testharness.client.ice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** {@link PioneerAdapterConnection} when pioneer never dials in, or its port is taken. */
@Timeout(20)
final class PioneerAdapterConnectionAcceptTest {

    private static int freePort() throws IOException {
        try (ServerSocket free = new ServerSocket(0)) {
            return free.getLocalPort();
        }
    }

    @Test
    void aPioneerThatNeverConnectsFailsTheConnectAfterTheWindow() throws Exception {
        PioneerAdapterConnection connection =
                new PioneerAdapterConnection(freePort(), Duration.ofMillis(200));

        ExecutionException failed =
                assertThrows(
                        ExecutionException.class,
                        () -> connection.connect().get(5, TimeUnit.SECONDS));

        assertTrue(failed.getCause().getMessage().contains("did not connect"));
        assertEquals(
                IceAdapterConnection.DisconnectReason.CONNECT_FAILED,
                connection.disconnectEvent().orElseThrow().reason());
        connection.close();
    }

    @Test
    void aTakenPortFailsBeforeTheLaunch() throws Exception {
        // On loopback, where the connection binds: on macOS a wildcard listener does not stop a
        // second bind to 127.0.0.1 (IceReachabilityCheck says why).
        try (ServerSocket taken = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            PioneerAdapterConnection connection =
                    new PioneerAdapterConnection(taken.getLocalPort(), Duration.ofSeconds(1));

            assertThrows(IOException.class, () -> connection.prepareForLaunch(1, "x"));
            connection.close();
        }
    }

    /** A close after the bind releases the listener. */
    @Test
    void closeAfterTheBindReleasesTheListener() throws Exception {
        PioneerAdapterConnection connection =
                new PioneerAdapterConnection(0, Duration.ofSeconds(1));
        connection.prepareForLaunch(1, "x");
        assertTrue(connection.listening());

        connection.close();

        assertFalse(connection.listening(), "the listener must be closed");
    }

    /**
     * A close racing the bind leaves no listener behind, whichever wins: the CLI's shutdown hook
     * can close a connection while its launch binds. Raced many times, since each race is short.
     * Port 0, so no other test's socket can be mistaken for a leaked listener.
     */
    @Test
    void aCloseRacingTheBindLeavesNoListener() throws Exception {
        for (int i = 0; i < 300; i++) {
            PioneerAdapterConnection connection =
                    new PioneerAdapterConnection(0, Duration.ofSeconds(1));
            CyclicBarrier start = new CyclicBarrier(2);
            Thread binder =
                    new Thread(
                            () -> {
                                try {
                                    start.await();
                                    connection.prepareForLaunch(1, "x");
                                } catch (Exception e) {
                                    // Losing the race to the close is a refusal, as it should be.
                                }
                            });
            binder.start();
            start.await();
            connection.close();
            binder.join(5000);

            assertFalse(connection.listening(), "race " + i + " left the listener open");
        }
    }

    /**
     * A connect window given to the factory bounds the connect for either flavour, rather than the
     * transports' 20 s defaults: {@code pair} hands them what is left of its own budget.
     */
    @Test
    void theFactorysConnectWindowBoundsTheConnect() throws Exception {
        for (var flavour : com.faforever.testharness.client.config.IceAdapterFlavour.values()) {
            IceAdapterConnection connection =
                    AdapterConnections.forFlavour(flavour, freePort(), Duration.ofMillis(400));
            long start = System.nanoTime();

            assertThrows(
                    ExecutionException.class, () -> connection.connect().get(10, TimeUnit.SECONDS));

            long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(tookMs < 5000, flavour + " took " + tookMs + " ms against a 400 ms window");
            connection.close();
        }
    }

    @Test
    void factoryPicksTheConnectionByFlavour() {
        assertEquals(
                PioneerAdapterConnection.class,
                AdapterConnections.forFlavour(
                                com.faforever.testharness.client.config.IceAdapterFlavour.PIONEER,
                                7236)
                        .getClass());
        assertEquals(
                IceAdapterConnection.class,
                AdapterConnections.forFlavour(
                                com.faforever.testharness.client.config.IceAdapterFlavour.JAVA,
                                7236)
                        .getClass());
    }
}
