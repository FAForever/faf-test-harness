package com.faforever.testharness.client.ice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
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
