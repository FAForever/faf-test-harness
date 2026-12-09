package com.faforever.testharness.client.ice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests for {@link PioneerAdapterConnection}, with this test playing faf-pioneer: it dials the
 * client's GPGNet server, forwards frames as the game would, and feeds the connection the lifecycle
 * lines pioneer logs.
 */
@Timeout(20)
final class PioneerAdapterConnectionTest {

    /** This client's player id. */
    private static final int ME = 101;

    /** The connection under test. */
    private PioneerAdapterConnection connection;

    /** Pioneer's end of the GPGNet link. */
    private Socket pioneer;

    /** Every notification the connection delivered, in order. */
    private final BlockingQueue<JsonNode> notifications = new LinkedBlockingQueue<>();

    @BeforeEach
    void connect() throws Exception {
        int port;
        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        connection = new PioneerAdapterConnection(port, Duration.ofSeconds(5));
        List<String> names =
                List.of(
                        "onGpgNetMessageReceived",
                        "onConnected",
                        "onIceConnectionStateChanged",
                        "onConnectionStateChanged");
        for (String name : names) {
            connection.registerNotification(name, notifications::add);
        }
        connection.prepareForLaunch(ME, "Rhiza");
        var connected = connection.connect();
        pioneer = new Socket();
        pioneer.connect(new InetSocketAddress("127.0.0.1", port), 2000);
        pioneer.setSoTimeout(5000);
        connected.get(5, TimeUnit.SECONDS);
    }

    @AfterEach
    void close() throws IOException {
        connection.close();
        pioneer.close();
    }

    private JsonNode next() throws InterruptedException {
        JsonNode node = notifications.poll(5, TimeUnit.SECONDS);
        assertTrue(node != null, "expected a notification");
        return node;
    }

    private GpgNetWire.Frame fromClient() throws IOException {
        return GpgNetWire.read(new BufferedInputStream(pioneer.getInputStream()));
    }

    private void fromGame(final GpgNetWire.Frame frame) throws IOException {
        OutputStream out = pioneer.getOutputStream();
        out.write(GpgNetWire.encode(frame));
        out.flush();
    }

    @Test
    void gameStateIdleIsAnsweredWithCreateLobbyAndForwarded() throws Exception {
        connection.call("setLobbyInitMode", "auto").get();

        fromGame(GpgNetWire.Frame.of("GameState", "Idle"));

        assertEquals(GpgNetWire.Frame.of("CreateLobby", 1, 0, "Rhiza", ME, 1), fromClient());
        JsonNode forwarded = next();
        assertEquals("onGpgNetMessageReceived", forwarded.path("method").asText());
        assertEquals("GameState", forwarded.path("params").path(0).asText());
        assertEquals("Idle", forwarded.path("params").path(1).path(0).asText());
    }

    @Test
    void lobbyCommandsBecomeTheFramesTheRealClientSends() throws Exception {
        InputStream in = new BufferedInputStream(pioneer.getInputStream());

        connection.call("hostGame", "SCMP_001").get();
        connection.call("joinGame", "Paralon", 202).get();
        connection.call("connectToPeer", "Tagada", 303, true).get();
        connection.call("disconnectFromPeer", 303).get();

        assertEquals(GpgNetWire.Frame.of("HostGame", "SCMP_001"), GpgNetWire.read(in));
        assertEquals(
                GpgNetWire.Frame.of("JoinGame", "127.0.0.1:0", "Paralon", 202),
                GpgNetWire.read(in));
        assertEquals(
                GpgNetWire.Frame.of("ConnectToPeer", "127.0.0.1:0", "Tagada", 303),
                GpgNetWire.read(in));
        assertEquals(GpgNetWire.Frame.of("DisconnectFromPeer", 303), GpgNetWire.read(in));
    }

    @Test
    void callsWithNoPioneerEquivalentAreHarmlessOrRefused() throws Exception {
        assertNull(connection.call("setIceServers", (Object) new Object[0]).get().textValue());
        ExecutionException refused =
                assertThrows(ExecutionException.class, () -> connection.call("status").get());
        assertInstanceOf(IceRpcException.class, refused.getCause());
    }

    @Test
    void peerStateLinesBecomeTheJavaAdaptersPeerNotifications() throws Exception {
        connection.acceptAdapterOutput(
                "{\"level\":\"info\",\"lifecycle\":\"peer.state\",\"remotePlayerId\":202,"
                        + "\"state\":\"Checking\"}");
        JsonNode checking = next();
        assertEquals("onIceConnectionStateChanged", checking.path("method").asText());
        assertEquals("checking", checking.path("params").path(2).asText());

        connection.acceptAdapterOutput(
                "{\"lifecycle\":\"peer.state\",\"remotePlayerId\":202,\"state\":\"Connected\"}");
        assertEquals("onIceConnectionStateChanged", next().path("method").asText());
        JsonNode up = next();
        assertEquals("onConnected", up.path("method").asText());
        assertEquals(ME, up.path("params").path(0).asInt());
        assertEquals(202, up.path("params").path(1).asInt());
        assertTrue(up.path("params").path(2).asBoolean());

        connection.acceptAdapterOutput(
                "{\"lifecycle\":\"peer.state\",\"remotePlayerId\":202,\"state\":\"Failed\"}");
        assertEquals("onIceConnectionStateChanged", next().path("method").asText());
        JsonNode down = next();
        assertEquals("onConnected", down.path("method").asText());
        assertFalse(down.path("params").path(2).asBoolean());
    }

    @Test
    void theSameLinkStateIsReportedOnce() throws Exception {
        connection.acceptAdapterOutput(
                "{\"lifecycle\":\"peer.state\",\"remotePlayerId\":202,\"state\":\"Connected\"}");
        // The line releases before the lifecycle contract log, which follows it in newer ones.
        connection.acceptAdapterOutput(
                "{\"msg\":\"ICE connection established, forwarding game data\","
                        + "\"remotePlayerId\":202}");
        connection.acceptAdapterOutput("not json at all");

        assertEquals("onIceConnectionStateChanged", next().path("method").asText());
        assertEquals("onConnected", next().path("method").asText());
        assertNull(notifications.poll(300, TimeUnit.MILLISECONDS), "no second onConnected");
    }

    @Test
    void theLegacyLineAloneCountsAsConnected() throws Exception {
        connection.acceptAdapterOutput(
                "{\"msg\":\"ICE connection established, forwarding game data\","
                        + "\"remotePlayerId\":303}");

        JsonNode up = next();
        assertEquals("onConnected", up.path("method").asText());
        assertEquals(303, up.path("params").path(1).asInt());
    }

    @Test
    void gameLinkLinesBecomeConnectionStateChanges() throws Exception {
        connection.acceptAdapterOutput("{\"lifecycle\":\"game.connected\"}");
        connection.acceptAdapterOutput("{\"lifecycle\":\"game.disconnected\"}");

        assertEquals("Connected", next().path("params").path(0).asText());
        assertEquals("Disconnected", next().path("params").path(0).asText());
    }

    /**
     * A notification produced before {@link PioneerAdapterConnection#close()} is delivered by the
     * time it returns: launch-ice reads whether pioneer's game disconnected right after closing,
     * and pioneer logs {@code game.disconnected} just before it exits. A slow handler makes the
     * delivery late enough to tell.
     */
    @Test
    void aNotificationQueuedBeforeCloseIsDeliveredByTheTimeItReturns() {
        AtomicBoolean gameLeft = new AtomicBoolean();
        connection.registerNotification(
                "onConnectionStateChanged",
                node -> {
                    sleepQuietly(300);
                    gameLeft.set("Disconnected".equals(node.path("params").path(0).asText()));
                });

        connection.acceptAdapterOutput("{\"lifecycle\":\"game.disconnected\"}");
        connection.close();

        assertTrue(gameLeft.get(), "game.disconnected must be delivered before close returns");
    }

    /** A handler that closes the connection does not wait on its own delivery thread. */
    @Test
    void aHandlerCanCloseTheConnection() throws Exception {
        CompletableFuture<Long> closedIn = new CompletableFuture<>();
        connection.registerNotification(
                "onConnectionStateChanged",
                node -> {
                    long start = System.nanoTime();
                    connection.close();
                    closedIn.complete(System.nanoTime() - start);
                });

        connection.acceptAdapterOutput("{\"lifecycle\":\"game.disconnected\"}");

        assertTrue(
                closedIn.get(5, TimeUnit.SECONDS) < TimeUnit.MILLISECONDS.toNanos(500),
                "close from a handler must return without waiting for its own delivery");
    }

    private static void sleepQuietly(final long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void quitClosesTheLinkWhichIsHowPioneerIsToldToExit() throws Exception {
        connection.call("quit").get();

        assertEquals(-1, pioneer.getInputStream().read(), "pioneer sees the link close");
        assertFalse(connection.isOpen());
        assertEquals(IceAdapterConnection.DisconnectReason.LOCAL_CLOSE, awaitDisconnect().reason());
    }

    @Test
    void pioneerClosingTheLinkIsARemoteClose() throws Exception {
        pioneer.close();

        assertEquals(
                IceAdapterConnection.DisconnectReason.REMOTE_CLOSE, awaitDisconnect().reason());
        ExecutionException failed =
                assertThrows(
                        ExecutionException.class,
                        () -> connection.call("hostGame", "SCMP_001").get());
        assertInstanceOf(IOException.class, failed.getCause());
    }

    @Test
    void theJavaAdaptersSignallingIsNotRelayedForPioneer() {
        assertFalse(connection.relaysIceThroughLobby());
    }

    private IceAdapterConnection.DisconnectEvent awaitDisconnect() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (connection.disconnectEvent().isPresent()) {
                return connection.disconnectEvent().get();
            }
            Thread.sleep(10);
        }
        throw new AssertionError("no disconnect reported");
    }
}
