package com.faforever.testharness.client.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.faforever.testharness.client.config.ConfigLoader;
import com.faforever.testharness.client.config.IceAdapterFlavour;
import com.faforever.testharness.client.config.MockClientConfig;
import com.faforever.testharness.client.ice.PioneerAdapterConnection;
import com.faforever.testharness.client.lobby.SessionState;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@code session}'s verdict on faf-pioneer: the same checks as on the Java adapter, fed from
 * pioneer's lifecycle log lines instead of RPC notifications.
 */
final class PioneerSessionVerdictTest {

    @TempDir private Path dir;

    private MockClientConfig pioneerBase(final String... extra) throws IOException {
        Path token = Files.writeString(dir.resolve("token.txt"), "token");
        List<String> args =
                new ArrayList<>(
                        List.of(
                                "--lobby-websocket-url=wss://ws.faforever.xyz",
                                "--oauth-access-token-file=" + token,
                                "--unique-id=x",
                                "--ice-adapter-flavour=pioneer",
                                "--icebreaker-api-root=https://api.faforever.xyz/ice"));
        args.addAll(List.of(extra));
        return ConfigLoader.load(args.toArray(String[]::new), Map.of()).orElseThrow();
    }

    private SessionPeer peer(final String label, final int id) throws IOException {
        SessionPeer peer =
                new SessionPeer(
                        label,
                        "joiner",
                        MultiPeerSession.joinConfig(
                                pioneerBase(),
                                new MultiPeerSession.AdapterPorts(
                                        43000 + id, 44000 + id, 45000 + id),
                                1));
        peer.identity(new SessionState(id, label, "", "", Map.of(), "2026-12-09T00:00:00Z"));
        return peer;
    }

    @Test
    void everyPeerKeepsTheFlavourAndUsesItsOwnLobbyToken() throws IOException {
        MockClientConfig peer =
                MultiPeerSession.joinConfig(
                        pioneerBase("--ice-adapter-access-token-file=" + dir.resolve("shared")),
                        new MultiPeerSession.AdapterPorts(40011, 40012, 40013),
                        1);

        assertEquals(IceAdapterFlavour.PIONEER, peer.iceAdapterFlavour());
        assertEquals(
                Optional.of(URI.create("https://api.faforever.xyz/ice")), peer.icebreakerApiRoot());
        assertEquals(Optional.empty(), peer.iceAdapterAccessTokenFile());
    }

    @Test
    void pioneersPeerStateLinesDecideTheMeshAsOnConnectedDoes() throws Exception {
        SessionPeer host = peer("A", 7982);
        SessionPeer joiner = peer("B", 330072);
        int port;
        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        PioneerAdapterConnection adapter =
                new PioneerAdapterConnection(port, Duration.ofSeconds(1));
        try {
            // What SessionPeer registers on its adapter link, whichever flavour it is.
            adapter.registerNotification("onConnected", host::recordVerdict);
            adapter.prepareForLaunch(7982, "A");

            adapter.acceptAdapterOutput(
                    "{\"lifecycle\":\"peer.state\",\"remotePlayerId\":330072,"
                            + "\"state\":\"Connected\"}");
            assertTrue(
                    eventually(
                            () -> {
                                host.drainVerdicts("full mesh");
                                return host.reportsConnected(joiner);
                            }),
                    "pioneer's Connected is the mesh verdict");

            int mark = host.observed().size();
            adapter.acceptAdapterOutput(
                    "{\"lifecycle\":\"peer.state\",\"remotePlayerId\":330072,"
                            + "\"state\":\"Failed\"}");
            assertTrue(
                    eventually(
                            () -> {
                                host.drainVerdicts("loss");
                                return host.reportedLostSince(mark, joiner);
                            }),
                    "pioneer's Failed is a reported loss");
            assertFalse(host.reportsConnected(joiner));
        } finally {
            adapter.close();
        }
    }

    private static boolean eventually(final BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(10);
        }
        return condition.getAsBoolean();
    }
}
