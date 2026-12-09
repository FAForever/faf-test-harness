package com.faforever.testharness.client.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import picocli.CommandLine;

/** The adapter-flavour and mock-game traffic options, through every layer of the loader. */
final class IceAdapterFlavourConfigTest {

    private static final List<String> BASE =
            List.of(
                    "--lobby-websocket-url=wss://ws.faforever.xyz",
                    "--oauth-access-token-file=/nonexistent/token",
                    "--unique-id=x");

    private static MockClientConfig load(final Map<String, String> env, final String... extra) {
        List<String> args = new ArrayList<>(BASE);
        args.addAll(List.of(extra));
        return ConfigLoader.load(args.toArray(String[]::new), env).orElseThrow();
    }

    @Test
    void theDefaultIsTheJavaAdapterWithTodaysTraffic() {
        MockClientConfig config = load(Map.of());

        assertEquals(IceAdapterFlavour.JAVA, config.iceAdapterFlavour());
        assertEquals(Optional.empty(), config.icebreakerApiRoot());
        assertEquals(List.of(), config.iceAdapterExtraArgs());
        assertEquals(100, config.mockGameSendIntervalMs());
        assertEquals(20, config.mockGamePacketBytes());
        assertEquals(0, config.mockGameBurstSize());
    }

    @Test
    void pioneerIsSelectedFromTheEnvironmentIgnoringCase() {
        MockClientConfig config =
                load(
                        Map.of(
                                "FAF_MOCK_CLIENT_ICE_ADAPTER_FLAVOUR", "Pioneer",
                                "FAF_MOCK_CLIENT_ICEBREAKER_API_ROOT", "http://127.0.0.1:18080"));

        assertEquals(IceAdapterFlavour.PIONEER, config.iceAdapterFlavour());
        assertEquals(Optional.of(URI.create("http://127.0.0.1:18080")), config.icebreakerApiRoot());
    }

    @Test
    void pioneerWithoutAnApiRootIsAUsageError() {
        CommandLine.ParameterException refused =
                assertThrows(
                        CommandLine.ParameterException.class,
                        () -> load(Map.of(), "--ice-adapter-flavour=pioneer", "run"));
        assertTrue(refused.getMessage().contains("--icebreaker-api-root"), refused.getMessage());
    }

    @Test
    void anUnknownFlavourNamesTheAcceptedOnes() {
        CommandLine.ParameterException refused =
                assertThrows(
                        CommandLine.ParameterException.class,
                        () -> load(Map.of(), "--ice-adapter-flavour=rust", "run"));
        assertTrue(refused.getMessage().contains("java, pioneer"), refused.getMessage());
    }

    @Test
    void extraArgsAreSplitOnWhitespace() {
        MockClientConfig config =
                load(Map.of(), "--ice-adapter-extra-args=--a=1   --b 2", "--player-login=x");

        assertEquals(List.of("--a=1", "--b", "2"), config.iceAdapterExtraArgs());
    }

    @Test
    void trafficOptionsReachTheMockGameSlice() {
        MockGameSettings game =
                MockGameSettings.from(
                        load(
                                Map.of(),
                                "--mock-game-send-interval-ms=33",
                                "--mock-game-packet-bytes=512",
                                "--mock-game-burst-size=4",
                                "--mock-game-burst-interval-ms=250"));

        assertEquals(33, game.sendIntervalMs());
        assertEquals(512, game.packetBytes());
        assertEquals(4, game.burstSize());
        assertEquals(250, game.burstIntervalMs());
    }

    @Test
    void anOversizedPacketIsAUsageError() {
        assertThrows(
                CommandLine.ParameterException.class,
                () -> load(Map.of(), "--mock-game-packet-bytes=600", "run"));
    }

    @Test
    void theAdapterSliceCarriesTheFlavour() {
        IceAdapterSettings settings =
                IceAdapterSettings.from(
                        load(
                                Map.of(),
                                "--ice-adapter-flavour=pioneer",
                                "--icebreaker-api-root=http://127.0.0.1:18080",
                                "--ice-adapter-access-token-file=/tmp/t"));

        assertEquals(IceAdapterFlavour.PIONEER, settings.flavour());
        assertEquals(Optional.of(Path.of("/tmp/t")), settings.accessTokenFile());
    }
}
