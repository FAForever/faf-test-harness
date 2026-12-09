package com.faforever.testharness.game.config;

import com.faforever.testharness.game.net.GameDatagram;
import com.faforever.testharness.game.net.TrafficProfile;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Immutable launch configuration for one mock-game instance (WBS-3.2.1.1), parsed from the argv the
 * Mock Client's {@code MockGameLauncher} (WBS-3.1.2.3) passes at spawn
 * (subprocess-orchestration-spec.md §2.8). The launcher and {@link MockGameCli} are two ends of one
 * contract: the argument list changes only when both change together.
 *
 * <p>Deliberately smaller than the client's {@code MockClientConfig}: the game has exactly one
 * caller (the launcher), so there are no environment-variable or config-file sources. Every field
 * that states a <em>session fact</em> — the ports, the identity, the game uid — comes from a
 * required argument, because guessing one is always wrong. {@code launchDelaySeconds} is the one
 * exception and is defaulted; see {@link MockGameCli} for why.
 *
 * @param gpgNetPort TCP port of the ICE adapter's local GPGNet server the game connects to; must
 *     match the port the adapter was started with
 * @param lobbyPort fallback UDP port for lobby/peer traffic: the game binds the port the adapter
 *     announces in {@code CreateLobby}, and this one only when that frame carries no usable port
 *     (WBS-4.3.2, #321)
 * @param playerId FAF player id of the owning client's session
 * @param playerLogin FAF player login of the owning client's session
 * @param gameUid id of the game being played, from the lobby's {@code game_launch.uid}. Zero means
 *     no orchestrated session, which is what the standalone {@code launch-game} diagnostic passes.
 *     A mock adaptation, since the real client hands Forged Alliance its game uid inside the {@code
 *     /savereplay} URL and the {@code /log} filename rather than as its own flag
 * @param gameOptions a set of game options to be sent by the host. Ignored if this is a joiner. Can
 *     be empty.
 * @param launchDelaySeconds how long the game sits in the lobby before starting the match on its
 *     own; negative means it never does, and the match is then launched only on an explicit {@code
 *     launchMatch()}. Read through {@link #launchDelay()} rather than directly
 * @param lobbyTimeoutSeconds how long the game waits in LOBBY for something to drive it into a role
 *     before giving up; negative, the default, waits forever, which is the behaviour the game has
 *     always had. Read through {@link #lobbyTimeout()} rather than directly
 * @param udpDropPercent percentage of outbound peer datagrams the UDP sender suppresses, {@code 0}
 *     (the default) to {@code 100} — the network-fault-injection knob of WBS-5.1. Zero is the
 *     behaviour that existed before the flag
 * @param crashAfterSeconds how long after the game enters a real session it halts the JVM without
 *     an orderly shutdown, standing in for a game crash (WBS-5.2); negative, the default, never
 *     crashes. Read through {@link #crashDelay()} rather than directly
 * @param sendIntervalMillis milliseconds between the regular peer-traffic rounds, one datagram per
 *     peer per round; {@code 100} is the cadence the game has always had
 * @param packetBytes size of every peer datagram, {@code 20} (the bare header, as always) to {@code
 *     512} (Forged Alliance's largest packet)
 * @param burstSize extra datagrams sent to each peer back to back every {@code
 *     burstIntervalMillis}; {@code 0}, the default, sends no bursts
 * @param burstIntervalMillis milliseconds between bursts; read only when {@code burstSize} is
 *     positive
 */
public record MockGameConfig(
        int gpgNetPort,
        int lobbyPort,
        int playerId,
        String playerLogin,
        int gameUid,
        Map<String, String> gameOptions,
        int launchDelaySeconds,
        int lobbyTimeoutSeconds,
        int udpDropPercent,
        int crashAfterSeconds,
        int sendIntervalMillis,
        int packetBytes,
        int burstSize,
        int burstIntervalMillis) {

    /** Default for {@code sendIntervalMillis}: the cadence mock-game has always used. */
    public static final int DEFAULT_SEND_INTERVAL_MILLIS = 100;

    /** Default for {@code packetBytes}: the bare datagram header, as mock-game always sent. */
    public static final int DEFAULT_PACKET_BYTES = GameDatagram.BYTES;

    /** Default for {@code burstIntervalMillis}, read only once bursts are switched on. */
    public static final int DEFAULT_BURST_INTERVAL_MILLIS = 1000;

    /**
     * A config with today's traffic: one bare datagram per peer every 100 ms, no bursts. The
     * constructor every caller used before the traffic options existed.
     *
     * @param gpgNetPort see the record
     * @param lobbyPort see the record
     * @param playerId see the record
     * @param playerLogin see the record
     * @param gameUid see the record
     * @param gameOptions see the record
     * @param launchDelaySeconds see the record
     * @param lobbyTimeoutSeconds see the record
     * @param udpDropPercent see the record
     * @param crashAfterSeconds see the record
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public MockGameConfig(
            final int gpgNetPort,
            final int lobbyPort,
            final int playerId,
            final String playerLogin,
            final int gameUid,
            final Map<String, String> gameOptions,
            final int launchDelaySeconds,
            final int lobbyTimeoutSeconds,
            final int udpDropPercent,
            final int crashAfterSeconds) {
        this(
                gpgNetPort,
                lobbyPort,
                playerId,
                playerLogin,
                gameUid,
                gameOptions,
                launchDelaySeconds,
                lobbyTimeoutSeconds,
                udpDropPercent,
                crashAfterSeconds,
                DEFAULT_SEND_INTERVAL_MILLIS,
                DEFAULT_PACKET_BYTES,
                0,
                DEFAULT_BURST_INTERVAL_MILLIS);
    }

    /**
     * The peer traffic this game sends, as the traffic session wants it.
     *
     * @return the interval, datagram size and bursts
     * @throws IllegalArgumentException if a value is out of range; {@link MockGameCli} rejects
     *     those first, as a usage error
     */
    public TrafficProfile trafficProfile() {
        return new TrafficProfile(
                Duration.ofMillis(sendIntervalMillis),
                packetBytes,
                burstSize,
                // Unread without bursts, and zero there, so a run that asks for no bursts has
                // exactly the profile mock-game always had.
                burstSize > 0 ? Duration.ofMillis(burstIntervalMillis) : Duration.ZERO);
    }

    /**
     * The auto-launch delay as the lifecycle wants it: a duration to arm the timer with, or empty
     * when this game must not launch on its own.
     *
     * <p>Empty is what a multi-peer session needs (WBS-4.3.1). The FAF server only accepts a {@code
     * game_join} while the game is in {@code GameState.LOBBY} and moves it out of that state the
     * moment the <em>host</em> reports {@code GameState Launching} (faf-server {@code
     * lobbyconnection.command_game_join} and {@code gameconnection._handle_game_state}), so a host
     * that auto-launches on a timer makes itself unjoinable while the joiner is still booting.
     *
     * @return the delay to arm the launch timer with, or empty to never auto-launch
     */
    public Optional<Duration> launchDelay() {
        return launchDelaySeconds < 0
                ? Optional.empty()
                : Optional.of(Duration.ofSeconds(launchDelaySeconds));
    }

    /**
     * How long to wait in LOBBY before giving up, or empty to wait indefinitely (WBS-3.2.1.3,
     * #323).
     *
     * <p>Empty is the default and is the behaviour the game has always had: a mock game that
     * nothing drives into a role sits in the lobby exactly as a real game does, which is what a
     * consumer asserting on the GPGNet handshake wants. The cost of that is who ends the run — the
     * consumer has to, and a signal-terminated run reports 143 or 130 rather than a harness code,
     * so a run that did what was asked looks like one that was killed for hanging. Setting this
     * lets the game give up on its own and exit through {@link
     * com.faforever.testharness.game.config.ExitCodes#LOBBY_TIMEOUT} instead.
     *
     * @return the lobby wait to arm, or empty to wait forever
     */
    public Optional<Duration> lobbyTimeout() {
        return lobbyTimeoutSeconds < 0
                ? Optional.empty()
                : Optional.of(Duration.ofSeconds(lobbyTimeoutSeconds));
    }

    /**
     * The injected-crash delay as the lifecycle wants it: a duration to arm the crash timer with,
     * or empty when this game must never crash (WBS-5.2).
     *
     * <p>Mirrors {@link #launchDelay()} exactly, negative sentinel included, because the two are
     * the same kind of knob and an operator who has learned one should not have to learn the other.
     * That makes {@code 0} a real value rather than a second way of spelling "off": it arms the
     * crash the instant the game enters a session, which is the shortest fault the flag can express
     * and the one a deterministic test wants.
     *
     * @return the delay to arm the crash timer with, or empty to never crash
     */
    public Optional<Duration> crashDelay() {
        return crashAfterSeconds < 0
                ? Optional.empty()
                : Optional.of(Duration.ofSeconds(crashAfterSeconds));
    }
}
