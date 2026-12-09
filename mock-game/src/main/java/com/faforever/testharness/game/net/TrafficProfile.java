package com.faforever.testharness.game.net;

import java.time.Duration;
import java.util.Objects;

/**
 * The shape of the peer traffic one mock game sends: how often, how large, and whether it comes in
 * bursts.
 *
 * <p>Forged Alliance does not send one small packet ten times a second. Its simulation exchanges
 * packets of up to {@value GameDatagram#MAX_BYTES} bytes, and a game in a busy moment sends several
 * at once. An adapter that passes the steady trickle can still stall on a burst, and a stall is
 * what players feel. The profile lets a run ask for that shape; {@link #DEFAULT} is the trickle
 * mock-game always sent, so a run that asks for nothing behaves as before.
 *
 * <p><b>Usage:</b>
 *
 * <pre>{@code
 * TrafficProfile fa = new TrafficProfile(Duration.ofMillis(100), 512, 5, Duration.ofSeconds(1));
 * }</pre>
 *
 * @param interval delay between regular send rounds, one datagram per peer per round; positive
 * @param packetBytes size of every datagram, {@value GameDatagram#BYTES} to {@value
 *     GameDatagram#MAX_BYTES}
 * @param burstSize extra datagrams sent to each peer back to back at every burst; {@code 0} sends
 *     no bursts
 * @param burstInterval delay between bursts; positive when {@code burstSize} is, ignored otherwise
 */
public record TrafficProfile(
        Duration interval, int packetBytes, int burstSize, Duration burstInterval) {

    /**
     * The regular cadence mock-game has always used: one datagram per peer every 100 ms. A
     * judgement call, not a measurement: slow enough that a session does not flood its own logs,
     * fast enough that a few seconds of a live session is enough evidence for the exchange test.
     */
    public static final Duration DEFAULT_INTERVAL = Duration.ofMillis(100);

    /** The traffic mock-game sent before the profile existed: bare 20-byte datagrams, no bursts. */
    public static final TrafficProfile DEFAULT =
            new TrafficProfile(DEFAULT_INTERVAL, GameDatagram.BYTES, 0, Duration.ZERO);

    /**
     * Validates the profile.
     *
     * @throws NullPointerException if a duration is {@code null}
     * @throws IllegalArgumentException if a value is out of range
     */
    public TrafficProfile {
        Objects.requireNonNull(interval, "interval");
        Objects.requireNonNull(burstInterval, "burstInterval");
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive: " + interval);
        }
        if (packetBytes < GameDatagram.BYTES || packetBytes > GameDatagram.MAX_BYTES) {
            throw new IllegalArgumentException(
                    "packetBytes must be "
                            + GameDatagram.BYTES
                            + " to "
                            + GameDatagram.MAX_BYTES
                            + ": "
                            + packetBytes);
        }
        if (burstSize < 0) {
            throw new IllegalArgumentException("burstSize must not be negative: " + burstSize);
        }
        if (burstSize > 0 && (burstInterval.isZero() || burstInterval.isNegative())) {
            throw new IllegalArgumentException(
                    "burstInterval must be positive when bursts are on: " + burstInterval);
        }
    }

    /**
     * A profile with the default size and no bursts, at {@code interval}.
     *
     * @param interval delay between send rounds; positive
     * @return the profile
     */
    public static TrafficProfile steady(final Duration interval) {
        return new TrafficProfile(interval, GameDatagram.BYTES, 0, Duration.ZERO);
    }

    /**
     * Whether bursts are on.
     *
     * @return {@code true} if every burst interval sends {@link #burstSize()} extra datagrams
     */
    public boolean bursts() {
        return burstSize > 0;
    }

    /**
     * The profile in words, for the line that announces the traffic. The default profile reads
     * exactly as that line always did.
     *
     * @return for example {@code one 20-byte datagram per peer every 100 ms}, plus {@code , and a
     *     burst of 5 every 1000 ms} when bursts are on
     */
    public String describe() {
        String steady =
                packetBytes == GameDatagram.BYTES
                        ? "one datagram per peer every " + interval.toMillis() + " ms"
                        : "one "
                                + packetBytes
                                + "-byte datagram per peer every "
                                + interval.toMillis()
                                + " ms";
        if (!bursts()) {
            return steady;
        }
        return steady
                + ", and a burst of "
                + burstSize
                + " per peer every "
                + burstInterval.toMillis()
                + " ms";
    }
}
