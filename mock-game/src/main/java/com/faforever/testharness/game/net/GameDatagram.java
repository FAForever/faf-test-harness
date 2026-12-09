package com.faforever.testharness.game.net;

import java.nio.ByteBuffer;

/**
 * The mock game's simulated per-tick UDP payload (WBS-3.2.2.5). This is a format <em>we</em>
 * define, not the real game's: both ends of a test are mock games and the ICE adapter proxies
 * datagrams opaquely, so the only requirement is that it is small and self-describing enough for
 * the receiving side (WBS-3.2.2.6 / R58b) to assert delivery and ordering.
 *
 * <p>Wire layout is a {@value #BYTES}-byte header, big-endian: {@code senderId} (int32), {@code
 * sequence} (int64), {@code timestampMillis} (int64), optionally followed by zero padding up to
 * {@value #MAX_BYTES} bytes in all. The padding carries nothing; it exists so a run can send
 * datagrams the size Forged Alliance sends (its packets are at most {@value #MAX_BYTES} bytes)
 * rather than only the bare header, since an adapter's queues and its relay behave differently
 * under larger packets. Without {@code --packet-bytes} every datagram is the bare header, as it
 * always was.
 *
 * @param senderId the emitting mock game's FAF player id
 * @param sequence a per-peer monotonic sequence number, so the receiver can detect loss/reordering
 * @param timestampMillis the sender's wall-clock time at emission ({@link
 *     System#currentTimeMillis()})
 */
public record GameDatagram(int senderId, long sequence, long timestampMillis) {

    /**
     * Header size, and the smallest datagram: int32 senderId + int64 sequence + int64 timestamp.
     */
    public static final int BYTES = Integer.BYTES + Long.BYTES + Long.BYTES;

    /** The largest datagram: Forged Alliance never sends a game packet above 512 bytes. */
    public static final int MAX_BYTES = 512;

    /**
     * Encode to the bare {@value #BYTES}-byte wire form.
     *
     * @return the encoded bytes
     */
    public byte[] toBytes() {
        return toBytes(BYTES);
    }

    /**
     * Encode to {@code size} bytes: the header, then zero padding.
     *
     * @param size the datagram size, {@value #BYTES} to {@value #MAX_BYTES}
     * @return the encoded bytes
     * @throws IllegalArgumentException if {@code size} is outside that range
     */
    public byte[] toBytes(final int size) {
        if (size < BYTES || size > MAX_BYTES) {
            throw new IllegalArgumentException(
                    "GameDatagram size must be " + BYTES + " to " + MAX_BYTES + ": " + size);
        }
        return ByteBuffer.allocate(size)
                .putInt(senderId)
                .putLong(sequence)
                .putLong(timestampMillis)
                .array();
    }

    /**
     * Decode from a received datagram's backing array.
     *
     * @param data the datagram's data buffer (e.g. {@code packet.getData()})
     * @param length the number of valid bytes (e.g. {@code packet.getLength()})
     * @return the decoded datagram; any padding after the header is ignored
     * @throws IllegalArgumentException if {@code length} is outside {@value #BYTES} to {@value
     *     #MAX_BYTES}
     */
    public static GameDatagram parse(final byte[] data, final int length) {
        if (length < BYTES || length > MAX_BYTES) {
            throw new IllegalArgumentException(
                    "GameDatagram is " + BYTES + " to " + MAX_BYTES + " bytes, got " + length);
        }
        ByteBuffer buffer = ByteBuffer.wrap(data, 0, length);
        return new GameDatagram(buffer.getInt(), buffer.getLong(), buffer.getLong());
    }
}
