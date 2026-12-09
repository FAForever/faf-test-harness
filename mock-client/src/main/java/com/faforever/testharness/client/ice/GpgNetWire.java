package com.faforever.testharness.client.ice;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The client's end of a GPGNet connection: the framing the FAF client speaks to faf-pioneer on its
 * {@code --gpgnet-client-port}.
 *
 * <p>The format is the one the game speaks (gpgnet-format-spec.md): a length-prefixed command name,
 * an argument count, and per argument a type tag ({@code 0} for a little-endian int32, {@code 1}
 * for a length-prefixed UTF-8 string) and its value. mock-game has its own codec for the game's
 * end; this one is the client's, kept here because mock-client does not ship mock-game's classes,
 * and {@code GpgNetWireTest} holds the two to the same bytes.
 */
public final class GpgNetWire {

    /** Type tag of an int32 argument. */
    private static final int TAG_INT = 0x00;

    /** Type tag of a string argument. */
    private static final int TAG_STRING = 0x01;

    /** Upper bound on the argument count, as in the game's own reader. */
    private static final int MAX_ARGS = 10;

    /** Upper bound on one string, guarding against a desynchronised stream. */
    private static final int MAX_STRING_BYTES = 1024 * 1024;

    private GpgNetWire() {}

    /**
     * One GPGNet message.
     *
     * @param command the command name, e.g. {@code GameState}
     * @param args the arguments, each an {@link Integer} or a {@link String}
     */
    public record Frame(String command, List<Object> args) {

        /**
         * Validates the frame.
         *
         * @param command the command name
         * @param args the arguments
         * @throws IllegalArgumentException if an argument is neither an integer nor a string, or
         *     there are more than ten
         */
        public Frame {
            Objects.requireNonNull(command, "command");
            args = List.copyOf(args);
            if (args.size() > MAX_ARGS) {
                throw new IllegalArgumentException(
                        "GPGNet frame " + command + " has more than " + MAX_ARGS + " arguments");
            }
            for (Object arg : args) {
                if (!(arg instanceof Integer) && !(arg instanceof String)) {
                    throw new IllegalArgumentException(
                            "GPGNet arguments are integers or strings, not " + arg.getClass());
                }
            }
        }

        /**
         * A frame from its command and arguments.
         *
         * @param command the command name
         * @param args the arguments
         * @return the frame
         */
        public static Frame of(final String command, final Object... args) {
            return new Frame(command, List.of(args));
        }
    }

    /**
     * Encodes a frame to its wire bytes.
     *
     * @param frame the frame
     * @return the bytes
     */
    public static byte[] encode(final Frame frame) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeString(out, frame.command());
        writeInt(out, frame.args().size());
        for (Object arg : frame.args()) {
            if (arg instanceof Integer value) {
                out.write(TAG_INT);
                writeInt(out, value);
            } else {
                out.write(TAG_STRING);
                writeString(out, (String) arg);
            }
        }
        return out.toByteArray();
    }

    /**
     * Reads one frame, blocking until it is complete.
     *
     * @param in the stream
     * @return the frame
     * @throws EOFException if the stream ends, between frames or inside one
     * @throws IOException if the frame is malformed
     */
    public static Frame read(final InputStream in) throws IOException {
        String command = readString(in);
        int count = readInt(in);
        if (count < 0 || count > MAX_ARGS) {
            throw new IOException("GPGNet argument count out of range: " + count);
        }
        List<Object> args = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int tag = in.read();
            if (tag < 0) {
                throw new EOFException("GPGNet stream ended inside a frame");
            }
            // Any tag but int is read as a string, as the game's own reader does.
            args.add(tag == TAG_INT ? (Object) readInt(in) : readString(in));
        }
        return new Frame(command, args);
    }

    private static void writeString(final ByteArrayOutputStream out, final String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        writeInt(out, bytes.length);
        out.writeBytes(bytes);
    }

    private static void writeInt(final ByteArrayOutputStream out, final int value) {
        out.writeBytes(
                ByteBuffer.allocate(Integer.BYTES)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .putInt(value)
                        .array());
    }

    private static String readString(final InputStream in) throws IOException {
        int length = readInt(in);
        if (length < 0 || length > MAX_STRING_BYTES) {
            throw new IOException("GPGNet string length out of range: " + length);
        }
        return new String(readFully(in, length), StandardCharsets.UTF_8);
    }

    private static int readInt(final InputStream in) throws IOException {
        return ByteBuffer.wrap(readFully(in, Integer.BYTES))
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
    }

    private static byte[] readFully(final InputStream in, final int n) throws IOException {
        byte[] bytes = in.readNBytes(n);
        if (bytes.length < n) {
            throw new EOFException("GPGNet stream ended inside a frame");
        }
        return bytes;
    }
}
