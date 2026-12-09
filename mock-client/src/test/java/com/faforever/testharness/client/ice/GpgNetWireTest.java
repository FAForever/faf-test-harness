package com.faforever.testharness.client.ice;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.faforever.testharness.game.gpgnet.GpgNetCodec;
import com.faforever.testharness.game.gpgnet.GpgNetFrame;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import org.junit.jupiter.api.Test;

/** The client's GPGNet codec against the game's: the same frame must be the same bytes. */
final class GpgNetWireTest {

    @Test
    void encodesExactlyAsTheGameDoes() {
        GpgNetWire.Frame client = GpgNetWire.Frame.of("CreateLobby", 0, 0, "Rhiza", 42, 1);
        GpgNetFrame game = GpgNetFrame.of("CreateLobby", 0, 0, "Rhiza", 42, 1);

        assertArrayEquals(GpgNetCodec.encode(game), GpgNetWire.encode(client));
    }

    @Test
    void readsWhatTheGameWrites() throws Exception {
        byte[] bytes = GpgNetCodec.encode(GpgNetFrame.of("GameState", "Idle"));

        GpgNetWire.Frame frame = GpgNetWire.read(new ByteArrayInputStream(bytes));

        assertEquals(GpgNetWire.Frame.of("GameState", "Idle"), frame);
    }

    @Test
    void aStreamEndingInsideAFrameIsAnEof() {
        byte[] bytes = GpgNetWire.encode(GpgNetWire.Frame.of("JoinGame", "127.0.0.1:0", "x", 7));
        byte[] truncated = java.util.Arrays.copyOf(bytes, bytes.length - 2);

        assertThrows(
                EOFException.class, () -> GpgNetWire.read(new ByteArrayInputStream(truncated)));
    }

    @Test
    void onlyIntegersAndStringsAreArguments() {
        assertThrows(IllegalArgumentException.class, () -> GpgNetWire.Frame.of("X", 1.5));
    }
}
