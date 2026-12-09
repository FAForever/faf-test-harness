package com.faforever.testharness.client.config;

import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * Which ICE adapter the harness drives, and so how the client talks to it.
 *
 * <p>The two adapters FAF has stand in the same place between the client and the game, but the
 * client reaches them differently:
 *
 * <ul>
 *   <li>{@link #JAVA}: {@code faf-ice-adapter} (java-ice-adapter). The client connects to the
 *       adapter's JSON-RPC server, sends the lobby's game commands as RPC calls ({@code hostGame},
 *       {@code joinGame}, ...), relays ICE candidates through the lobby's {@code ice_msg}, and the
 *       adapter answers the game's {@code GameState Idle} with {@code CreateLobby} itself.
 *   <li>{@link #PIONEER}: {@code faf-pioneer}. The client runs a GPGNet server that the adapter
 *       connects to (its {@code --gpgnet-client-port}). The adapter forwards everything the game
 *       says over it, and the client sends the lobby's game commands as GPGNet frames, answering
 *       {@code GameState Idle} with {@code CreateLobby} itself, as downlords-faf-client's pioneer
 *       branch does. ICE signalling runs through faf-icebreaker, which the adapter reaches on its
 *       own with the client's access token, so the lobby's {@code ice_msg} is not used.
 * </ul>
 *
 * <p>{@link #JAVA} is the default, so a run that names no flavour behaves as it always did.
 */
public enum IceAdapterFlavour {

    /** {@code faf-ice-adapter}, driven over JSON-RPC. */
    JAVA,

    /** {@code faf-pioneer}, driven over a GPGNet connection it opens to the client. */
    PIONEER;

    /**
     * The flavour as it is written on the command line and in config files.
     *
     * @return {@code java} or {@code pioneer}
     */
    public String id() {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * Reads a flavour as an operator writes it, ignoring case.
     *
     * @param value the configured value, e.g. {@code pioneer}
     * @return the flavour
     * @throws IllegalArgumentException if {@code value} names no flavour
     */
    public static IceAdapterFlavour parse(final String value) {
        if (value != null) {
            for (IceAdapterFlavour flavour : values()) {
                if (flavour.id().equalsIgnoreCase(value.trim())) {
                    return flavour;
                }
            }
        }
        throw new IllegalArgumentException(
                "--ice-adapter-flavour must be one of "
                        + Arrays.stream(values())
                                .map(IceAdapterFlavour::id)
                                .collect(Collectors.joining(", "))
                        + "; got "
                        + value);
    }
}
