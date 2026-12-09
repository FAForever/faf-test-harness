package com.faforever.testharness.client.ice;

import com.faforever.testharness.client.config.IceAdapterFlavour;
import com.faforever.testharness.client.config.MockClientConfig;
import java.time.Duration;

/**
 * Builds the client's link to an adapter of either flavour: the Java adapter's JSON-RPC connection
 * or faf-pioneer's GPGNet server. Both answer to {@link IceAdapterConnection}'s API, so whoever
 * holds the link does not need to know which adapter is behind it.
 */
public final class AdapterConnections {

    /** Delay between the Java adapter's connect attempts, as its default. */
    private static final Duration RETRY_DELAY = Duration.ofMillis(200);

    /** How long one call to the Java adapter waits for its answer, as its default. */
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);

    private AdapterConnections() {}

    /**
     * The link to the adapter a configuration launches.
     *
     * @param config the validated configuration
     * @return a JSON-RPC connection to {@code iceAdapterRpcPort} for the Java adapter, or a GPGNet
     *     server on that port for faf-pioneer to connect to
     */
    public static IceAdapterConnection forConfig(final MockClientConfig config) {
        return forFlavour(config.iceAdapterFlavour(), config.iceAdapterRpcPort());
    }

    /**
     * The link to an adapter of {@code flavour} on {@code port}.
     *
     * @param flavour the adapter's flavour
     * @param port the Java adapter's {@code --rpc-port}, or faf-pioneer's {@code
     *     --gpgnet-client-port}
     * @return the link, not yet connected
     */
    public static IceAdapterConnection forFlavour(final IceAdapterFlavour flavour, final int port) {
        return flavour == IceAdapterFlavour.PIONEER
                ? new PioneerAdapterConnection(port)
                : new IceAdapterConnection(port);
    }

    /**
     * The link to an adapter of {@code flavour} on {@code port}, which may take up to {@code
     * connectWindow} to come up: pioneer's accept window, or the Java adapter's connect retries
     * spread over it.
     *
     * @param flavour the adapter's flavour
     * @param port the Java adapter's {@code --rpc-port}, or faf-pioneer's {@code
     *     --gpgnet-client-port}
     * @param connectWindow how long {@link IceAdapterConnection#connect()} may take; positive
     * @return the link, not yet connected
     */
    public static IceAdapterConnection forFlavour(
            final IceAdapterFlavour flavour, final int port, final Duration connectWindow) {
        if (flavour == IceAdapterFlavour.PIONEER) {
            return new PioneerAdapterConnection(port, connectWindow);
        }
        int attempts =
                (int)
                        Math.max(
                                1,
                                Math.min(
                                        Integer.MAX_VALUE,
                                        connectWindow.toMillis() / RETRY_DELAY.toMillis()));
        return new IceAdapterConnection(port, attempts, RETRY_DELAY, CALL_TIMEOUT);
    }
}
