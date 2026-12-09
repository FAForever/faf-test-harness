package com.faforever.testharness.client.ice;

import com.faforever.testharness.client.config.IceAdapterFlavour;
import com.faforever.testharness.client.config.MockClientConfig;

/**
 * Builds the client's link to an adapter of either flavour: the Java adapter's JSON-RPC connection
 * or faf-pioneer's GPGNet server. Both answer to {@link IceAdapterConnection}'s API, so whoever
 * holds the link does not need to know which adapter is behind it.
 */
public final class AdapterConnections {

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
}
