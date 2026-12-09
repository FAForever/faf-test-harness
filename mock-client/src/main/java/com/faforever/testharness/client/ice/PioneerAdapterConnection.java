package com.faforever.testharness.client.ice;

import com.faforever.testharness.shared.logging.InstanceLabel;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The client's side of faf-pioneer: the GPGNet server the adapter connects to on its {@code
 * --gpgnet-client-port}, presented to the rest of the harness as the Java adapter's JSON-RPC link.
 *
 * <p>The harness speaks to an adapter in the Java adapter's vocabulary: it calls {@code hostGame},
 * {@code joinGame}, {@code connectToPeer} and {@code disconnectFromPeer}, and listens for {@code
 * onGpgNetMessageReceived}, {@code onConnectionStateChanged}, {@code onIceConnectionStateChanged}
 * and {@code onConnected}. That vocabulary is the contract between a FAF client and its adapter;
 * pioneer just carries it differently, and this class is the translation, so the lifecycle, the
 * session and their verdicts stay the same for both adapters.
 *
 * <ul>
 *   <li><b>Calls become GPGNet frames to the game.</b> {@code hostGame(map)} is sent as {@code
 *       HostGame}, {@code joinGame(login, id)} as {@code JoinGame}, {@code connectToPeer(login, id,
 *       offer)} as {@code ConnectToPeer} (without the offer flag, which pioneer decides for
 *       itself), {@code disconnectFromPeer(id)} as {@code DisconnectFromPeer}, each with the
 *       placeholder address {@code 127.0.0.1:0} that pioneer replaces with its own local proxy.
 *       That is what downlords-faf-client's pioneer branch sends ({@code GPGNetServer}, {@code
 *       GPGMessage}). {@code setLobbyInitMode} is remembered for {@code CreateLobby}; {@code
 *       setIceServers} does nothing, since pioneer fetches its servers from faf-icebreaker; {@code
 *       quit} closes the connection, which is how pioneer is told to exit.
 *   <li><b>Frames from the game become {@code onGpgNetMessageReceived}.</b> Pioneer forwards
 *       everything the game says. The client answers the game's {@code GameState Idle} with {@code
 *       CreateLobby} itself, as the real client does; the Java adapter does that on its own.
 *   <li><b>Pioneer's lifecycle log lines become the peer notifications.</b> Pioneer has no RPC to
 *       report on, so it logs JSON lines to stdout, and those with a {@code lifecycle} field are a
 *       documented contract (faf-pioneer docs/observability.md). {@code peer.state} becomes {@code
 *       onIceConnectionStateChanged} and, on {@code Connected} or on leaving it, {@code
 *       onConnected}; {@code game.connected} and {@code game.disconnected} become {@code
 *       onConnectionStateChanged}. Releases without that contract log "ICE connection established"
 *       with a {@code remotePlayerId}, which also counts as connected. The adapter's launcher hands
 *       each line to {@link #acceptAdapterOutput(String)}.
 * </ul>
 *
 * <p>Notifications are delivered on one thread of this connection's, in the order they were
 * produced by each source, so a handler never runs concurrently with another, as on the Java
 * adapter's reader thread.
 */
public final class PioneerAdapterConnection extends IceAdapterConnection {

    /** Placeholder peer address the real client sends; pioneer swaps in its own proxy. */
    static final String PLACEHOLDER_ADDRESS = "127.0.0.1:0";

    /** SLF4J logger; the access token never passes through here. */
    private static final Logger LOG = LoggerFactory.getLogger(PioneerAdapterConnection.class);

    /** How long {@link #close()} waits for the notifications already queued to be delivered. */
    private static final Duration DELIVERY_DRAIN_TIMEOUT = Duration.ofSeconds(1);

    /** How long {@link #connect()} waits for pioneer to dial in, by default. */
    private static final Duration DEFAULT_ACCEPT_WINDOW = Duration.ofSeconds(20);

    /** {@code CreateLobby}'s init mode for a custom game. */
    private static final int INIT_MODE_NORMAL = 0;

    /** JSON-RPC's "method not found", for a call pioneer has no equivalent of. */
    private static final int METHOD_NOT_FOUND = -32601;

    /** {@code CreateLobby}'s init mode for a matchmaker game. */
    private static final int INIT_MODE_AUTO = 1;

    /** Port the client's GPGNet server listens on: pioneer's {@code --gpgnet-client-port}. */
    private final int port;

    /** How long {@link #connect()} waits for pioneer to connect. */
    private final Duration acceptWindow;

    /** The constructing thread's instance label, applied on every thread this class runs. */
    private final InstanceLabel label;

    /** Parses pioneer's log lines and builds notifications. */
    private final ObjectMapper mapper = new ObjectMapper();

    /** Notification handlers by name. */
    private final Map<String, List<Consumer<JsonNode>>> handlers = new ConcurrentHashMap<>();

    /** Delivers notifications one at a time, in order. */
    private final ExecutorService delivery;

    /**
     * {@link #delivery}'s thread, once started, so a handler that closes does not wait on itself.
     */
    private volatile Thread deliveryThread;

    /** Whether each remote player's link was last reported connected. */
    private final Map<Long, Boolean> linkUp = new ConcurrentHashMap<>();

    /** Serialises frame writes. */
    private final Object writeLock = new Object();

    /** Guards against a second {@link #connect()}. */
    private final AtomicBoolean started = new AtomicBoolean();

    /** Set once {@link #close()} was called. */
    private final AtomicBoolean closeRequested = new AtomicBoolean();

    /** Set once the disconnect was reported. */
    private final AtomicBoolean disconnectFired = new AtomicBoolean();

    /** Set once pioneer connected. */
    private final AtomicBoolean opened = new AtomicBoolean();

    /** The listening socket; bound by {@link #prepareForLaunch} or, at the latest, by connect. */
    private volatile ServerSocket server;

    /** Pioneer's connection, once it dialled in. */
    private volatile Socket socket;

    /** Output of {@link #socket}; written under {@link #writeLock}. */
    private volatile OutputStream out;

    /** The disconnect listener. */
    private volatile Consumer<DisconnectEvent> disconnectListener = ignored -> {};

    /** How the connection ended, once it has. */
    private volatile DisconnectEvent disconnectEvent;

    /** This player's id, for {@code CreateLobby} and the peer notifications. */
    private volatile int playerId;

    /** This player's login, for {@code CreateLobby}. */
    private volatile String login = "mock-client";

    /** {@code CreateLobby}'s init mode, set through {@code setLobbyInitMode}. */
    private volatile int lobbyInitMode = INIT_MODE_NORMAL;

    /**
     * A connection whose GPGNet server listens on {@code port}, waiting the default 20 seconds for
     * pioneer to connect.
     *
     * @param port pioneer's {@code --gpgnet-client-port}
     */
    public PioneerAdapterConnection(final int port) {
        this(port, DEFAULT_ACCEPT_WINDOW);
    }

    /**
     * A connection whose GPGNet server listens on {@code port}.
     *
     * @param port pioneer's {@code --gpgnet-client-port}
     * @param acceptWindow how long {@link #connect()} waits for pioneer to connect; positive
     */
    public PioneerAdapterConnection(final int port, final Duration acceptWindow) {
        super(port);
        this.port = port;
        this.acceptWindow = acceptWindow;
        this.label = InstanceLabel.capture();
        this.delivery =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(label.wrap(runnable), "pioneer-notifications");
                            thread.setDaemon(true);
                            deliveryThread = thread;
                            return thread;
                        });
    }

    /**
     * Binds the GPGNet server, so it is listening before pioneer starts and dials it, and records
     * who this client is for the {@code CreateLobby} it will send.
     *
     * @param localPlayerId this player's id
     * @param localLogin this player's login
     * @throws IOException if the port cannot be bound
     */
    @Override
    public void prepareForLaunch(final int localPlayerId, final String localLogin)
            throws IOException {
        this.playerId = localPlayerId;
        this.login = localLogin;
        bind();
    }

    @Override
    public boolean relaysIceThroughLobby() {
        return false;
    }

    /**
     * Binds the server socket on loopback if it is not bound yet.
     *
     * @throws IOException if the port cannot be bound
     */
    private synchronized void bind() throws IOException {
        if (server != null) {
            return;
        }
        if (closeRequested.get()) {
            throw new IOException("closed before faf-pioneer connected");
        }
        ServerSocket listening = new ServerSocket();
        try {
            listening.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 1);
        } catch (IOException e) {
            listening.close();
            throw new IOException(
                    "cannot listen for faf-pioneer on port " + port + ": " + e.getMessage(), e);
        }
        server = listening;
        LOG.info("listening for faf-pioneer's GPGNet connection on port {}", port);
    }

    /**
     * Waits, on a thread of its own, for pioneer to connect, then reads what it forwards from the
     * game.
     *
     * @return a future completing once pioneer connected, or exceptionally if it did not within the
     *     accept window, or the port could not be bound
     */
    @Override
    public CompletableFuture<Void> connect() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("connect() may only be called once");
        }
        CompletableFuture<Void> connected = new CompletableFuture<>();
        Thread reader = new Thread(label.wrap(() -> run(connected)), "pioneer-gpgnet-client");
        reader.setDaemon(true);
        reader.start();
        return connected;
    }

    /**
     * The connection's thread: accept, then read frames until either side closes.
     *
     * @param connected completed once pioneer connected
     */
    private void run(final CompletableFuture<Void> connected) {
        Socket accepted;
        try {
            bind();
            ServerSocket listening = server;
            listening.setSoTimeout((int) Math.max(1, acceptWindow.toMillis()));
            accepted = listening.accept();
        } catch (IOException e) {
            IOException failure =
                    e instanceof SocketTimeoutException
                            ? new IOException(
                                    "faf-pioneer did not connect to the client's GPGNet server on"
                                            + " port "
                                            + port
                                            + " within "
                                            + acceptWindow,
                                    e)
                            : e;
            fireDisconnect(
                    new DisconnectEvent(
                            closeRequested.get()
                                    ? DisconnectReason.LOCAL_CLOSE
                                    : DisconnectReason.CONNECT_FAILED,
                            failure));
            connected.completeExceptionally(failure);
            return;
        }
        try {
            accepted.setTcpNoDelay(true);
            out = accepted.getOutputStream();
        } catch (IOException e) {
            closeQuietly(accepted);
            fireDisconnect(new DisconnectEvent(DisconnectReason.CONNECT_FAILED, e));
            connected.completeExceptionally(e);
            return;
        }
        socket = accepted;
        opened.set(true);
        // The listener has done its job: pioneer connects once and exits when this link closes.
        closeQuietly(server);
        if (closeRequested.get()) {
            closeQuietly(accepted);
        }
        LOG.info("faf-pioneer connected to the client's GPGNet server on port {}", port);
        connected.complete(null);
        readFrames(accepted);
    }

    /**
     * Reads frames until the connection ends, and reports how it ended.
     *
     * @param connection pioneer's connection
     */
    private void readFrames(final Socket connection) {
        Throwable error = null;
        try (InputStream in = new BufferedInputStream(connection.getInputStream())) {
            while (true) {
                handleFrame(GpgNetWire.read(in));
            }
        } catch (EOFException e) {
            LOG.debug("faf-pioneer closed its GPGNet connection");
        } catch (IOException e) {
            error = e;
            if (!closeRequested.get()) {
                LOG.warn("faf-pioneer's GPGNet connection failed: {}", e.getMessage());
            }
        }
        fireDisconnect(
                new DisconnectEvent(
                        closeRequested.get()
                                ? DisconnectReason.LOCAL_CLOSE
                                : DisconnectReason.REMOTE_CLOSE,
                        closeRequested.get() ? null : error));
    }

    /**
     * Handles one frame the game sent through pioneer.
     *
     * @param frame the frame
     */
    private void handleFrame(final GpgNetWire.Frame frame) {
        LOG.debug("game -> client via faf-pioneer: {} {}", frame.command(), frame.args());
        if ("GameState".equals(frame.command())
                && !frame.args().isEmpty()
                && "Idle".equals(frame.args().get(0))) {
            // The lobby server's answer, given by the client as downlords-faf-client does. Port 0:
            // pioneer replaces it with the local port it proxies game traffic on.
            try {
                send(GpgNetWire.Frame.of("CreateLobby", lobbyInitMode, 0, login, playerId, 1));
            } catch (IOException e) {
                LOG.warn("could not answer GameState Idle with CreateLobby: {}", e.getMessage());
            }
        }
        ObjectNode notification = notification("onGpgNetMessageReceived");
        ArrayNode params = notification.putArray("params");
        params.add(frame.command());
        ArrayNode args = params.addArray();
        for (Object arg : frame.args()) {
            args.add(mapper.valueToTree(arg));
        }
        deliver("onGpgNetMessageReceived", notification);
    }

    /**
     * Reads one line of pioneer's output and turns a lifecycle event in it into the notification
     * the Java adapter would have sent. Anything else is ignored. Called from the adapter process's
     * output reader threads.
     *
     * @param line one raw line of pioneer's stdout or stderr
     */
    @Override
    public void acceptAdapterOutput(final String line) {
        if (line == null || line.isEmpty() || line.charAt(0) != '{') {
            return;
        }
        JsonNode event;
        try {
            event = mapper.readTree(line);
        } catch (IOException e) {
            return;
        }
        String lifecycle = event.path("lifecycle").asText("");
        long remote = event.path("remotePlayerId").asLong(-1);
        switch (lifecycle) {
            case "game.connected" -> notifyGameLink("Connected");
            case "game.disconnected" -> notifyGameLink("Disconnected");
            case "peer.state" -> onPeerState(remote, event.path("state").asText(""));
            case "peer.selected_pair" ->
                    LOG.info(
                            "faf-pioneer link to player {} runs over local {} / remote {}",
                            remote,
                            event.path("localType").asText("?"),
                            event.path("remoteType").asText("?"));
            case "" -> {
                // Releases before the lifecycle contract log only this line when a link is up.
                if (remote >= 0
                        && event.path("msg").asText("").startsWith("ICE connection established")) {
                    reportLink(remote, true);
                }
            }
            default -> {
                // Other lifecycle events are evidence in the log, not notifications.
            }
        }
    }

    /**
     * Turns a {@code peer.state} event into the Java adapter's two peer notifications.
     *
     * @param remote the remote player's id
     * @param state pioneer's ICE connection state, e.g. {@code Connected}
     */
    private void onPeerState(final long remote, final String state) {
        if (remote < 0 || state.isEmpty()) {
            return;
        }
        ObjectNode notification = notification("onIceConnectionStateChanged");
        notification
                .putArray("params")
                .add(playerId)
                .add(remote)
                .add(state.toLowerCase(Locale.ROOT));
        deliver("onIceConnectionStateChanged", notification);
        switch (state) {
            case "Connected", "Completed" -> reportLink(remote, true);
            case "Disconnected", "Failed", "Closed" -> reportLink(remote, false);
            default -> {
                // New and Checking change nothing about whether the link is up.
            }
        }
    }

    /**
     * Sends {@code onConnected} when a link's state changes, and only then: pioneer may report the
     * same state twice, and the legacy line can follow the lifecycle one.
     *
     * @param remote the remote player's id
     * @param up whether the link is up
     */
    private void reportLink(final long remote, final boolean up) {
        Boolean previous = linkUp.put(remote, up);
        if (previous != null && previous == up) {
            return;
        }
        if (previous == null && !up) {
            // A link that never came up has nothing to report going down.
            return;
        }
        ObjectNode notification = notification("onConnected");
        notification.putArray("params").add(playerId).add(remote).add(up);
        deliver("onConnected", notification);
    }

    /**
     * Sends {@code onConnectionStateChanged}, the game's GPGNet link to the adapter.
     *
     * @param state {@code Connected} or {@code Disconnected}
     */
    private void notifyGameLink(final String state) {
        ObjectNode notification = notification("onConnectionStateChanged");
        notification.putArray("params").add(state);
        deliver("onConnectionStateChanged", notification);
    }

    private ObjectNode notification(final String method) {
        ObjectNode node = mapper.createObjectNode();
        node.put("jsonrpc", "2.0");
        node.put("method", method);
        return node;
    }

    /**
     * Hands a notification to its handlers on the delivery thread.
     *
     * @param method the notification name
     * @param notification the notification
     */
    private void deliver(final String method, final JsonNode notification) {
        List<Consumer<JsonNode>> registered = handlers.get(method);
        if (registered == null || registered.isEmpty()) {
            LOG.debug("no handler for {}: {}", method, notification);
            return;
        }
        try {
            delivery.execute(
                    () -> {
                        for (Consumer<JsonNode> handler : registered) {
                            try {
                                handler.accept(notification);
                            } catch (RuntimeException e) {
                                LOG.warn(
                                        "{} handler threw {}: {}",
                                        method,
                                        e.getClass().getSimpleName(),
                                        e.getMessage());
                            }
                        }
                    });
        } catch (RejectedExecutionException e) {
            LOG.debug("dropping {} after close", method);
        }
    }

    /**
     * Carries out one of the Java adapter's calls; see the class description for the mapping.
     *
     * @param method the Java adapter's RPC method
     * @param params its parameters
     * @return a future completing once the frame was written, exceptionally with an {@link
     *     IOException} if pioneer is not connected, or with an {@link IceRpcException} for a method
     *     pioneer has no equivalent for
     */
    @Override
    public CompletableFuture<JsonNode> call(final String method, final Object... params) {
        CompletableFuture<JsonNode> result = new CompletableFuture<>();
        try {
            switch (method) {
                case "setLobbyInitMode" ->
                        lobbyInitMode =
                                "auto".equals(String.valueOf(param(params, 0)))
                                        ? INIT_MODE_AUTO
                                        : INIT_MODE_NORMAL;
                case "setIceServers", "iceMsg" ->
                        LOG.debug("{} has no faf-pioneer equivalent; ignored", method);
                case "hostGame" -> send(GpgNetWire.Frame.of("HostGame", text(params, 0)));
                case "joinGame" ->
                        send(
                                GpgNetWire.Frame.of(
                                        "JoinGame",
                                        PLACEHOLDER_ADDRESS,
                                        text(params, 0),
                                        number(params, 1)));
                case "connectToPeer" ->
                        send(
                                GpgNetWire.Frame.of(
                                        "ConnectToPeer",
                                        PLACEHOLDER_ADDRESS,
                                        text(params, 0),
                                        number(params, 1)));
                case "disconnectFromPeer" ->
                        send(GpgNetWire.Frame.of("DisconnectFromPeer", number(params, 0)));
                case "quit" -> close();
                default ->
                        throw new IceRpcException(METHOD_NOT_FOUND, "faf-pioneer has no " + method);
            }
            result.complete(mapper.nullNode());
        } catch (IOException | RuntimeException e) {
            result.completeExceptionally(e);
        }
        return result;
    }

    private static Object param(final Object[] params, final int index) {
        if (index >= params.length) {
            throw new IllegalArgumentException("missing parameter " + index);
        }
        return params[index];
    }

    private static String text(final Object[] params, final int index) {
        return String.valueOf(param(params, index));
    }

    private static int number(final Object[] params, final int index) {
        Object value = param(params, index);
        if (value instanceof Number number) {
            return number.intValue();
        }
        return Integer.parseInt(String.valueOf(value));
    }

    /**
     * Writes one frame to pioneer, which forwards it to the game.
     *
     * @param frame the frame
     * @throws IOException if pioneer is not connected or the write fails
     */
    void send(final GpgNetWire.Frame frame) throws IOException {
        DisconnectEvent ended = disconnectEvent;
        OutputStream stream = out;
        if (ended != null || stream == null) {
            throw new IOException(
                    "faf-pioneer GPGNet connection "
                            + (ended == null ? "not open" : "closed (" + ended.reason() + ")"));
        }
        byte[] bytes = GpgNetWire.encode(frame);
        synchronized (writeLock) {
            stream.write(bytes);
            stream.flush();
        }
        LOG.info("client -> game via faf-pioneer: {} {}", frame.command(), frame.args());
    }

    @Override
    public void registerNotification(final String name, final Consumer<JsonNode> handler) {
        handlers.computeIfAbsent(name, ignored -> new CopyOnWriteArrayList<>()).add(handler);
    }

    @Override
    public void onDisconnect(final Consumer<DisconnectEvent> listener) {
        this.disconnectListener = listener == null ? ignored -> {} : listener;
    }

    @Override
    public Optional<DisconnectEvent> disconnectEvent() {
        return Optional.ofNullable(disconnectEvent);
    }

    @Override
    public boolean isOpen() {
        // A close this side asked for ends the link at once, before the reader reports it.
        return opened.get() && !disconnectFired.get() && !closeRequested.get();
    }

    /**
     * Closes the connection, which makes pioneer exit, and stops listening. Notifications produced
     * before the close are still delivered: this waits up to a second for them, so a caller that
     * reads what a handler recorded after this returns sees the last of them, such as the {@code
     * game.disconnected} pioneer logged just before it exited. Later ones are dropped.
     */
    @Override
    public void close() {
        closeRequested.set(true);
        // Under bind()'s monitor: a bind that passed its close check before the flag was set has
        // published its listener by the time this reads it, and a later one sees the flag.
        synchronized (this) {
            closeQuietly(server);
        }
        Socket current = socket;
        if (current == null) {
            if (!started.get()) {
                fireDisconnect(new DisconnectEvent(DisconnectReason.LOCAL_CLOSE, null));
            }
        } else {
            closeQuietly(current);
        }
        delivery.shutdown();
        if (Thread.currentThread() == deliveryThread) {
            // A handler closing the connection: the rest of the queue runs after it returns.
            return;
        }
        try {
            if (!delivery.awaitTermination(
                    DELIVERY_DRAIN_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                LOG.debug(
                        "notifications still being delivered {}ms after close",
                        DELIVERY_DRAIN_TIMEOUT.toMillis());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void fireDisconnect(final DisconnectEvent event) {
        if (disconnectFired.compareAndSet(false, true)) {
            disconnectEvent = event;
            try {
                disconnectListener.accept(event);
            } catch (RuntimeException e) {
                LOG.warn("disconnect listener threw {}", e.toString());
            }
        }
    }

    private static void closeQuietly(final AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            LOG.debug("error closing {}: {}", closeable, e.getMessage());
        }
    }

    /**
     * Whether the GPGNet server's listener is bound and open.
     *
     * @return {@code true} while it listens
     */
    boolean listening() {
        ServerSocket current = server;
        return current != null && !current.isClosed();
    }

    /**
     * The port the GPGNet server listens on.
     *
     * @return pioneer's {@code --gpgnet-client-port}
     */
    public int port() {
        return port;
    }
}
