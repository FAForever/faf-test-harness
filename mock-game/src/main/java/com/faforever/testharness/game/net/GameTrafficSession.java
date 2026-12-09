package com.faforever.testharness.game.net;

import com.faforever.testharness.game.activity.GameTicker;
import java.net.DatagramSocket;
import java.net.SocketException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The mock game's peer traffic, wired to its lifecycle (WBS-4.3.2). Owns the one lobby socket, the
 * sender (WBS-3.2.2.5) and the receiver (WBS-3.2.2.6) that share it, and the progress line the
 * two-peer exchange test asserts on.
 *
 * <p>Four calls, made by {@code MockGameLifecycle} from the frames it already parses:
 *
 * <ul>
 *   <li>{@link #bind(int)} on {@code CreateLobby}, before the game answers {@code GameState Lobby}
 *       — the lobby server marks the game hosted on that frame, after which a peer's datagrams can
 *       arrive and would otherwise hit a closed port.
 *   <li>{@link #registerPeer(String, int)} on {@code JoinGame} and {@code ConnectToPeer}, with the
 *       {@code net_address} and {@code remote_player_id} from the frame. The first one starts the
 *       cadence.
 *   <li>{@link #unregisterPeer(int)} on a {@code DisconnectFromPeer} that names a peer the game had
 *       (WBS-4.3.6), which stops the traffic to that peer and leaves the rest running.
 *   <li>{@link #close()} from the shutdown sequence (WBS-3.2.5.2), which stops the cadence and
 *       closes the socket, ending the receive loop per 3.2.2.6's contract.
 * </ul>
 *
 * <p><b>Why the cadence starts on the first peer rather than on LIVE.</b> mock-game has no external
 * launch trigger — {@code LaunchMatch} is posted only in-process or by the launch-delay timer — and
 * the two-peer live session (WBS-4.3.1) disables auto-launch so the host stays joinable, so traffic
 * gated on LIVE would never flow there. It is also the faithful choice, source-verified in FA:
 * {@code CreateLobby(protocol, localPort, …)} builds the one autolobby communications object on
 * that port, and {@code ConnectToPeer}, {@code SendData} and the pre-launch {@code
 * ShareLaunchStatusThread} all run on that same object — so the real game is already exchanging
 * peer datagrams over its lobby socket before it launches. There is deliberately no {@code
 * stateReached(ENDED)} subscription either — that state's entry hook <em>is</em> the shutdown
 * sequence, and a transition runs the entry hook before the awaited future completes, so such a
 * subscription could never be the thing that stops the cadence.
 *
 * <p><b>Nothing here can kill the game.</b> A lobby port that will not bind, a peer address that
 * will not parse, and a send that fails are all logged and dropped: the game's GPGNet duties are
 * unaffected by having no peer traffic, and a mock that exits over a busy UDP port would take
 * unrelated tests with it. A run that exchanged nothing says so in the log rather than in an exit
 * code. The one throw is the constructor's, which rejects a drop percentage outside 0 to 100 before
 * anything is bound; the CLI rejects the same value first, so a real run never reaches it.
 *
 * <p>Threading: {@link #registerPeer} and {@link #unregisterPeer} arrive on the GPGNet reader
 * thread, {@link #close()} on the FSM thread, that same reader thread (a remote close drives the
 * FSM to ENDED) or the JVM shutdown hook, and the progress tick on its own timer thread. Every
 * method is synchronized on this session; nothing here calls back into the state machine, so no
 * lock order is introduced.
 *
 * <p>One edge is load-bearing rather than incidental: {@link #close()} holds this monitor while it
 * stops the tickers, taking each ticker's monitor, and a ticker thread delivering a progress tick
 * wants this monitor. That is not an inversion only because {@code GameTicker.deliver} is
 * deliberately unsynchronized — synchronizing it would deadlock teardown.
 */
public final class GameTrafficSession implements AutoCloseable {

    /** SLF4J logger — see logback.xml for the {@code component=MockGame} MDC. */
    private static final Logger LOG = LoggerFactory.getLogger(GameTrafficSession.class);

    /** How often {@link #logProgress(boolean)} samples the receiver's counters. */
    private static final Duration PROGRESS_INTERVAL = Duration.ofSeconds(1);

    /**
     * How long {@link #close()} waits for the receive loop to unwind. Long enough for a thread
     * already blocked on a closed socket to wake and log, short enough to be invisible against the
     * client's five-second SIGTERM grace.
     */
    private static final Duration RECEIVER_STOP_TIMEOUT = Duration.ofMillis(500);

    /** Upper bound of {@link #dropPercent}; a percentage cannot exceed this. */
    private static final int MAX_DROP_PERCENT = 100;

    /** This game's FAF player id: stamped into every datagram, and named in the progress line. */
    private final int playerId;

    /**
     * Percentage of outbound datagrams the sender suppresses (WBS-5.1), handed to the sender when
     * {@link #bind(int)} builds it. {@code 0} sends everything.
     */
    private final int dropPercent;

    /** Interval, datagram size and bursts of the outbound traffic. */
    private final TrafficProfile profile;

    /** Progress sampling interval; {@link #PROGRESS_INTERVAL} outside tests. */
    private final Duration progressInterval;

    /** Endpoint each peer id is registered at, so an unchanged re-registration can be skipped. */
    private final Map<Integer, String> registered = new HashMap<>();

    /** Datagram count last reported per sender, so an idle sender logs nothing. */
    private final Map<Integer, Long> lastReported = new HashMap<>();

    /** The shared lobby socket; {@code null} until {@link #bind(int)} succeeds. */
    private DatagramSocket socket;

    /** Emits one datagram per registered peer per tick; {@code null} until bound. */
    private GameUdpSender sender;

    /** Reads peer datagrams off the same socket; {@code null} until bound. */
    private GameUdpReceiver receiver;

    /** Drives {@link #logProgress(boolean)}; {@code null} until bound. */
    private GameTicker progress;

    /** True once the cadence has been started by the first registered peer. */
    private boolean sending;

    /**
     * True once a bind was attempted and failed, so a later peer names the fault it actually hit.
     */
    private boolean bindFailed;

    /** True once {@link #close()} has run; every call afterwards is a no-op. */
    private boolean closed;

    /**
     * Creates a session for the game's own player id, with the production cadence.
     *
     * <p>There is deliberately no overload without {@code dropPercent}. One that defaulted it to
     * zero is how the WBS-5.1 flag was once parsed, validated and then silently discarded (#353).
     *
     * @param playerId this game's FAF player id, as the lobby assigned it
     * @param dropPercent percentage of outbound datagrams to suppress, {@code 0} to {@code 100}
     * @throws IllegalArgumentException if {@code dropPercent} is outside {@code 0} to {@code 100}
     */
    public GameTrafficSession(final int playerId, final int dropPercent) {
        this(playerId, dropPercent, TrafficProfile.DEFAULT);
    }

    /**
     * Creates a session that sends the traffic {@code profile} describes.
     *
     * @param playerId this game's FAF player id, as the lobby assigned it
     * @param dropPercent percentage of outbound datagrams to suppress, {@code 0} to {@code 100}
     * @param profile interval, datagram size and bursts of the outbound traffic
     * @throws IllegalArgumentException if {@code dropPercent} is outside {@code 0} to {@code 100}
     */
    public GameTrafficSession(
            final int playerId, final int dropPercent, final TrafficProfile profile) {
        this(playerId, dropPercent, profile, PROGRESS_INTERVAL);
    }

    /**
     * Creates a session with explicit timings, so a test does not wait on the production ones.
     *
     * <p>{@code dropPercent} is checked here rather than left to the sender. The sender is only
     * built in {@link #bind(int)}, on {@code CreateLobby}, and an invalid value failing there would
     * escape into the state machine's transition after the socket had already bound.
     *
     * @param playerId this game's FAF player id
     * @param dropPercent percentage of outbound datagrams to suppress, {@code 0} to {@code 100}
     * @param cadence delay between send rounds; must be positive
     * @param progressInterval how often the receiver's counters are sampled; must be positive
     * @throws IllegalArgumentException if {@code dropPercent} is outside {@code 0} to {@code 100}
     */
    GameTrafficSession(
            final int playerId,
            final int dropPercent,
            final Duration cadence,
            final Duration progressInterval) {
        this(playerId, dropPercent, TrafficProfile.steady(cadence), progressInterval);
    }

    /**
     * Creates a session with an explicit profile and sampling interval, for tests.
     *
     * @param playerId this game's FAF player id
     * @param dropPercent percentage of outbound datagrams to suppress, {@code 0} to {@code 100}
     * @param profile interval, datagram size and bursts of the outbound traffic
     * @param progressInterval how often the receiver's counters are sampled; must be positive
     * @throws IllegalArgumentException if {@code dropPercent} is outside {@code 0} to {@code 100}
     */
    GameTrafficSession(
            final int playerId,
            final int dropPercent,
            final TrafficProfile profile,
            final Duration progressInterval) {
        if (dropPercent < 0 || dropPercent > MAX_DROP_PERCENT) {
            throw new IllegalArgumentException(
                    "dropPercent must be between 0 and 100: " + dropPercent);
        }
        this.playerId = playerId;
        this.dropPercent = dropPercent;
        this.profile = Objects.requireNonNull(profile, "profile");
        this.progressInterval = progressInterval;
    }

    /**
     * Binds the lobby socket and builds the sender and receiver over it.
     *
     * <p>Called on {@code CreateLobby} with the port that frame named — where the adapter
     * physically sends peer traffic — falling back to the game's {@code --lobby-port} only when the
     * frame carries no usable one; the lifecycle warns when the two disagree. A failure to bind is
     * logged and leaves this session inert rather than failing the transition.
     *
     * @param lobbyPort the UDP port the adapter forwards peer datagrams to
     */
    public synchronized void bind(final int lobbyPort) {
        if (closed || socket != null) {
            LOG.warn("ignoring bind on port {}: lobby socket already bound or closed", lobbyPort);
            return;
        }
        try {
            socket = new DatagramSocket(lobbyPort);
        } catch (SocketException e) {
            bindFailed = true;
            LOG.error(
                    "failed to bind lobby port {} ({}); this game will exchange no peer traffic",
                    lobbyPort,
                    e.getMessage());
            return;
        }
        bindFailed = false;
        sender = new GameUdpSender(playerId, socket, profile, dropPercent);
        receiver = new GameUdpReceiver(socket);
        progress = GameTicker.realTime(progressInterval, () -> logProgress(false));
        receiver.start();
        // Started with the receiver, not with the cadence: it reports what arrives, which does not
        // depend on this game having a destination of its own yet. An idle sampling tick logs
        // nothing, so this costs one timer thread and no noise.
        progress.start();
        LOG.info("lobby socket bound on port {} for player {}", lobbyPort, playerId);
    }

    /**
     * Registers a peer as a traffic destination, starting the cadence on the first one.
     *
     * <p>Called with the {@code net_address} and {@code remote_player_id} of a {@code JoinGame} or
     * {@code ConnectToPeer} frame — the address of that peer's local relay socket inside the ICE
     * adapter. A repeat registration of an unchanged endpoint is skipped, because 3.2.2.5 resets
     * that peer's sequence on every registration and a reset stalls the receiving side's evidence
     * that the stream is advancing.
     *
     * @param netAddress the {@code host:port} the adapter supplied
     * @param peerId the remote player's id
     */
    public synchronized void registerPeer(final String netAddress, final int peerId) {
        if (closed) {
            return;
        }
        if (sender == null) {
            // Two different faults, and confusing them sends triage to the wrong place: a failed
            // bind is a port problem here, an unbound socket is a frame-ordering problem upstream.
            if (bindFailed) {
                LOG.warn(
                        "peer {} at {} announced but the lobby socket failed to bind; no traffic "
                                + "will reach it",
                        peerId,
                        netAddress);
            } else {
                LOG.warn(
                        "peer {} at {} announced before the lobby socket was bound; no traffic "
                                + "will reach it",
                        peerId,
                        netAddress);
            }
            return;
        }
        if (netAddress.equals(registered.get(peerId))) {
            LOG.debug(
                    "peer {} is already registered at {}; keeping its sequence",
                    peerId,
                    netAddress);
            return;
        }
        try {
            sender.registerPeer(netAddress, peerId);
        } catch (IllegalArgumentException e) {
            LOG.warn("ignoring peer {} with an unusable address {}", peerId, netAddress);
            return;
        }
        registered.put(peerId, netAddress);
        if (!sending) {
            sending = true;
            sender.start();
            // The drop percentage is stated at INFO so a run at the default level shows whether the
            // fault is on; its per-datagram evidence is DEBUG only (#353).
            LOG.info("peer traffic started: {}, dropping {}%", profile.describe(), dropPercent);
        }
        LOG.info("sending peer traffic to player {} at {}", peerId, netAddress);
    }

    /**
     * Stops the traffic to a peer that left the game (WBS-4.3.6); the other peers' traffic runs on.
     * What the receiver already counted from that peer is kept, so the final progress line still
     * reports it.
     *
     * <p>The peer is forgotten, not only silenced: a later {@link #registerPeer} for it registers
     * afresh even at the same address, where an unchanged endpoint would otherwise be skipped.
     *
     * @param peerId the id of the player who left; one never registered here is ignored
     */
    public synchronized void unregisterPeer(final int peerId) {
        if (closed || registered.remove(peerId) == null) {
            return;
        }
        sender.unregisterPeer(peerId);
        LOG.info("stopped sending peer traffic to player {}", peerId);
    }

    /**
     * Stops the cadence and closes the lobby socket, which ends the receive loop.
     *
     * <p>Run by the game's shutdown sequence, on every exit path. Closes the socket, waits briefly
     * for the receive loop to unwind, then logs one final progress line and one summary per sender,
     * so they read counters that no longer change, and the receiver's own totals line lands before
     * this returns rather than on a daemon thread at some arbitrary point afterwards. That matters
     * beyond tidiness: the bootstrap stops the logging context immediately after teardown, and a
     * Gradle test worker treats output written after its class finished as a fault of its own.
     *
     * <p>The wait is bounded and cannot deadlock: the receive thread touches nothing guarded by
     * this session's monitor, and the socket it is blocked on has already been closed. A receiver
     * that outlives the bound is left to the daemon-thread fate it had before.
     *
     * <p>Idempotent.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (sender != null) {
            sender.stop();
        }
        if (progress != null) {
            progress.stop();
        }
        if (socket != null) {
            // The socket closes first and the receive loop is waited out, so the final lines
            // read counters no datagram can change any more.
            socket.close();
            if (!awaitReceiverStopped()) {
                LOG.warn(
                        "receive loop still running {} ms after its socket closed; the summary"
                                + " below may miss its last datagrams",
                        RECEIVER_STOP_TIMEOUT.toMillis());
            }
            logProgress(true);
            logSummary();
        }
    }

    /**
     * Waits, briefly, for the receive loop to notice the closed socket and log its totals. Returns
     * at once if the receiver never started, and gives up rather than hanging teardown.
     *
     * @return {@code true} if the loop has ended or never started
     */
    private boolean awaitReceiverStopped() {
        Thread thread = receiver == null ? null : receiver.receiveThread();
        if (thread == null) {
            return true;
        }
        try {
            thread.join(RECEIVER_STOP_TIMEOUT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return !thread.isAlive();
    }

    /**
     * Logs one line per sender whose datagram count has moved since the last sample.
     *
     * @param force log every known sender, whether or not its count moved
     */
    private synchronized void logProgress(final boolean force) {
        if (receiver == null) {
            return;
        }
        for (int senderId : receiver.senders()) {
            long received = receiver.received(senderId);
            Long previous = lastReported.get(senderId);
            if (!force && previous != null && previous == received) {
                continue;
            }
            lastReported.put(senderId, received);
            GameUdpReceiver.Stats stats = receiver.stats(senderId);
            LOG.info(
                    "{}",
                    progressLine(
                                    playerId,
                                    senderId,
                                    received,
                                    stats.highestSequence(),
                                    stats.discontinuities())
                            + ", out of order "
                            + stats.outOfOrder()
                            + ", longest arrival gap "
                            + stats.maxArrivalGap().toMillis()
                            + " ms");
        }
    }

    /**
     * Logs one {@link #summaryLine} per sender, as the session ends. Only called with the receiver
     * bound.
     */
    private void logSummary() {
        for (int senderId : receiver.senders()) {
            LOG.info("{}", summaryLine(playerId, senderId, receiver.stats(senderId)));
        }
    }

    /**
     * The line this session logs per sender as it closes: what that sender's stream looked like
     * over the whole run, as {@code key=value} pairs. Public because it is a contract, like {@link
     * #progressLine}: a pipeline reads loss, reordering and stalls from it, and keys are only ever
     * added at the end.
     *
     * <pre>{@code
     * peer traffic summary: player=2 sender=1 received=480 highestSequence=499 lost=20
     * lossPercent=4.0 outOfOrder=0 maxGapMs=612 stalls=1 transitAvgMs=1.3 transitMaxMs=40
     * lastArrivalEpochMs=1765300000000
     * }</pre>
     *
     * <p>{@code maxGapMs} is the longest time between two consecutive arrivals from that sender,
     * and {@code stalls} counts arrival gaps of at least {@link GameUdpReceiver#STALL_THRESHOLD}.
     * Those are what a player feels as a stutter, which a loss percentage hides. The transit
     * figures subtract the sender's wall-clock timestamp from the arrival time, so they are one-way
     * latencies only when both games read the same clock, as every game of a localhost session
     * does; across hosts they include the clock offset. {@code lastArrivalEpochMs} is the
     * wall-clock time of the last arrival: {@code maxGapMs} only measures a gap once the next
     * datagram ends it, so a caller on the same host compares this with its own cutoff to see a
     * stream that stopped and never resumed.
     *
     * @param playerId this game's player id
     * @param senderId the player whose datagrams were counted
     * @param stats what was counted from that player
     * @return the line, without any log prefix
     */
    public static String summaryLine(
            final long playerId, final long senderId, final GameUdpReceiver.Stats stats) {
        return String.format(
                Locale.ROOT,
                "peer traffic summary: player=%d sender=%d received=%d highestSequence=%d lost=%d"
                        + " lossPercent=%.1f outOfOrder=%d maxGapMs=%d stalls=%d transitAvgMs=%.1f"
                        + " transitMaxMs=%d lastArrivalEpochMs=%d",
                playerId,
                senderId,
                stats.received(),
                stats.highestSequence(),
                stats.lost(),
                stats.lossPercent(),
                stats.outOfOrder(),
                stats.maxArrivalGap().toMillis(),
                stats.stalls(),
                stats.transitAvgMillis(),
                stats.transitMaxMillis(),
                stats.lastArrivalEpochMillis());
    }

    /**
     * The progress line this session logs once a second per sender (WBS-4.3.2). Public because it
     * is a contract: mock-client's {@code session} verdict parses it ({@code TrafficEvidence}), and
     * its test formats a line here so a rewording cannot silently break that parser.
     *
     * @param playerId this game's player id
     * @param senderId the player whose datagrams were counted
     * @param datagrams how many have been received from that player
     * @param highestSequence the highest sequence number received from that player
     * @param gaps the sequence discontinuities seen from that player
     * @return the line, without any log prefix
     */
    public static String progressLine(
            final long playerId,
            final long senderId,
            final long datagrams,
            final long highestSequence,
            final long gaps) {
        return "player "
                + playerId
                + " peer traffic from player "
                + senderId
                + ": "
                + datagrams
                + " datagrams, highest sequence "
                + highestSequence
                + ", gaps "
                + gaps;
    }

    /**
     * Whether this session has been torn down.
     *
     * <p>The public half of {@link #close()}: the shutdown sequence's contract is that the cadence
     * has stopped and the lobby socket is closed once this reads {@code true}.
     *
     * @return {@code true} once {@link #close()} has run
     */
    public synchronized boolean isClosed() {
        return closed;
    }

    /**
     * The shared lobby socket, so a test can assert it is bound and later closed.
     *
     * @return the socket, or {@code null} if it was never bound
     */
    synchronized DatagramSocket socket() {
        return socket;
    }

    /**
     * The receiver reading that socket, so a test can reach its counters and its thread.
     *
     * @return the receiver, or {@code null} if the socket was never bound
     */
    synchronized GameUdpReceiver receiver() {
        return receiver;
    }

    /**
     * Whether the cadence has started.
     *
     * @return {@code true} once a peer has been registered and the sender started
     */
    synchronized boolean isSending() {
        return sending;
    }
}
