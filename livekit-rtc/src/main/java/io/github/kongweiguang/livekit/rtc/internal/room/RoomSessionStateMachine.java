/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.ConnectException;
import io.github.kongweiguang.livekit.rtc.ConnectionState;
import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.FfiPanicException;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.RoomOptions;
import io.github.kongweiguang.livekit.rtc.SimulateScenarioKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import io.github.kongweiguang.livekit.rtc.internal.resource.RoomResourceRegistry;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.SerialExecutor;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Room connection lifecycle state machine implementing the Red Line 7
 * contracts frozen for later phases.
 *
 * <p>Concurrency model:
 * <ul>
 *   <li>All state transitions, room events, resource teardown, and user
 *       listener notifications run on one per-room {@link SerialExecutor}
 *       backed by the runtime application pool. The native control dispatcher
 *       thread never runs user code, and per-room callback order is preserved
 *       (in particular {@code onConnected} can never be observed after
 *       {@code onDisconnected}).</li>
 *   <li>The native FFI {@code RoomEvent} stream is strictly FIFO. Events are
 *       fenced by the session generation captured when the room listener was
 *       registered; stale events and stale connect callbacks are ignored and
 *       their owned handles are dropped.</li>
 *   <li>On a successful connect callback the room handle is adopted, initial
 *       room info/SID are installed, the ordered room listener and a runtime
 *       shutdown hook are registered, and the {@code ReadyForRoomEventRequest}
 *       handshake is sent <em>before</em> the caller's connect future is
 *       completed.</li>
 *   <li>If a connect future was cancelled while the native connect was in
 *       flight, the late successful callback still sends the readiness
 *       handshake and a {@code DisconnectRequest} immediately, then drops
 *       every owned handle carried by the callback.</li>
 * </ul>
 */
public final class RoomSessionStateMachine implements RoomStateAccess {

    private static final Logger LOGGER = LoggerFactory.getLogger(RoomSessionStateMachine.class);

    private final FfiRuntime runtime;
    private final RoomEventNotifier notifier;
    private final RoomEventRouter eventRouter = new RoomEventRouter();
    private final SerialExecutor lane;
    private final ThreadLocal<Boolean> inLane = ThreadLocal.withInitial(() -> Boolean.FALSE);
    private final Object stateLock = new Object();

    private volatile long generation;
    private volatile boolean closed;
    private volatile ConnectionState connectionState = ConnectionState.DISCONNECTED;
    private volatile RoomInfoSnapshot roomInfo = RoomInfoSnapshot.empty();
    private volatile String url = "";
    private volatile String token = "";
    private volatile RoomOptions options = RoomOptions.defaults();

    private volatile Session session;
    private volatile RoomDomain domain;
    private ConnectAttempt pendingConnect;
    private CompletableFuture<String> firstSidFuture = new CompletableFuture<>();

    /** Guarded by the room serial lane (never accessed concurrently). */
    private CompletableFuture<Void> activeDisconnect;

    public RoomSessionStateMachine(FfiRuntime runtime, RoomEventNotifier notifier) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.notifier = Objects.requireNonNull(notifier, "notifier");
        this.lane = runtime.newSerialExecutor();
    }

    // ------------------------------------------------------------------
    // Public lifecycle API
    // ------------------------------------------------------------------

    public CompletableFuture<Void> connect(String url, String token, RoomOptions options) {
        Objects.requireNonNull(url, "url");
        Objects.requireNonNull(token, "token");
        RoomOptions effective = options != null ? options : RoomOptions.defaults();
        CompletableFuture<Void> callerFuture = new CompletableFuture<>();

        long attemptGeneration;
        ConnectAttempt attempt;
        synchronized (stateLock) {
            if (closed) {
                return CompletableFuture.failedFuture(new LiveKitException("Room is closed"));
            }
            if (session != null || pendingConnect != null) {
                return CompletableFuture.failedFuture(
                        new LiveKitException("Room is already connected or connecting"));
            }
            attemptGeneration = ++generation;
            this.url = url;
            this.token = token;
            this.options = effective;
            if (firstSidFuture.isDone() && !roomInfo.hasSid()) {
                firstSidFuture = new CompletableFuture<>();
            }
            attempt = new ConnectAttempt(attemptGeneration, callerFuture);
            pendingConnect = attempt;
        }

        attempt.callerFuture.whenComplete((ignored, error) -> {
            if (attempt.callerFuture.isCancelled()) {
                attempt.cancelNative();
            }
        });

        CompletableFuture<FfiEvent> nativeFuture;
        try {
            nativeFuture = runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setConnect(ConnectRequest.newBuilder()
                                    .setUrl(url)
                                    .setToken(token)
                                    .setOptions(RoomProtoMapping.toProto(effective))
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.CONNECT,
                    response -> response.getConnect().getAsyncId(),
                    event -> event,
                    event -> handleLateCancelledConnect(attemptGeneration, event));
        } catch (Throwable t) {
            ConnectException failure = t instanceof ConnectException ce
                    ? ce
                    : new ConnectException("Failed to submit connect request", t);
            nativeFuture = CompletableFuture.failedFuture(failure);
        }
        attempt.nativeFuture = nativeFuture;
        if (attempt.callerFuture.isCancelled()) {
            nativeFuture.cancel(false);
        }
        nativeFuture.whenComplete((event, error) -> {
            if (error != null) {
                executeOnLane(() -> handleConnectError(attemptGeneration, attempt, error, callerFuture));
            } else {
                executeOnLane(() -> handleConnectSuccess(attemptGeneration, attempt, event, callerFuture));
            }
        });
        return callerFuture;
    }

    public CompletableFuture<Void> disconnect() {
        CompletableFuture<Void> caller = new CompletableFuture<>();
        if (Boolean.TRUE.equals(inLane.get())) {
            disconnectOnLane(caller);
            return caller;
        }
        // Wait only until the disconnect request has been submitted on the
        // serial lane (not until the native callback arrives), so the method
        // has deterministic request-submission semantics for callers/tests.
        CompletableFuture<Void> submitted = new CompletableFuture<>();
        executeOnLane(() -> {
            try {
                disconnectOnLane(caller);
            } finally {
                submitted.complete(null);
            }
        });
        try {
            submitted.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            LOGGER.warn("Room disconnect task failed", e.getCause());
        }
        return caller;
    }

    /** Idempotent synchronous close; never disposes the process-wide runtime. */
    public void close() {
        if (Boolean.TRUE.equals(inLane.get())) {
            closeOnLane();
            return;
        }
        CompletableFuture<Void> done = new CompletableFuture<>();
        executeOnLane(() -> {
            try {
                closeOnLane();
            } finally {
                done.complete(null);
            }
        });
        try {
            done.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            LOGGER.warn("Room close task failed", e.getCause());
        }
    }

    public CompletableFuture<String> sid() {
        RoomInfoSnapshot info = this.roomInfo;
        if (info.hasSid()) {
            return CompletableFuture.completedFuture(info.sid());
        }
        CompletableFuture<String> shared;
        boolean waiting;
        synchronized (stateLock) {
            shared = firstSidFuture;
            Session current = this.session;
            waiting = pendingConnect != null
                    || (current != null && connectionState != ConnectionState.DISCONNECTED);
        }
        if (waiting || shared.isDone()) {
            // Shield the room-owned future: cancelling the returned copy must
            // never cancel the shared first-SID wait for other callers.
            return shield(shared);
        }
        return CompletableFuture.failedFuture(
                new LiveKitException("Room is disconnected and has no SID"));
    }

    /** Fetches session-wide publisher/subscriber RTC statistics from the active room. */
    public CompletableFuture<io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport> getRtcStats() {
        Session current;
        long gen = generation;
        synchronized (stateLock) {
            current = session;
        }
        if (current == null || current.cleanedUp || current.generation != gen || !isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long roomHandle = current.roomHandleId;
        CompletableFuture<io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport> pending;
        try {
            pending = runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setGetSessionStats(
                                    io.github.kongweiguang.livekit.rtc.internal.proto
                                            .GetSessionStatsRequest.newBuilder()
                                            .setRoomHandle(roomHandle)
                                            .setRequestAsyncId(asyncId)
                                            .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.GET_SESSION_STATS,
                    response -> response.getGetSessionStats().getAsyncId(),
                    event -> {
                        io.github.kongweiguang.livekit.rtc.internal.proto
                                .GetSessionStatsCallback callback = event.getGetSessionStats();
                        if (callback.hasError() && !callback.getError().isEmpty()) {
                            throw new LiveKitException(
                                    "Failed to get session stats: " + callback.getError());
                        }
                        if (!callback.hasResult()) {
                            return new io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport(
                                    java.util.List.of(), java.util.List.of());
                        }
                        return StatsProtoMapping.toReport(callback.getResult());
                    },
                    event -> runtime.dropOwnedHandles(event));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t instanceof LiveKitException
                    ? t
                    : new LiveKitException(
                            "Failed to get session stats: " + messageOf(t), t));
        }
        CompletableFuture<io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport> result =
                new CompletableFuture<>();
        pending.whenComplete((report, error) -> {
            if (error != null) {
                Throwable cause = unwrapCompletion(error);
                result.completeExceptionally(cause instanceof LiveKitException ? cause
                        : new LiveKitException(
                                "Failed to get session stats: " + messageOf(cause), cause));
                return;
            }
            Session active;
            synchronized (stateLock) {
                active = session;
            }
            if (active != current || active.cleanedUp || generation != gen || !isConnected()) {
                result.completeExceptionally(
                        new LiveKitException("Room session closed while fetching rtc stats"));
                return;
            }
            result.complete(report);
        });
        return result;
    }

    /**
     * Preconnects to the best region for the given URL/token without joining
     * a room. Completes when the native prepare callback arrives.
     */
    public CompletableFuture<Void> prepareConnection(String url, String token) {
        Objects.requireNonNull(url, "url");
        Objects.requireNonNull(token, "token");
        try {
            return runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setPrepareConnection(
                                    io.github.kongweiguang.livekit.rtc.internal.proto
                                            .PrepareConnectionRequest.newBuilder()
                                            .setUrl(url)
                                            .setToken(token)
                                            .setRequestAsyncId(asyncId)
                                            .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.PREPARE_CONNECTION,
                    response -> response.getPrepareConnection().getAsyncId(),
                    event -> null,
                    event -> runtime.dropOwnedHandles(event));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t instanceof LiveKitException
                    ? t
                    : new LiveKitException(
                            "Failed to prepare connection: " + messageOf(t), t));
        }
    }

    public void simulateScenario(SimulateScenarioKind scenario) {
        Objects.requireNonNull(scenario, "scenario");
        Session current = this.session;
        if (current == null || current.cleanedUp || !isConnected()) {
            throw new LiveKitException("simulateScenario requires a connected room");
        }
        long roomHandleId = current.roomHandleId;
        CompletableFuture<Void> future;
        try {
            future = runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setSimulateScenario(SimulateScenarioRequest.newBuilder()
                                    .setRoomHandle(roomHandleId)
                                    .setScenario(RoomProtoMapping.toProto(scenario))
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.SIMULATE_SCENARIO,
                    response -> response.getSimulateScenario().getAsyncId(),
                    event -> {
                        SimulateScenarioCallback callback = event.getSimulateScenario();
                        if (callback.hasError() && !callback.getError().isEmpty()) {
                            throw new LiveKitException(
                                    "simulateScenario failed: " + callback.getError());
                        }
                        return null;
                    },
                    event -> { });
        } catch (Throwable t) {
            throw new LiveKitException("Failed to send simulateScenario request", t);
        }
        future.whenComplete((ignored, error) -> {
            if (error != null) {
                LOGGER.warn("simulateScenario({}) failed", scenario, unwrapCompletion(error));
            }
        });
    }

    public RoomEventRouter eventRouter() {
        return eventRouter;
    }

    /** Binds the domain coordinator created alongside the public Room. */
    public void bindDomain(RoomDomain domain) {
        this.domain = Objects.requireNonNull(domain, "domain");
    }

    /** Domain coordinator bound by {@code Room}. */
    public RoomDomain domain() {
        RoomDomain current = this.domain;
        if (current == null) {
            throw new IllegalStateException("Room domain is not attached");
        }
        return current;
    }

    // ------------------------------------------------------------------
    // RoomStateAccess
    // ------------------------------------------------------------------

    @Override
    public FfiRuntime runtime() {
        return runtime;
    }

    @Override
    public long generation() {
        return generation;
    }

    @Override
    public long roomHandleId() {
        Session current = this.session;
        return current != null ? current.roomHandleId : 0L;
    }

    @Override
    public ConnectionState connectionState() {
        return connectionState;
    }

    @Override
    public boolean isConnected() {
        ConnectionState state = this.connectionState;
        return session != null
                && (state == ConnectionState.CONNECTED || state == ConnectionState.RECONNECTING);
    }

    @Override
    public RoomResourceRegistry resources() {
        Session current = this.session;
        if (current == null) {
            throw new IllegalStateException("Room session is not active");
        }
        return current.resources;
    }

    @Override
    public RoomInfoSnapshot roomInfo() {
        return roomInfo;
    }

    @Override
    public String url() {
        return url;
    }

    @Override
    public String token() {
        return token;
    }

    @Override
    public RoomOptions options() {
        return options;
    }

    // ------------------------------------------------------------------
    // Connect callback handling
    // ------------------------------------------------------------------

    private void handleConnectError(
            long gen,
            ConnectAttempt attempt,
            Throwable error,
            CompletableFuture<Void> callerFuture) {
        clearPendingAttempt(attempt);
        boolean cancelled = callerFuture.isCancelled() || error instanceof CancellationException;
        if (cancelled) {
            failFirstSidIfUnresolved(gen, new ConnectException("Room connection was cancelled"));
            return;
        }
        Throwable cause = unwrapCompletion(error);
        Throwable failure;
        if (cause instanceof FfiPanicException panic) {
            failure = panic;
        } else if (cause instanceof ConnectException connectException) {
            failure = connectException;
        } else {
            failure = new ConnectException(
                    "Failed to connect to room: " + messageOf(cause), cause);
        }
        failFirstSidIfUnresolved(gen, failure);
        callerFuture.completeExceptionally(failure);
    }

    private void handleConnectSuccess(
            long gen,
            ConnectAttempt attempt,
            FfiEvent event,
            CompletableFuture<Void> callerFuture) {
        if (event == null || event.getMessageCase() != FfiEvent.MessageCase.CONNECT) {
            clearPendingAttempt(attempt);
            ConnectException failure =
                    new ConnectException("Room connection failed: unexpected callback");
            failFirstSidIfUnresolved(gen, failure);
            runtime.dropOwnedHandles(event);
            callerFuture.completeExceptionally(failure);
            return;
        }
        ConnectCallback callback = event.getConnect();
        boolean stale;
        synchronized (stateLock) {
            stale = closed || generation != gen || pendingConnect != attempt;
        }
        if (stale) {
            clearPendingAttempt(attempt);
            abortRawConnectEvent(event);
            failFirstSidIfUnresolved(gen, new ConnectException("Room connection attempt was superseded"));
            return;
        }
        if (callerFuture.isCancelled()) {
            clearPendingAttempt(attempt);
            failFirstSidIfUnresolved(gen, new ConnectException("Room connection was cancelled"));
            abortRawConnectEvent(event);
            return;
        }
        if (!callback.hasResult()) {
            String message = callback.hasError() ? callback.getError() : "";
            if (message == null || message.isEmpty()) {
                message = "Room connection failed";
            }
            ConnectException failure = new ConnectException(message);
            clearPendingAttempt(attempt);
            failFirstSidIfUnresolved(gen, failure);
            runtime.dropOwnedHandles(event);
            callerFuture.completeExceptionally(failure);
            return;
        }

        ConnectCallback.Result result = callback.getResult();
        long roomHandleId = result.getRoom().getHandle().getId();
        if (roomHandleId == 0L) {
            ConnectException failure =
                    new ConnectException("Connect result did not include a room handle");
            clearPendingAttempt(attempt);
            failFirstSidIfUnresolved(gen, failure);
            runtime.dropOwnedHandles(event);
            callerFuture.completeExceptionally(failure);
            return;
        }

        FfiHandle adoptedHandle = null;
        AutoCloseable listenerRegistration = null;
        AutoCloseable shutdownHookRegistration = null;
        Session newSession = null;
        boolean participantHandlesResolved = false;
        try {
            adoptedHandle = runtime.adoptHandle(roomHandleId);

            // Install initial room info and resolve first SID before readiness.
            RoomInfoSnapshot info = RoomProtoMapping.roomInfo(result.getRoom().getInfo());
            this.roomInfo = info;
            resolveFirstSid(gen, info.sid());

            // Register the ordered RoomEvent listener BEFORE sending readiness
            // so no event can be missed.
            listenerRegistration = runtime.registerRoomListener(
                    roomHandleId,
                    roomEvent -> enqueueRoomEvent(gen, roomEvent),
                    failure -> enqueueTerminalFailure(gen, failure));
            shutdownHookRegistration =
                    runtime.registerShutdownHook(() -> handleRuntimeShutdown(gen));

            RoomResourceRegistry resources = new RoomResourceRegistry();
            newSession = new Session(gen, roomHandleId, adoptedHandle,
                    listenerRegistration, shutdownHookRegistration, resources);
            synchronized (stateLock) {
                if (closed || generation != gen || pendingConnect != attempt) {
                    throw new LiveKitException("Room connect attempt is stale");
                }
                this.session = newSession;
            }

            // Install the initial local/remote participant and publication
            // snapshot BEFORE sending the readiness handshake so no event can
            // observe a missing participant reference.
            boolean sinkHandled = eventRouter.dispatchConnectResult(this, result);
            if (!sinkHandled) {
                runtime.dropOwnedHandlesExcept(event, roomHandleId);
            }
            participantHandlesResolved = true;

            // Red Line 7 readiness handshake: must be sent before completing
            // the caller's connect future.
            sendReadyForRoomEvent(roomHandleId);

            if (callerFuture.isCancelled() || closed) {
                throw new CancelledConnectException();
            }

            clearPendingAttempt(attempt);
            updateConnectionState(ConnectionState.CONNECTED);
            notifier.connected();
            boolean completed = callerFuture.complete(null);
            if (!completed && callerFuture.isCancelled()) {
                // Caller cancelled in the narrow window between readiness and
                // completion: disconnect and tear down the fresh session.
                sendDisconnectFireAndForget(roomHandleId, DisconnectReason.CLIENT_INITIATED);
                cleanupSession(newSession, DisconnectReason.CLIENT_INITIATED, false);
            }
        } catch (CancelledConnectException cancelled) {
            clearPendingAttempt(attempt);
            failFirstSidIfUnresolved(gen, new ConnectException("Room connection was cancelled"));
            if (newSession != null) {
                sendDisconnectFireAndForget(roomHandleId, DisconnectReason.CLIENT_INITIATED);
                if (!participantHandlesResolved) {
                    runtime.dropOwnedHandlesExcept(event, roomHandleId);
                }
                cleanupSession(newSession, DisconnectReason.CLIENT_INITIATED, false);
            } else {
                if (!participantHandlesResolved) {
                    runtime.dropOwnedHandlesExcept(event, roomHandleId);
                }
                closeQuietly(shutdownHookRegistration);
                closeQuietly(listenerRegistration);
                closeQuietly(adoptedHandle);
            }
        } catch (Throwable t) {
            clearPendingAttempt(attempt);
            if (newSession != null) {
                if (!participantHandlesResolved) {
                    runtime.dropOwnedHandlesExcept(event, roomHandleId);
                }
                cleanupSession(newSession, DisconnectReason.JOIN_FAILURE, false);
            } else {
                if (!participantHandlesResolved) {
                    runtime.dropOwnedHandlesExcept(event, roomHandleId);
                }
                closeQuietly(shutdownHookRegistration);
                closeQuietly(listenerRegistration);
                closeQuietly(adoptedHandle);
            }
            if (callerFuture.isCancelled()) {
                failFirstSidIfUnresolved(gen, new ConnectException("Room connection was cancelled"));
            } else {
                ConnectException failure = new ConnectException(
                        "Failed to establish room connection: " + messageOf(t), t);
                failFirstSidIfUnresolved(gen, failure);
                callerFuture.completeExceptionally(failure);
            }
        }
    }

    /**
     * Cleanup path for a connect callback that arrived after the caller had
     * already cancelled (or whose generation was superseded).
     *
     * <p>Rust waits up to 15 seconds for {@code ReadyForRoomEventRequest}
     * after a successful native connect and panics if it never arrives, so a
     * discarded successful result still performs the handshake, immediately
     * disconnects, and only then drops every owned handle in the callback.
     */
    private void handleLateCancelledConnect(long gen, FfiEvent event) {
        abortRawConnectEvent(event);
        executeOnLane(() -> {
            clearPendingAttemptForGeneration(gen);
            failFirstSidIfUnresolved(gen, new ConnectException("Room connection was cancelled"));
        });
    }

    private void abortRawConnectEvent(FfiEvent event) {
        if (event == null) {
            return;
        }
        try {
            if (event.getMessageCase() == FfiEvent.MessageCase.CONNECT) {
                ConnectCallback callback = event.getConnect();
                if (callback.hasResult()) {
                    long roomHandleId = callback.getResult().getRoom().getHandle().getId();
                    if (roomHandleId != 0L) {
                        try {
                            sendReadyForRoomEvent(roomHandleId);
                        } catch (Throwable t) {
                            LOGGER.warn(
                                    "Failed to send readiness handshake for discarded room {}",
                                    roomHandleId, t);
                        }
                        try {
                            sendDisconnectFireAndForget(
                                    roomHandleId, DisconnectReason.CLIENT_INITIATED);
                        } catch (Throwable t) {
                            LOGGER.warn(
                                    "Failed to disconnect discarded room {}", roomHandleId, t);
                        }
                    }
                }
            }
        } finally {
            runtime.dropOwnedHandles(event);
        }
    }

    private void sendReadyForRoomEvent(long roomHandleId) {
        runtime.sendRequest(FfiRequest.newBuilder()
                .setReadyForRoomEvent(ReadyForRoomEventRequest.newBuilder()
                        .setRoomHandle(roomHandleId)
                        .buildPartial())
                .buildPartial());
    }

    private void sendDisconnectFireAndForget(long roomHandleId, DisconnectReason reason) {
        runtime.sendRequest(FfiRequest.newBuilder()
                .setDisconnect(DisconnectRequest.newBuilder()
                        .setRoomHandle(roomHandleId)
                        .setReason(RoomProtoMapping.toProto(reason))
                        .buildPartial())
                .buildPartial());
    }

    // ------------------------------------------------------------------
    // Disconnect
    // ------------------------------------------------------------------

    private void disconnectOnLane(CompletableFuture<Void> caller) {
        if (closed) {
            caller.complete(null);
            return;
        }
        ConnectAttempt attempt;
        Session current;
        synchronized (stateLock) {
            attempt = pendingConnect;
            current = session;
        }
        if (attempt != null) {
            disconnectWhileConnecting(attempt);
            caller.complete(null);
            return;
        }
        if (current == null) {
            if (connectionState != ConnectionState.DISCONNECTED) {
                updateConnectionState(ConnectionState.DISCONNECTED);
            }
            failFirstSidIfUnresolved(
                    generation, new LiveKitException("Room disconnected before receiving SID"));
            caller.complete(null);
            return;
        }
        if (activeDisconnect != null) {
            activeDisconnect.whenComplete((ignored, error) -> {
                if (error != null) {
                    caller.completeExceptionally(unwrapCompletion(error));
                } else {
                    caller.complete(null);
                }
            });
            return;
        }

        CompletableFuture<Void> shared = new CompletableFuture<>();
        activeDisconnect = shared;
        shared.whenComplete((ignored, error) -> {
            if (error != null) {
                caller.completeExceptionally(unwrapCompletion(error));
            } else {
                caller.complete(null);
            }
        });

        long sessionGeneration = current.generation;
        long roomHandleId = current.roomHandleId;
        CompletableFuture<FfiEvent> disconnectFuture;
        try {
            disconnectFuture = runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setDisconnect(DisconnectRequest.newBuilder()
                                    .setRoomHandle(roomHandleId)
                                    .setReason(RoomProtoMapping.toProto(DisconnectReason.CLIENT_INITIATED))
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.DISCONNECT,
                    response -> response.getDisconnect().getAsyncId(),
                    event -> event,
                    event -> runtime.dropOwnedHandles(event));
        } catch (Throwable t) {
            finishDisconnect(current, t);
            return;
        }
        disconnectFuture.whenComplete((event, error) -> {
            executeOnLane(() -> finishDisconnect(current, error));
        });
    }

    private void disconnectWhileConnecting(ConnectAttempt attempt) {
        synchronized (stateLock) {
            if (pendingConnect == attempt) {
                pendingConnect = null;
            }
        }
        CompletableFuture<Void> callerFuture = attempt.callerFuture;
        if (!callerFuture.isDone()) {
            callerFuture.completeExceptionally(
                    new LiveKitException("Room connection was cancelled by disconnect"));
        }
        attempt.cancelNative();
        failFirstSidIfUnresolved(
                attempt.generation, new LiveKitException("Room disconnected before receiving SID"));
    }

    private void finishDisconnect(Session session, Throwable error) {
        CompletableFuture<Void> shared = activeDisconnect;
        activeDisconnect = null;
        if (error != null) {
            Throwable cause = unwrapCompletion(error);
            if (!session.cleanedUp) {
                cleanupSession(session, DisconnectReason.CLIENT_INITIATED, true);
            }
            if (shared != null) {
                shared.completeExceptionally(cause);
            }
            return;
        }
        if (!session.cleanedUp) {
            cleanupSession(session, DisconnectReason.CLIENT_INITIATED, true);
        }
        if (shared != null) {
            shared.complete(null);
        }
    }

    private void closeOnLane() {
        ConnectAttempt attempt;
        Session current;
        synchronized (stateLock) {
            if (closed) {
                return;
            }
            closed = true;
            attempt = pendingConnect;
            pendingConnect = null;
            current = session;
        }
        if (attempt != null) {
            CompletableFuture<Void> callerFuture = attempt.callerFuture;
            attempt.cancelNative();
            callerFuture.completeExceptionally(new LiveKitException("Room was closed"));
            failFirstSidIfUnresolved(
                    attempt.generation, new LiveKitException("Room was closed before receiving SID"));
        }
        if (current != null) {
            if (current.roomHandle.isOwned()
                    && connectionState != ConnectionState.DISCONNECTED) {
                try {
                    sendDisconnectFireAndForget(
                            current.roomHandleId, DisconnectReason.CLIENT_INITIATED);
                } catch (Throwable t) {
                    LOGGER.debug("Failed to send disconnect while closing room", t);
                }
            }
            cleanupSession(current, DisconnectReason.CLIENT_INITIATED, true);
        } else {
            failFirstSidIfUnresolved(
                    generation, new LiveKitException("Room was closed before receiving SID"));
        }
    }

    // ------------------------------------------------------------------
    // Room event handling
    // ------------------------------------------------------------------

    private void enqueueRoomEvent(long gen, RoomEvent event) {
        executeOnLane(() -> handleRoomEvent(gen, event));
    }

    private void handleRoomEvent(long gen, RoomEvent event) {
        Session current = this.session;
        if (current == null || current.generation != gen || generation != gen
                || current.cleanedUp || event == null
                || event.getRoomHandle() != current.roomHandleId) {
            runtime.dropRoomEventHandles(event);
            return;
        }
        RoomEvent.MessageCase messageCase = event.getMessageCase();
        if (messageCase == null || messageCase == RoomEvent.MessageCase.MESSAGE_NOT_SET) {
            return;
        }
        boolean handled = false;
        switch (messageCase) {
            case ROOM_UPDATED -> {
                RoomInfoSnapshot info = RoomProtoMapping.roomInfo(event.getRoomUpdated());
                this.roomInfo = info;
                resolveFirstSid(gen, info.sid());
                notifier.roomUpdated();
            }
            case MOVED -> {
                RoomInfoSnapshot info = RoomProtoMapping.roomInfo(event.getMoved());
                this.roomInfo = info;
                resolveFirstSid(gen, info.sid());
                notifier.moved();
            }
            case ROOM_METADATA_CHANGED -> {
                RoomInfoSnapshot info = this.roomInfo;
                String oldMetadata = info.metadata();
                String newMetadata = event.getRoomMetadataChanged().getMetadata();
                this.roomInfo = info.withMetadata(newMetadata);
                notifier.roomMetadataChanged(oldMetadata, newMetadata);
            }
            case ROOM_SID_CHANGED -> {
                String newSid = event.getRoomSidChanged().getSid();
                this.roomInfo = this.roomInfo.withSid(newSid);
                resolveFirstSid(gen, newSid);
            }
            case CONNECTION_STATE_CHANGED -> {
                ConnectionState newState = RoomProtoMapping.connectionState(
                        event.getConnectionStateChanged().getState());
                this.connectionState = newState;
                notifier.connectionStateChanged(newState);
            }
            case RECONNECTING -> {
                if (connectionState != ConnectionState.RECONNECTING) {
                    updateConnectionState(ConnectionState.RECONNECTING);
                }
                notifier.reconnecting();
            }
            case RECONNECTED -> {
                if (connectionState != ConnectionState.CONNECTED) {
                    updateConnectionState(ConnectionState.CONNECTED);
                }
                notifier.reconnected();
            }
            case DISCONNECTED -> {
                eventRouter.dispatch(this, event);
                DisconnectReason reason = RoomProtoMapping.disconnectReason(
                        event.getDisconnected().getReason());
                cleanupSession(current, reason, true);
                return;
            }
            case EOS -> {
                eventRouter.dispatch(this, event);
                cleanupSession(current, DisconnectReason.UNKNOWN, false);
                return;
            }
            case TOKEN_REFRESHED -> {
                this.token = event.getTokenRefreshed().getToken();
                notifier.tokenRefreshed();
            }
            default -> {
                // Non-lifecycle events are routed to extension sinks below.
            }
        }
        if (!handled) {
            handled = eventRouter.dispatch(this, event);
        }
        if (!handled && !OwnedHandleExtractor.extractRoomEventHandles(event).isEmpty()) {
            runtime.dropRoomEventHandles(event);
        }
    }

    private void enqueueTerminalFailure(long gen, Throwable error) {
        executeOnLane(() -> handleTerminalFailure(gen, error));
    }

    private void handleTerminalFailure(long gen, Throwable error) {
        Throwable cause = error != null
                ? unwrapCompletion(error)
                : new FfiPanicException("LiveKit FFI runtime failed");
        ConnectAttempt attempt;
        Session current;
        CompletableFuture<Void> pendingDisconnect = activeDisconnect;
        activeDisconnect = null;
        synchronized (stateLock) {
            if (generation != gen) {
                return;
            }
            attempt = pendingConnect;
            current = session;
        }
        if (attempt != null) {
            clearPendingAttempt(attempt);
            attempt.cancelNative();
            failFirstSidIfUnresolved(gen, cause);
            attempt.callerFuture.completeExceptionally(cause);
        }
        if (current != null) {
            cleanupSession(current, DisconnectReason.UNKNOWN, true);
        } else if (connectionState != ConnectionState.DISCONNECTED) {
            updateConnectionState(ConnectionState.DISCONNECTED);
            failFirstSidIfUnresolved(gen, cause);
        }
        if (pendingDisconnect != null) {
            pendingDisconnect.completeExceptionally(cause);
        }
    }

    /**
     * Runtime shutdown hook body. Runs on the runtime lifecycle thread during
     * graceful CLOSING, while synchronous requests are still admitted via the
     * shutdown-hook gate. Sends a DisconnectRequest before livekit_ffi_dispose.
     */
    private void handleRuntimeShutdown(long gen) {
        Session current;
        synchronized (stateLock) {
            current = session;
            if (current == null || current.generation != gen || current.cleanedUp) {
                return;
            }
            current.cleanedUp = true;
            if (session == current) {
                session = null;
            }
        }
        try {
            sendDisconnectFireAndForget(current.roomHandleId, DisconnectReason.CLIENT_INITIATED);
        } catch (Throwable t) {
            LOGGER.debug("Failed to disconnect room {} during runtime shutdown",
                    current.roomHandleId, t);
        }
        try {
            eventRouter.notifySessionClosed(this, DisconnectReason.UNKNOWN);
        } catch (Throwable t) {
            LOGGER.warn("Failed to clean up room domain during runtime shutdown", t);
        }
        try {
            current.resources.closeAll();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close room resources during runtime shutdown", t);
        }
        closeQuietly(current.runtimeRoomRegistration);
        closeQuietly(current.shutdownHookRegistration);
        closeQuietly(current.roomHandle);
        connectionState = ConnectionState.DISCONNECTED;
        failFirstSidIfUnresolved(
                gen, new LiveKitException("Room disconnected before receiving SID"));
        CompletableFuture<Void> pendingDisconnect = activeDisconnect;
        activeDisconnect = null;
        if (pendingDisconnect != null) {
            pendingDisconnect.complete(null);
        }
    }

    // ------------------------------------------------------------------
    // Session cleanup and shared helpers
    // ------------------------------------------------------------------

    private void cleanupSession(Session s, DisconnectReason reason, boolean emitDisconnected) {
        if (s == null || s.cleanedUp) {
            return;
        }
        s.cleanedUp = true;
        CompletableFuture<Void> pendingDisconnect = activeDisconnect;
        activeDisconnect = null;
        failFirstSidIfUnresolved(
                s.generation, new LiveKitException("Room disconnected before receiving SID"));
        eventRouter.notifySessionClosed(this, reason);
        try {
            s.resources.closeAll();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close room resources", t);
        }
        closeQuietly(s.runtimeRoomRegistration);
        closeQuietly(s.shutdownHookRegistration);
        closeQuietly(s.roomHandle);
        synchronized (stateLock) {
            if (this.session == s) {
                this.session = null;
            }
        }
        if (connectionState != ConnectionState.DISCONNECTED) {
            updateConnectionState(ConnectionState.DISCONNECTED);
        }
        if (emitDisconnected && !s.disconnectedNotified) {
            s.disconnectedNotified = true;
            notifier.disconnected(reason);
        }
        if (pendingDisconnect != null) {
            pendingDisconnect.complete(null);
        }
    }

    private void updateConnectionState(ConnectionState newState) {
        ConnectionState previous = this.connectionState;
        if (previous == newState) {
            return;
        }
        this.connectionState = newState;
        notifier.connectionStateChanged(newState);
    }

    private void resolveFirstSid(long gen, String sid) {
        if (sid == null || sid.isEmpty()) {
            return;
        }
        CompletableFuture<String> future;
        synchronized (stateLock) {
            if (generation != gen) {
                return;
            }
            future = firstSidFuture;
        }
        if (!future.isDone()) {
            future.complete(sid);
        }
    }

    private void failFirstSidIfUnresolved(long gen, Throwable error) {
        CompletableFuture<String> future;
        synchronized (stateLock) {
            if (generation != gen) {
                return;
            }
            future = firstSidFuture;
        }
        if (!future.isDone()) {
            future.completeExceptionally(error);
        }
    }

    private void clearPendingAttempt(ConnectAttempt attempt) {
        if (attempt == null) {
            return;
        }
        synchronized (stateLock) {
            if (pendingConnect == attempt) {
                pendingConnect = null;
            }
        }
    }

    private void clearPendingAttemptForGeneration(long gen) {
        synchronized (stateLock) {
            if (pendingConnect != null && pendingConnect.generation == gen) {
                pendingConnect = null;
            }
        }
    }

    /** Runs a task on this room's single ordered serial lane. */
    public void executeOnLane(Runnable task) {
        Objects.requireNonNull(task, "task");
        if (Boolean.TRUE.equals(inLane.get())) {
            runLaneTask(task);
            return;
        }
        lane.execute(() -> runLaneTask(task));
    }

    private void runLaneTask(Runnable task) {
        Boolean previous = inLane.get();
        inLane.set(Boolean.TRUE);
        try {
            task.run();
        } catch (Throwable t) {
            LOGGER.error("Room session lane task failed", t);
        } finally {
            inLane.set(previous);
        }
    }

    private static <T> CompletableFuture<T> shield(CompletableFuture<T> source) {
        CompletableFuture<T> copy = new CompletableFuture<>();
        source.whenComplete((value, error) -> {
            if (error == null) {
                copy.complete(value);
            } else {
                Throwable cause = unwrapCompletion(error);
                copy.completeExceptionally(cause);
            }
        });
        return copy;
    }

    private static Throwable unwrapCompletion(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String messageOf(Throwable t) {
        return t == null || t.getMessage() == null || t.getMessage().isEmpty()
                ? String.valueOf(t)
                : t.getMessage();
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close room resource", t);
        }
    }

    // ------------------------------------------------------------------
    // Internal state records
    // ------------------------------------------------------------------

    private static final class Session {

        private final long generation;
        private final long roomHandleId;
        private final FfiHandle roomHandle;
        private final AutoCloseable runtimeRoomRegistration;
        private final AutoCloseable shutdownHookRegistration;
        private final RoomResourceRegistry resources;
        private boolean cleanedUp;
        private boolean disconnectedNotified;

        private Session(
                long generation,
                long roomHandleId,
                FfiHandle roomHandle,
                AutoCloseable runtimeRoomRegistration,
                AutoCloseable shutdownHookRegistration,
                RoomResourceRegistry resources) {
            this.generation = generation;
            this.roomHandleId = roomHandleId;
            this.roomHandle = roomHandle;
            this.runtimeRoomRegistration = runtimeRoomRegistration;
            this.shutdownHookRegistration = shutdownHookRegistration;
            this.resources = resources;
        }
    }

    private static final class ConnectAttempt {

        private final long generation;
        private final CompletableFuture<Void> callerFuture;
        private volatile CompletableFuture<FfiEvent> nativeFuture;

        private ConnectAttempt(long generation, CompletableFuture<Void> callerFuture) {
            this.generation = generation;
            this.callerFuture = callerFuture;
        }

        private void cancelNative() {
            CompletableFuture<FfiEvent> future = nativeFuture;
            if (future != null) {
                future.cancel(false);
            }
        }
    }

    private static final class CancelledConnectException extends RuntimeException {

        private static final long serialVersionUID = 1L;
    }
}
