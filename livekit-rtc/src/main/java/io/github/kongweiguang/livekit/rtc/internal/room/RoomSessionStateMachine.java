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
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import io.github.kongweiguang.livekit.rtc.internal.resource.RoomResourceRegistry;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.RuntimeState;
import io.github.kongweiguang.livekit.rtc.internal.runtime.SerialExecutor;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.LongFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Room connection lifecycle state machine implementing the Red Line 7
 * contracts frozen for later phases.
 *
 * <p>Concurrency model:
 * <ul>
 *   <li><b>State lane</b>: one per-room serial lane backed by the runtime
 *       application pool performs every state mutation, room event projection,
 *       resource teardown and room-bound async callback transition. It never
 *       executes user listeners and never completes a caller-facing future
 *       directly, so blocking inside a callback or continuation can never
 *       deadlock state progress.</li>
 *   <li><b>Callback lane</b>: owned by {@code Room}; ordered user
 *       {@code RoomListener} notifications run on a separate application lane,
 *       completely independent of the state lane.</li>
 *   <li>Room events and Wave 1 ordered async callback handlers both enqueue
 *       onto the state lane directly from the single native control dispatcher
 *       thread, preserving exact native FIFO arrival order between callbacks
 *       and room events.</li>
 *   <li>The native FFI {@code RoomEvent} stream is strictly FIFO. Events are
 *       fenced by the session generation captured when the room listener was
 *       registered; stale events and stale connect callbacks are ignored and
 *       their owned handles are dropped.</li>
 *   <li>On a successful connect callback the room handle is adopted, initial
 *       room info/SID are installed, the ordered room listener and a runtime
 *       shutdown hook are registered, and the {@code ReadyForRoomEventRequest}
 *       handshake is sent <em>before</em> the caller's connect future is
 *       completed (off the state lane).</li>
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
    private final SerialExecutor stateLane;
    private final ThreadLocal<Boolean> inStateLane = ThreadLocal.withInitial(() -> Boolean.FALSE);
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
    /** True once the current generation's first-SID outcome has been claimed. */
    private boolean firstSidOutcomeClaimed;

    public RoomSessionStateMachine(FfiRuntime runtime, RoomEventNotifier notifier) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.notifier = Objects.requireNonNull(notifier, "notifier");
        this.stateLane = runtime.newSerialExecutor();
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
            // Generation isolation: never reuse a previous session's room
            // info or completed SID future for a new connect attempt.
            this.roomInfo = RoomInfoSnapshot.empty();
            this.firstSidFuture = new CompletableFuture<>();
            this.firstSidOutcomeClaimed = false;
            attempt = new ConnectAttempt(attemptGeneration, callerFuture);
            pendingConnect = attempt;
        }

        ConnectAttempt finalAttempt = attempt;
        sendOrderedRequest(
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
                (event, error) -> handleConnectState(
                        attemptGeneration, finalAttempt, event, error));
        return callerFuture;
    }

    /**
     * Submits a room-bound async request whose state transition is enqueued
     * onto the state lane synchronously from the native control dispatcher
     * thread (via Wave 1's ordered callback seam). Submission/mapping failures
     * are also routed to the state handler on the state lane so every
     * operation performs its transition exactly once in order.
     *
     * <p>The returned internal future is deliberately never cancelled by
     * caller-facing futures; callers decide whether to shield delivery and
     * compensate abandoned native work.
     */
    public CompletableFuture<FfiEvent> sendOrderedRequest(
            LongFunction<FfiRequest> requestFactory,
            FfiEvent.MessageCase expectedCase,
            Function<FfiResponse, Long> responseIdExtractor,
            BiConsumer<FfiEvent, Throwable> stateHandler) {
        Objects.requireNonNull(requestFactory, "requestFactory");
        Objects.requireNonNull(expectedCase, "expectedCase");
        Objects.requireNonNull(responseIdExtractor, "responseIdExtractor");
        Objects.requireNonNull(stateHandler, "stateHandler");
        AtomicBoolean queued = new AtomicBoolean();
        CompletableFuture<FfiEvent> pending;
        try {
            pending = runtime.sendAsyncRequest(
                    requestFactory,
                    expectedCase,
                    responseIdExtractor,
                    event -> event,
                    event -> runtime.dropOwnedHandles(event),
                    event -> {
                        if (queued.compareAndSet(false, true)) {
                            executeOnLane(() -> stateHandler.accept(event, null));
                        }
                    });
        } catch (Throwable t) {
            if (queued.compareAndSet(false, true)) {
                executeOnLane(() -> stateHandler.accept(null, t));
            }
            return CompletableFuture.failedFuture(t);
        }
        pending.whenComplete((event, error) -> {
            if (error != null) {
                if (queued.compareAndSet(false, true)) {
                    executeOnLane(() -> stateHandler.accept(null, error));
                }
            } else if (event != null && queued.compareAndSet(false, true)) {
                executeOnLane(() -> stateHandler.accept(event, null));
            }
        });
        return pending;
    }

    /** Completes a future on the shared application executor, never on the state lane. */
    public <T> void completeOffLane(CompletableFuture<T> future, T value) {
        if (future == null || future.isDone()) {
            return;
        }
        runtime.runOnApplicationExecutor(() -> future.complete(value));
    }

    /** Fails a future on the shared application executor, never on the state lane. */
    public void completeOffLaneExceptionally(CompletableFuture<?> future, Throwable error) {
        if (future == null || future.isDone()) {
            return;
        }
        Throwable cause = unwrapCompletion(error);
        runtime.runOnApplicationExecutor(() -> future.completeExceptionally(cause));
    }

    /**
     * Rejects calls originating from a stale or closed session generation with
     * an explicit contract instead of silently mutating a newer session.
     */
    public void requireActiveSession(long sessionGeneration, String owner) {
        Session current;
        synchronized (stateLock) {
            current = session;
        }
        if (current == null || current.cleanedUp || current.generation != sessionGeneration
                || generation != sessionGeneration || !isConnected()) {
            throw new IllegalStateException(owner + " belongs to an expired room session");
        }
    }

    /**
     * Atomically captures the active session generation and its exact native
     * room handle. Session-bound objects keep this handle so a stale object
     * can never address a later session's handle after reconnect.
     */
    public SessionBinding captureCurrentSessionBinding() {
        synchronized (stateLock) {
            Session current = session;
            if (current == null || current.cleanedUp) {
                return null;
            }
            return new SessionBinding(current.generation, current.roomHandle);
        }
    }

    /** Atomically captured session generation plus originating room handle. */
    public record SessionBinding(long generation, FfiHandle roomHandle) {
    }

    public CompletableFuture<Void> disconnect() {
        CompletableFuture<Void> caller = new CompletableFuture<>();
        if (Boolean.TRUE.equals(inStateLane.get())) {
            disconnectOnLane(caller);
            return caller;
        }
        // Wait only until the disconnect request has been submitted on the
        // serial state lane (not until the native callback arrives), so the
        // method has deterministic request-submission semantics for callers.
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
        if (Boolean.TRUE.equals(inStateLane.get())) {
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
        Session current = this.session;
        ConnectionState state = this.connectionState;
        return current != null && !current.cleanedUp
                && (state == ConnectionState.CONNECTED
                        || state == ConnectionState.RECONNECTING);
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

    private void handleConnectState(
            long gen, ConnectAttempt attempt, FfiEvent event, Throwable error) {
        if (error != null) {
            handleConnectError(gen, attempt, error, attempt.callerFuture);
        } else {
            handleConnectSuccess(gen, attempt, event, attempt.callerFuture);
        }
    }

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
        completeOffLaneExceptionally(callerFuture, failure);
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
            completeOffLaneExceptionally(callerFuture, failure);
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
        if (callerFuture.isDone()) {
            // Covers both explicit cancellation and external completion such
            // as orTimeout(...): the caller abandoned this connect attempt, so
            // compensate the already-created native room and drop its handles.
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
            completeOffLaneExceptionally(callerFuture, failure);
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
            completeOffLaneExceptionally(callerFuture, failure);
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

            // Register the direct ordered room-event sink BEFORE sending
            // readiness so no event can be missed. The sink only enqueues onto
            // the state lane from the control dispatcher thread.
            listenerRegistration = runtime.registerOrderedRoomListener(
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

            if (callerFuture.isDone() || closed) {
                throw new CancelledConnectException();
            }

            clearPendingAttempt(attempt);
            updateConnectionState(ConnectionState.CONNECTED);
            notifier.connected();
            scheduleConnectCompletion(gen, newSession, roomHandleId, callerFuture);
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
                completeOffLaneExceptionally(callerFuture, failure);
            }
        }
    }

    private void scheduleConnectCompletion(
            long gen,
            Session newSession,
            long roomHandleId,
            CompletableFuture<Void> callerFuture) {
        runtime.runOnApplicationExecutor(() -> {
            boolean completed = callerFuture.complete(null);
            if (!completed) {
                // Any unsuccessful delivery (cancellation, orTimeout, or
                // external completion) abandoned the connect in the window
                // between readiness and completion: compensate with a
                // DisconnectRequest and tear down the fresh session.
                executeOnLane(() -> {
                    if (newSession.cleanedUp) {
                        return;
                    }
                    try {
                        sendDisconnectFireAndForget(roomHandleId, DisconnectReason.CLIENT_INITIATED);
                    } catch (Throwable t) {
                        LOGGER.debug("Failed to send disconnect for cancelled connect", t);
                    }
                    cleanupSession(newSession, DisconnectReason.CLIENT_INITIATED, false);
                });
            }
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

    /**
     * Submits a compensating DisconnectRequest with a Java-allocated async id
     * so Rust never falls back to its own id sequence. The returned future is
     * observed asynchronously by callers; failures are logged without
     * throwing from teardown paths.
     */
    private CompletableFuture<Void> sendDisconnectRequestAsync(
            long roomHandleId, DisconnectReason reason) {
        try {
            return runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setDisconnect(DisconnectRequest.newBuilder()
                                    .setRoomHandle(roomHandleId)
                                    .setReason(RoomProtoMapping.toProto(reason))
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.DISCONNECT,
                    response -> response.getDisconnect().getAsyncId(),
                    event -> null,
                    event -> runtime.dropOwnedHandles(event));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
    }

    private void sendDisconnectFireAndForget(long roomHandleId, DisconnectReason reason) {
        sendDisconnectRequestAsync(roomHandleId, reason).whenComplete((ignored, error) -> {
            if (error == null) {
                return;
            }
            Throwable cause = unwrapCompletion(error);
            RuntimeState state = runtime.state();
            if (state == RuntimeState.CLOSING || state == RuntimeState.CLOSED
                    || state == RuntimeState.FAILED) {
                LOGGER.debug("Compensating disconnect for room {} ended during runtime shutdown: {}",
                        roomHandleId, messageOf(cause));
            } else {
                LOGGER.warn("Compensating disconnect for room {} failed",
                        roomHandleId, cause);
            }
        });
    }

    // ------------------------------------------------------------------
    // Disconnect
    // ------------------------------------------------------------------

    private void disconnectOnLane(CompletableFuture<Void> caller) {
        if (closed) {
            completeOffLane(caller, null);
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
            completeOffLane(caller, null);
            return;
        }
        if (current == null) {
            if (connectionState != ConnectionState.DISCONNECTED) {
                updateConnectionState(ConnectionState.DISCONNECTED);
            }
            failFirstSidIfUnresolved(
                    generation, new LiveKitException("Room disconnected before receiving SID"));
            completeOffLane(caller, null);
            return;
        }
        CompletableFuture<Void> shared = new CompletableFuture<>();
        synchronized (stateLock) {
            if (current.cleanedUp || session != current) {
                completeOffLaneExceptionally(
                        caller, new LiveKitException("Room session is already closed"));
                return;
            }
            if (current.activeDisconnect != null) {
                forwardOffLane(caller, current.activeDisconnect);
                return;
            }
            current.activeDisconnect = shared;
        }
        forwardOffLane(caller, shared);

        long roomHandleId = current.roomHandleId;
        sendOrderedRequest(
                asyncId -> FfiRequest.newBuilder()
                        .setDisconnect(DisconnectRequest.newBuilder()
                                .setRoomHandle(roomHandleId)
                                .setReason(RoomProtoMapping.toProto(
                                        DisconnectReason.CLIENT_INITIATED))
                                .setRequestAsyncId(asyncId)
                                .buildPartial())
                        .buildPartial(),
                FfiEvent.MessageCase.DISCONNECT,
                response -> response.getDisconnect().getAsyncId(),
                (event, error) -> finishDisconnect(current, error));
    }

    private void forwardOffLane(
            CompletableFuture<Void> caller, CompletableFuture<Void> shared) {
        shared.whenComplete((ignored, error) -> {
            if (error != null) {
                completeOffLaneExceptionally(caller, unwrapCompletion(error));
            } else {
                completeOffLane(caller, null);
            }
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
            completeOffLaneExceptionally(
                    callerFuture,
                    new LiveKitException("Room connection was cancelled by disconnect"));
        }
        failFirstSidIfUnresolved(
                attempt.generation, new LiveKitException("Room disconnected before receiving SID"));
    }

    private void finishDisconnect(Session session, Throwable error) {
        if (session == null) {
            return;
        }
        CompletableFuture<Void> shared;
        synchronized (stateLock) {
            shared = session.activeDisconnect;
            session.activeDisconnect = null;
        }
        if (error != null) {
            Throwable cause = unwrapCompletion(error);
            if (!session.cleanedUp) {
                cleanupSession(session, DisconnectReason.CLIENT_INITIATED, true);
            }
            if (shared != null) {
                completeOffLaneExceptionally(shared, cause);
            }
            return;
        }
        if (!session.cleanedUp) {
            cleanupSession(session, DisconnectReason.CLIENT_INITIATED, true);
        }
        if (shared != null) {
            completeOffLane(shared, null);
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
            completeOffLaneExceptionally(callerFuture, new LiveKitException("Room was closed"));
            failFirstSidIfUnresolved(
                    attempt.generation,
                    new LiveKitException("Room was closed before receiving SID"));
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
        synchronized (stateLock) {
            if (generation != gen) {
                return;
            }
            attempt = pendingConnect;
            if (attempt != null && pendingConnect == attempt) {
                pendingConnect = null;
            }
            current = session;
        }
        if (attempt != null) {
            failFirstSidIfUnresolved(gen, cause);
            completeOffLaneExceptionally(attempt.callerFuture, cause);
        }
        if (current != null) {
            cleanupSession(current, DisconnectReason.UNKNOWN, true);
        } else if (connectionState != ConnectionState.DISCONNECTED) {
            updateConnectionState(ConnectionState.DISCONNECTED);
            failFirstSidIfUnresolved(gen, cause);
        }
    }

    /**
     * Runtime shutdown hook body. Runs on the runtime lifecycle thread during
     * graceful CLOSING. Teardown is serialized onto the room state lane with
     * shutdown-hook request admission enabled so it never races domain maps
     * mutated by queued state-lane tasks; the hook waits for that lane task
     * before the runtime drains lanes and disposes native memory.
     */
    private void handleRuntimeShutdown(long gen) {
        CompletableFuture<Void> teardown = new CompletableFuture<>();
        executeOnLane(() -> runtime.runWithShutdownAdmission(() -> {
            try {
                handleRuntimeShutdownOnLane(gen);
            } finally {
                teardown.complete(null);
            }
        }));
        try {
            teardown.get(15, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            LOGGER.warn("Room shutdown teardown task failed", e.getCause());
        } catch (TimeoutException e) {
            LOGGER.warn("Timed out waiting for room shutdown teardown on state lane");
        }
    }

    private void handleRuntimeShutdownOnLane(long gen) {
        Session current;
        CompletableFuture<Void> pendingDisconnect = null;
        synchronized (stateLock) {
            current = session;
            if (current == null || current.generation != gen || current.cleanedUp) {
                return;
            }
            current.cleanedUp = true;
            pendingDisconnect = current.activeDisconnect;
            current.activeDisconnect = null;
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
        if (pendingDisconnect != null) {
            completeOffLane(pendingDisconnect, null);
        }
    }

    // ------------------------------------------------------------------
    // Session cleanup and shared helpers
    // ------------------------------------------------------------------

    private void cleanupSession(Session s, DisconnectReason reason, boolean emitDisconnected) {
        if (s == null) {
            return;
        }
        CompletableFuture<Void> pendingDisconnect;
        synchronized (stateLock) {
            if (s.cleanedUp) {
                return;
            }
            s.cleanedUp = true;
            pendingDisconnect = s.activeDisconnect;
            s.activeDisconnect = null;
            if (this.session == s) {
                this.session = null;
            }
        }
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
        if (connectionState != ConnectionState.DISCONNECTED) {
            updateConnectionState(ConnectionState.DISCONNECTED);
        }
        if (emitDisconnected && !s.disconnectedNotified) {
            s.disconnectedNotified = true;
            notifier.disconnected(reason);
        }
        if (pendingDisconnect != null) {
            completeOffLane(pendingDisconnect, null);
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
            if (generation != gen || firstSidOutcomeClaimed) {
                return;
            }
            firstSidOutcomeClaimed = true;
            future = firstSidFuture;
        }
        completeOffLane(future, sid);
    }

    private void failFirstSidIfUnresolved(long gen, Throwable error) {
        CompletableFuture<String> future;
        synchronized (stateLock) {
            if (generation != gen || firstSidOutcomeClaimed) {
                return;
            }
            firstSidOutcomeClaimed = true;
            future = firstSidFuture;
        }
        completeOffLaneExceptionally(future, error);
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

    /** Runs a task on this room's single ordered state mutation lane. */
    public void executeOnLane(Runnable task) {
        Objects.requireNonNull(task, "task");
        if (Boolean.TRUE.equals(inStateLane.get())) {
            runLaneTask(task);
            return;
        }
        stateLane.execute(() -> runLaneTask(task));
    }

    private void runLaneTask(Runnable task) {
        Boolean previous = inStateLane.get();
        inStateLane.set(Boolean.TRUE);
        try {
            task.run();
        } catch (Throwable t) {
            LOGGER.error("Room state lane task failed", t);
        } finally {
            inStateLane.set(previous);
        }
    }

    private static <T> CompletableFuture<T> shield(CompletableFuture<T> source) {
        CompletableFuture<T> copy = new CompletableFuture<>();
        source.whenComplete((value, error) -> {
            if (error == null) {
                copy.complete(value);
            } else {
                copy.completeExceptionally(unwrapCompletion(error));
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
        private volatile boolean cleanedUp;
        private boolean disconnectedNotified;
        private CompletableFuture<Void> activeDisconnect;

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

        private ConnectAttempt(long generation, CompletableFuture<Void> callerFuture) {
            this.generation = generation;
            this.callerFuture = callerFuture;
        }
    }

    private static final class CancelledConnectException extends RuntimeException {

        private static final long serialVersionUID = 1L;
    }
}
