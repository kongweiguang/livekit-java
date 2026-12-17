/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.FfiException;
import io.github.kongweiguang.livekit.rtc.FfiPanicException;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.PanicHandler;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.JnaFfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandleRegistry;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Process-wide FFI runtime state machine and request bus.
 *
 * <p>Lifecycle: {@code NEW -> RUNNING -> CLOSING -> CLOSED}, plus terminal
 * {@code FAILED} on native panic or unrecoverable control ingress overflow.
 * Shutdown always executes on a dedicated {@code livekit-ffi-lifecycle} thread,
 * never on the native Tokio callback thread or the control dispatcher thread,
 * and calls {@code transport.dispose()} at most once after invalidating all
 * live {@link FfiHandle}s.
 *
 * <p>Panic handling fails all in-flight operations with
 * {@link FfiPanicException}, notifies registered room/media resources, and
 * dispatches the optional {@link PanicHandler} on the application executor
 * without terminating the host JVM.
 */
public final class FfiRuntime {

    private static final Logger LOGGER = LoggerFactory.getLogger(FfiRuntime.class);

    private static final String SDK_NAME = "java";
    private static final String SDK_VERSION = resolveSdkVersion();
    private static final String LIFECYCLE_THREAD_NAME = "livekit-ffi-lifecycle";
    private static final AtomicInteger APP_THREAD_SEQUENCE = new AtomicInteger();

    private static final PanicHandler DEFAULT_PANIC_HANDLER =
            error -> LOGGER.error("LiveKit FFI native panic: {}", error.getMessage(), error);

    private static volatile PanicHandler defaultPanicHandler = DEFAULT_PANIC_HANDLER;
    private static volatile FfiRuntime singleton;
    private static final Object SINGLETON_LOCK = new Object();

    private static final ExecutorService LIFECYCLE_EXECUTOR =
            Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, LIFECYCLE_THREAD_NAME);
                thread.setDaemon(true);
                return thread;
            });

    private static final ThreadLocal<Boolean> IN_LIFECYCLE =
            ThreadLocal.withInitial(() -> Boolean.FALSE);
    private static final ThreadLocal<Boolean> IN_CALLBACK =
            ThreadLocal.withInitial(() -> Boolean.FALSE);
    private static final ThreadLocal<Boolean> IN_SHUTDOWN_HOOK =
            ThreadLocal.withInitial(() -> Boolean.FALSE);

    /** Upper bound on staged early media events per not-yet-registered stream. */
    private static final int MAX_STAGED_MEDIA_EVENTS_PER_STREAM = 2048;

    private final FfiTransport transport;
    private final Config config;
    private final AtomicReference<RuntimeState> state = new AtomicReference<>(RuntimeState.NEW);
    private final ReentrantReadWriteLock requestGate = new ReentrantReadWriteLock();
    private final FfiHandleRegistry handleRegistry = new FfiHandleRegistry();
    private final ExecutorService applicationExecutor;
    private final PendingOperationRegistry pendingOperations;
    private final FfiEventDispatcher dispatcher;
    private final CopyOnWriteArrayList<Runnable> shutdownHooks = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<Long, RoomRegistration> roomRegistrations = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, MediaRegistration> mediaRegistrations = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Consumer<FfiEvent>> readerRegistrations =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Consumer<FfiEvent>> rpcInvocationRegistrations =
            new ConcurrentHashMap<>();
    /**
     * Serializes media-stream registration against event routing so early
     * events emitted while a stream is still being opened are either staged
     * for the opening request or routed in exact arrival order.
     */
    private final Object mediaStreamLock = new Object();
    private int activeMediaOpens;
    private final Map<Long, ArrayDeque<FfiEvent>> stagedMediaEvents = new HashMap<>();
    private final CompletableFuture<Void> shutdownDone = new CompletableFuture<>();
    private final AtomicBoolean failureCleanupDone = new AtomicBoolean();
    private final AtomicBoolean transportDisposed = new AtomicBoolean();

    private volatile PanicHandler panicHandler;
    private volatile FfiPanicException panicFailure;

    FfiRuntime(FfiTransport transport, Config config) {
        this.transport = Objects.requireNonNull(transport, "transport");
        this.config = Objects.requireNonNull(config, "config");
        this.panicHandler = defaultPanicHandler;
        this.applicationExecutor = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable,
                    "livekit-ffi-app-" + APP_THREAD_SEQUENCE.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        this.pendingOperations = new PendingOperationRegistry(
                applicationExecutor, transport, config.maxPendingOperations());
        this.dispatcher = new FfiEventDispatcher(
                this, transport, pendingOperations, config.controlIngressCapacity());
    }

    /**
     * Process-wide lazily initialized singleton. Registers a JVM shutdown hook
     * named {@code livekit-ffi-shutdown} once the native runtime is running.
     */
    public static FfiRuntime getInstance() {
        FfiRuntime current = singleton;
        if (current != null) {
            return current;
        }
        synchronized (SINGLETON_LOCK) {
            current = singleton;
            if (current != null) {
                return current;
            }
            FfiTransport transport = new JnaFfiTransport();
            FfiRuntime runtime = new FfiRuntime(transport, Config.defaults());
            try {
                runtime.start();
            } catch (RuntimeException | Error e) {
                runtime.applicationExecutor.shutdownNow();
                throw e;
            }
            Thread shutdownHook = new Thread(runtime::shutdown, "livekit-ffi-shutdown");
            shutdownHook.setDaemon(true);
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            singleton = runtime;
            return runtime;
        }
    }

    /**
     * Isolated runtime factory for deterministic unit tests. The runtime is
     * started immediately and does not register any JVM shutdown hook.
     */
    public static FfiRuntime create(FfiTransport transport, Config config) {
        FfiRuntime runtime = new FfiRuntime(transport, config);
        runtime.start();
        return runtime;
    }

    /** Explicit shutdown of the singleton without lazily creating it. */
    public static void shutdownSingleton() {
        FfiRuntime current = singleton;
        if (current != null) {
            current.shutdown();
        }
    }

    /**
     * Live owned-handle count of the process singleton without lazily
     * initializing the native runtime. Used by release-level resource audits.
     */
    public static int liveHandleCountOfSingleton() {
        FfiRuntime current = singleton;
        return current == null ? 0 : current.liveHandleCount();
    }

    /**
     * Pending async-operation count of the process singleton without lazily
     * initializing the native runtime.
     */
    public static int pendingOperationCountOfSingleton() {
        FfiRuntime current = singleton;
        return current == null ? 0 : current.pendingOperationCount();
    }

    /** Installs the default panic handler; {@code null} restores SLF4J logging. */
    public static void setDefaultPanicHandler(PanicHandler handler) {
        PanicHandler effective = handler != null ? handler : DEFAULT_PANIC_HANDLER;
        defaultPanicHandler = effective;
        FfiRuntime current = singleton;
        if (current != null) {
            current.panicHandler = effective;
        }
    }

    /** Starts a NEW runtime: starts dispatcher, initializes transport, enters RUNNING. */
    void start() {
        if (state.get() != RuntimeState.NEW) {
            throw new IllegalStateException("FfiRuntime cannot start from state " + state.get());
        }
        dispatcher.start();
        try {
            transport.initialize(this::onNativeEvent, config.captureLogs(), config.sdk(),
                    config.sdkVersion());
        } catch (RuntimeException | Error e) {
            try {
                dispatcher.stopAndDrain();
            } catch (Throwable stopFailure) {
                LOGGER.warn("Failed to stop dispatcher after initialize failure", stopFailure);
            }
            disposeTransportOnce();
            applicationExecutor.shutdownNow();
            state.set(RuntimeState.FAILED);
            throw e;
        }
        if (!state.compareAndSet(RuntimeState.NEW, RuntimeState.RUNNING)) {
            RuntimeState current = state.get();
            if (current != RuntimeState.FAILED) {
                throw new IllegalStateException(
                        "FfiRuntime entered unexpected state during start: " + current);
            }
        }
    }

    public RuntimeState state() {
        return state.get();
    }

    /** Package-private test seam for instance-local panic handler overrides. */
    void setPanicHandler(PanicHandler handler) {
        this.panicHandler = handler != null ? handler : DEFAULT_PANIC_HANDLER;
    }

    // ------------------------------------------------------------------
    // Convenience request / resource APIs
    // ------------------------------------------------------------------

    /**
     * Sends a synchronous request while holding the request admission read
     * lock so shutdown cannot dispose the transport mid-call.
     */
    public FfiResponse sendRequest(FfiRequest request) {
        Objects.requireNonNull(request, "request");
        // Fast path: reject immediately during CLOSING/CLOSED/FAILED without
        // blocking behind the shutdown write-lock barrier.
        ensureAdmitting();
        requestGate.readLock().lock();
        try {
            ensureAdmitting();
            byte[] responseBytes = transport.request(request.toByteArray());
            try {
                return FfiResponse.parseFrom(responseBytes);
            } catch (InvalidProtocolBufferException e) {
                throw new FfiException("Malformed FfiResponse from native FFI", e);
            }
        } finally {
            requestGate.readLock().unlock();
        }
    }

    /**
     * Registers a client-generated async id before sending the request and
     * returns the caller future. Submission failures fail the returned future
     * rather than throwing synchronously.
     */
    public <T> CompletableFuture<T> sendAsyncRequest(
            LongFunction<FfiRequest> requestFactory,
            FfiEvent.MessageCase expectedEvent,
            Function<FfiResponse, Long> responseAsyncIdExtractor,
            Function<FfiEvent, T> resultMapper,
            Consumer<FfiEvent> lateCancelCleanup) {
        Objects.requireNonNull(requestFactory, "requestFactory");
        Objects.requireNonNull(expectedEvent, "expectedEvent");
        Objects.requireNonNull(responseAsyncIdExtractor, "responseAsyncIdExtractor");
        Objects.requireNonNull(resultMapper, "resultMapper");

        // Fast path: avoid blocking behind shutdown's write-lock barrier.
        try {
            ensureAdmitting();
        } catch (RuntimeException rejected) {
            return CompletableFuture.failedFuture(rejected);
        }
        requestGate.readLock().lock();
        try {
            try {
                ensureAdmitting();
            } catch (RuntimeException rejected) {
                return CompletableFuture.failedFuture(rejected);
            }

            long asyncId = pendingOperations.nextAsyncId();
            FfiRequest request;
            try {
                request = Objects.requireNonNull(
                        requestFactory.apply(asyncId), "requestFactory returned null");
            } catch (RuntimeException factoryFailure) {
                return CompletableFuture.failedFuture(factoryFailure);
            }

            PendingOperation<T> operation;
            try {
                operation = pendingOperations.register(
                        asyncId, expectedEvent, resultMapper, lateCancelCleanup);
            } catch (RuntimeException registrationFailure) {
                return CompletableFuture.failedFuture(registrationFailure);
            }

            byte[] responseBytes;
            try {
                responseBytes = transport.request(request.toByteArray());
            } catch (RuntimeException | Error submissionFailure) {
                operation.rejectSubmission(submissionFailure);
                return operation.future();
            }

            FfiResponse response;
            try {
                response = FfiResponse.parseFrom(responseBytes);
            } catch (InvalidProtocolBufferException parseFailure) {
                operation.rejectSubmission(
                        new FfiException("Malformed FfiResponse from native FFI", parseFailure));
                return operation.future();
            }

            long returnedAsyncId;
            try {
                Long extracted = responseAsyncIdExtractor.apply(response);
                if (extracted == null) {
                    throw new FfiException("Response async_id extractor returned null");
                }
                returnedAsyncId = extracted;
            } catch (RuntimeException extractorFailure) {
                operation.rejectSubmission(extractorFailure);
                return operation.future();
            }

            operation.acceptResponse(returnedAsyncId);
            return operation.future();
        } finally {
            requestGate.readLock().unlock();
        }
    }

    /**
     * Creates a serial application executor backed by the shared application
     * callback pool. Internal room state machines use this to serialize user
     * callbacks per room while staying off the control dispatcher thread.
     */
    public SerialExecutor newSerialExecutor() {
        return new SerialExecutor(applicationExecutor);
    }

    /** Allocates a native buffer through the transport seam for async requests. */
    public NativeBuffer allocateBuffer(byte[] bytes) {
        return transport.allocateBuffer(bytes);
    }

    /** Copies bytes from native memory owned by an incoming event payload. */
    public byte[] readMemory(long address, int length) {
        return transport.readMemory(address, length);
    }

    /** Drops a single native handle id, logging failures without throwing. */
    public void dropHandle(long handleId) {
        dropRawHandle(handleId);
    }

    /** Drops every owned handle carried by an {@link FfiEvent}. */
    public void dropOwnedHandles(FfiEvent event) {
        OwnedHandleExtractor.dropEventHandles(event, transport);
    }

    /**
     * Drops every owned handle carried by an event except one already adopted
     * by the caller (for example the adopted room handle in a ConnectCallback).
     */
    public void dropOwnedHandlesExcept(FfiEvent event, long excludedHandleId) {
        for (long handleId : OwnedHandleExtractor.extractEventHandles(event)) {
            if (handleId == excludedHandleId) {
                continue;
            }
            dropRawHandle(handleId);
        }
    }

    /** Drops every owned handle carried by a {@code RoomEvent}. */
    public void dropRoomEventHandles(RoomEvent roomEvent) {
        OwnedHandleExtractor.dropRoomEventHandles(roomEvent, transport);
    }

    private void dropRawHandle(long handleId) {
        try {
            transport.dropHandle(handleId);
        } catch (Throwable t) {
            LOGGER.warn("Failed to drop owned FFI handle {}", handleId, t);
        }
    }

    /** Wraps a native owned handle id in a tracked 4-state {@link FfiHandle}. */
    public FfiHandle adoptHandle(long handleId) {
        if (handleId == 0L) {
            throw new IllegalArgumentException("Cannot adopt invalid FFI handle id 0");
        }
        RuntimeState current = state.get();
        if (current == RuntimeState.NEW || current == RuntimeState.CLOSED) {
            throw new LiveKitException("Cannot adopt FFI handle in runtime state " + current);
        }
        return new FfiHandle(handleId, transport, handleRegistry);
    }

    /** Registers an ordered room-event listener for a native room handle. */
    public AutoCloseable registerRoomListener(
            long roomHandle,
            Consumer<RoomEvent> listener,
            Consumer<Throwable> onTerminalFailure) {
        Objects.requireNonNull(listener, "listener");
        ensureRunningForRegistration();
        RoomRegistration registration =
                new RoomRegistration(listener, onTerminalFailure, applicationExecutor);
        RoomRegistration previous = roomRegistrations.putIfAbsent(roomHandle, registration);
        if (previous != null) {
            throw new IllegalStateException(
                    "Room listener already registered for handle " + roomHandle);
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                roomRegistrations.remove(roomHandle, registration);
            }
        };
    }

    /**
     * Registers a high-level data-stream reader event sink keyed by the reader
     * handle. Events are delivered from the control dispatcher thread; the sink
     * must only enqueue or signal and never run user code inline.
     */
    public AutoCloseable registerReaderListener(
            long readerHandle, Consumer<FfiEvent> listener) {
        Objects.requireNonNull(listener, "listener");
        if (readerHandle == 0L) {
            throw new IllegalArgumentException("readerHandle must be non-zero");
        }
        ensureRunningForRegistration();
        Consumer<FfiEvent> previous = readerRegistrations.putIfAbsent(readerHandle, listener);
        if (previous != null) {
            throw new IllegalStateException(
                    "Reader listener already registered for handle " + readerHandle);
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                readerRegistrations.remove(readerHandle, listener);
            }
        };
    }

    /**
     * Registers an RPC method invocation sink keyed by local participant
     * handle. Used by the room session to enqueue invocations onto its ordered
     * application lane without exposing internal events on public APIs.
     */
    public AutoCloseable registerRpcInvocationListener(
            long localParticipantHandle, Consumer<FfiEvent> listener) {
        Objects.requireNonNull(listener, "listener");
        if (localParticipantHandle == 0L) {
            throw new IllegalArgumentException("localParticipantHandle must be non-zero");
        }
        ensureRunningForRegistration();
        Consumer<FfiEvent> previous =
                rpcInvocationRegistrations.putIfAbsent(localParticipantHandle, listener);
        if (previous != null) {
            throw new IllegalStateException(
                    "RPC invocation listener already registered for handle "
                            + localParticipantHandle);
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                rpcInvocationRegistrations.remove(localParticipantHandle, listener);
            }
        };
    }

    /**
     * Runs a short internal task on the shared application executor. Used to
     * move RPC handler execution off the room serial lane and control thread.
     * Falls back to inline execution only if the executor has been shut down.
     */
    public void runOnApplicationExecutor(Runnable task) {
        Objects.requireNonNull(task, "task");
        pendingOperations.executeOnApplicationExecutor(task);
    }

    /** Routes a high-level data-stream reader event to its registered sink. */
    void routeReaderEvent(FfiEvent event, long readerHandle) {
        Consumer<FfiEvent> listener = readerRegistrations.get(readerHandle);
        if (listener == null) {
            return;
        }
        try {
            listener.accept(event);
        } catch (Throwable t) {
            LOGGER.warn("Reader event listener failed for handle {}", readerHandle, t);
        }
    }

    /** Routes an RPC method invocation event to its local participant sink. */
    void routeRpcInvocationEvent(FfiEvent event) {
        long localHandle = event.getRpcMethodInvocation().getLocalParticipantHandle();
        Consumer<FfiEvent> listener = rpcInvocationRegistrations.get(localHandle);
        if (listener == null) {
            return;
        }
        try {
            listener.accept(event);
        } catch (Throwable t) {
            LOGGER.warn(
                    "RPC invocation listener failed for local handle {}", localHandle, t);
        }
    }

    /** Registers an ordered media-stream event handler for a native stream handle. */
    public AutoCloseable registerMediaStream(
            long streamHandle,
            Consumer<FfiEvent> handler,
            Consumer<Throwable> onTerminalFailure) {
        Objects.requireNonNull(handler, "handler");
        ensureRunningForRegistration();
        return installMediaRegistration(streamHandle, handler, onTerminalFailure);
    }

    /**
     * Opens a native media stream without losing frames emitted before the
     * request returns its stream handle.
     *
     * <p>Rust can emit {@code audio_stream_event} / {@code video_stream_event}
     * frames from its callback thread while {@code transport.request(...)} is
     * still executing. Those early events are staged by stream handle and
     * drained into {@code handler} atomically when the opened handle is
     * registered, preserving strict FIFO order relative to later events. If
     * opening fails, any staged events that can no longer belong to a live
     * handle are drained and their owned native handles dropped.
     *
     * <p>The returned {@link OpenedMediaStream#registration()} unregisters the
     * handler; the caller remains responsible for wrapping and closing the
     * native stream handle.
     */
    public OpenedMediaStream openMediaStream(
            FfiRequest createRequest,
            Function<FfiResponse, Long> handleExtractor,
            Consumer<FfiEvent> handler,
            Consumer<Throwable> onTerminalFailure) {
        Objects.requireNonNull(createRequest, "createRequest");
        Objects.requireNonNull(handleExtractor, "handleExtractor");
        Objects.requireNonNull(handler, "handler");

        beginMediaStreamOpen();
        try {
            FfiResponse response = sendRequest(createRequest);
            Long extracted = handleExtractor.apply(response);
            if (extracted == null || extracted == 0L) {
                throw new LiveKitException(
                        "Media stream creation response did not include a valid handle");
            }
            long handleId = extracted;
            AutoCloseable registration =
                    installMediaRegistration(handleId, handler, onTerminalFailure);
            return new OpenedMediaStream(handleId, registration);
        } finally {
            endMediaStreamOpen();
        }
    }

    /** Result of {@link #openMediaStream}: native handle plus registration guard. */
    public record OpenedMediaStream(long handleId, AutoCloseable registration)
            implements AutoCloseable {

        public OpenedMediaStream {
            if (handleId == 0L) {
                throw new IllegalArgumentException("handleId must be non-zero");
            }
            Objects.requireNonNull(registration, "registration");
        }

        /** Unregisters the media handler without closing the native handle. */
        @Override
        public void close() {
            try {
                registration.close();
            } catch (Exception e) {
                LOGGER.warn("Failed to close media registration for handle {}", handleId, e);
            }
        }
    }

    private void beginMediaStreamOpen() {
        synchronized (mediaStreamLock) {
            activeMediaOpens++;
        }
    }

    private void endMediaStreamOpen() {
        List<FfiEvent> orphaned = null;
        synchronized (mediaStreamLock) {
            activeMediaOpens--;
            if (activeMediaOpens <= 0) {
                activeMediaOpens = 0;
                if (!stagedMediaEvents.isEmpty()) {
                    orphaned = new ArrayList<>();
                    for (ArrayDeque<FfiEvent> events : stagedMediaEvents.values()) {
                        orphaned.addAll(events);
                    }
                    stagedMediaEvents.clear();
                }
            }
        }
        if (orphaned != null) {
            for (FfiEvent event : orphaned) {
                OwnedHandleExtractor.dropEventHandles(event, transport);
            }
        }
    }

    private AutoCloseable installMediaRegistration(
            long streamHandle,
            Consumer<FfiEvent> handler,
            Consumer<Throwable> onTerminalFailure) {
        MediaRegistration registration =
                new MediaRegistration(handler, onTerminalFailure, applicationExecutor);
        synchronized (mediaStreamLock) {
            MediaRegistration previous =
                    mediaRegistrations.putIfAbsent(streamHandle, registration);
            if (previous != null) {
                throw new IllegalStateException(
                        "Media stream handler already registered for handle " + streamHandle);
            }
            ArrayDeque<FfiEvent> staged = stagedMediaEvents.remove(streamHandle);
            if (staged != null) {
                for (FfiEvent early : staged) {
                    registration.dispatch(early);
                }
            }
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                synchronized (mediaStreamLock) {
                    mediaRegistrations.remove(streamHandle, registration);
                }
            }
        };
    }

    /** Registers a shutdown hook invoked during graceful CLOSING teardown. */
    public AutoCloseable registerShutdownHook(Runnable hook) {
        Objects.requireNonNull(hook, "hook");
        ensureRunningForRegistration();
        shutdownHooks.add(hook);
        AtomicBoolean removed = new AtomicBoolean();
        return () -> {
            if (removed.compareAndSet(false, true)) {
                shutdownHooks.remove(hook);
            }
        };
    }

    // ------------------------------------------------------------------
    // Shutdown and panic handling
    // ------------------------------------------------------------------

    /**
     * Gracefully shuts down this runtime. Safe/idempotent from any state.
     * The teardown sequence runs on the dedicated lifecycle thread; callers on
     * normal threads wait for completion, while calls originating on the
     * native callback or control dispatcher thread are offloaded without
     * blocking to avoid deadlock.
     */
    public void shutdown() {
        RuntimeState current = state.get();
        if (current == RuntimeState.CLOSED) {
            return;
        }
        if (Boolean.TRUE.equals(IN_LIFECYCLE.get())) {
            if (current == RuntimeState.CLOSING) {
                return;
            }
            runShutdownSequence();
            return;
        }
        boolean unsafeOrigin = dispatcher.isControlThread()
                || Boolean.TRUE.equals(IN_CALLBACK.get());
        Future<?> future = LIFECYCLE_EXECUTOR.submit(() -> {
            IN_LIFECYCLE.set(Boolean.TRUE);
            try {
                runShutdownSequence();
            } finally {
                IN_LIFECYCLE.remove();
            }
        });
        if (unsafeOrigin) {
            return;
        }
        try {
            future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            LOGGER.warn("Runtime shutdown task failed", e.getCause());
        }
    }

    void handleNativePanic(String message) {
        String detail = (message == null || message.isEmpty()) ? "(no message)" : message;
        failRuntime(new FfiPanicException("LiveKit FFI native panic: " + detail));
    }

    void handleControlOverflow() {
        failRuntime(new FfiPanicException("LiveKit FFI control event ingress queue overflow"));
    }

    private void failRuntime(FfiPanicException error) {
        if (!state.compareAndSet(RuntimeState.RUNNING, RuntimeState.FAILED)) {
            LOGGER.warn("Ignoring runtime failure '{}' in state {}", error.getMessage(), state.get());
            return;
        }
        panicFailure = error;
        LOGGER.error("LiveKit FFI runtime entering FAILED state: {}", error.getMessage());
        pendingOperations.failAll(error);
        notifyRegistrationsOfFailure(error);
        dispatchPanicHandler(error);
    }

    private void notifyRegistrationsOfFailure(FfiPanicException error) {
        List<RoomRegistration> rooms = new ArrayList<>(roomRegistrations.values());
        roomRegistrations.clear();
        for (RoomRegistration registration : rooms) {
            registration.fail(error);
        }
        List<MediaRegistration> media;
        List<FfiEvent> staged;
        synchronized (mediaStreamLock) {
            media = new ArrayList<>(mediaRegistrations.values());
            mediaRegistrations.clear();
            staged = drainStagedMediaEventsLocked();
        }
        for (MediaRegistration registration : media) {
            registration.fail(error);
        }
        for (FfiEvent event : staged) {
            OwnedHandleExtractor.dropEventHandles(event, transport);
        }
    }

    private List<FfiEvent> drainStagedMediaEventsLocked() {
        if (stagedMediaEvents.isEmpty()) {
            return List.of();
        }
        List<FfiEvent> drained = new ArrayList<>();
        for (ArrayDeque<FfiEvent> events : stagedMediaEvents.values()) {
            drained.addAll(events);
        }
        stagedMediaEvents.clear();
        return drained;
    }

    private void dispatchPanicHandler(FfiPanicException error) {
        PanicHandler handler = panicHandler;
        pendingOperations.executeOnApplicationExecutor(() -> {
            try {
                handler.onPanic(error);
            } catch (Throwable t) {
                LOGGER.error("PanicHandler threw an exception", t);
            }
        });
    }

    private void runShutdownSequence() {
        while (true) {
            RuntimeState current = state.get();
            switch (current) {
                case NEW -> {
                    if (state.compareAndSet(RuntimeState.NEW, RuntimeState.CLOSED)) {
                        applicationExecutor.shutdown();
                        shutdownDone.complete(null);
                        return;
                    }
                }
                case RUNNING -> {
                    if (state.compareAndSet(RuntimeState.RUNNING, RuntimeState.CLOSING)) {
                        try {
                            performGracefulShutdown();
                        } catch (Throwable t) {
                            LOGGER.error("Unexpected failure during FFI runtime shutdown", t);
                        } finally {
                            shutdownDone.complete(null);
                        }
                        return;
                    }
                }
                case CLOSING -> {
                    return;
                }
                case CLOSED -> {
                    shutdownDone.complete(null);
                    return;
                }
                case FAILED -> {
                    if (failureCleanupDone.compareAndSet(false, true)) {
                        try {
                            performFailureCleanup();
                        } catch (Throwable t) {
                            LOGGER.error("Unexpected failure during FFI runtime failure cleanup", t);
                        }
                    }
                    shutdownDone.complete(null);
                    return;
                }
            }
        }
    }

    private void performGracefulShutdown() {
        // Wait for requests admitted before CLOSING to finish before hooks.
        waitForInFlightRequests();

        List<Runnable> hooks = List.copyOf(shutdownHooks);
        shutdownHooks.clear();
        IN_SHUTDOWN_HOOK.set(Boolean.TRUE);
        try {
            for (Runnable hook : hooks) {
                try {
                    hook.run();
                } catch (Throwable hookFailure) {
                    LOGGER.error("FFI runtime shutdown hook failed", hookFailure);
                }
            }
        } finally {
            IN_SHUTDOWN_HOOK.remove();
        }

        // Wait for requests issued by shutdown hooks before disposing.
        waitForInFlightRequests();

        try {
            dispatcher.stopAndDrain();
        } catch (Throwable t) {
            LOGGER.warn("Failed to stop FFI event dispatcher", t);
        }
        pendingOperations.failAll(
                new LiveKitException("LiveKit FFI runtime is shutting down"));
        List<FfiEvent> staged;
        synchronized (mediaStreamLock) {
            staged = drainStagedMediaEventsLocked();
        }
        for (FfiEvent event : staged) {
            OwnedHandleExtractor.dropEventHandles(event, transport);
        }
        handleRegistry.invalidateAll();
        disposeTransportOnce();
        applicationExecutor.shutdown();
        state.set(RuntimeState.CLOSED);
    }

    private void performFailureCleanup() {
        try {
            dispatcher.stopAndDrain();
        } catch (Throwable t) {
            LOGGER.warn("Failed to stop FFI event dispatcher during failure cleanup", t);
        }
        pendingOperations.failAll(
                new LiveKitException("LiveKit FFI runtime failed and is shutting down"));
        handleRegistry.invalidateAll();
        disposeTransportOnce();
        applicationExecutor.shutdown();
    }

    private void waitForInFlightRequests() {
        requestGate.writeLock().lock();
        try {
            // Barrier: acquiring the write lock waits for all admitted read-lock
            // holders to finish their synchronous transport call.
        } finally {
            requestGate.writeLock().unlock();
        }
    }

    private void disposeTransportOnce() {
        if (!transportDisposed.compareAndSet(false, true)) {
            return;
        }
        try {
            transport.dispose();
        } catch (Throwable t) {
            LOGGER.error("Failed to dispose FFI transport", t);
        }
    }

    // ------------------------------------------------------------------
    // Dispatcher callbacks
    // ------------------------------------------------------------------

    private void onNativeEvent(byte[] rawEvent) {
        Boolean previous = IN_CALLBACK.get();
        IN_CALLBACK.set(Boolean.TRUE);
        try {
            dispatcher.onNativeEvent(rawEvent);
        } finally {
            if (Boolean.TRUE.equals(previous)) {
                IN_CALLBACK.set(Boolean.TRUE);
            } else {
                IN_CALLBACK.remove();
            }
        }
    }

    void routeRoomEvent(FfiEvent event) {
        RoomEvent roomEvent = event.getRoomEvent();
        long roomHandle = roomEvent.getRoomHandle();
        RoomRegistration registration = roomRegistrations.get(roomHandle);
        if (registration == null || roomRegistrations.get(roomHandle) != registration) {
            OwnedHandleExtractor.dropEventHandles(event, transport);
            return;
        }
        registration.dispatch(roomEvent);
    }

    void routeMediaEvent(FfiEvent event, long streamHandle) {
        FfiEvent unmatched = null;
        FfiEvent evicted = null;
        synchronized (mediaStreamLock) {
            MediaRegistration registration = mediaRegistrations.get(streamHandle);
            if (registration != null) {
                registration.dispatch(event);
                return;
            }
            if (activeMediaOpens > 0) {
                ArrayDeque<FfiEvent> events = stagedMediaEvents.computeIfAbsent(
                        streamHandle, ignored -> new ArrayDeque<>());
                if (events.size() >= MAX_STAGED_MEDIA_EVENTS_PER_STREAM) {
                    evicted = events.removeFirst();
                }
                events.addLast(event);
            } else {
                unmatched = event;
            }
        }
        if (evicted != null) {
            OwnedHandleExtractor.dropEventHandles(evicted, transport);
        }
        if (unmatched != null) {
            OwnedHandleExtractor.dropEventHandles(unmatched, transport);
        }
    }

    private void ensureAdmitting() {
        RuntimeState current = state.get();
        if (current == RuntimeState.RUNNING) {
            return;
        }
        if (current == RuntimeState.CLOSING && Boolean.TRUE.equals(IN_SHUTDOWN_HOOK.get())) {
            return;
        }
        if (current == RuntimeState.FAILED) {
            FfiPanicException failure = panicFailure;
            if (failure != null) {
                throw failure;
            }
            throw new FfiPanicException("LiveKit FFI runtime is in terminal FAILED state");
        }
        throw new LiveKitException("LiveKit FFI runtime is not running (state=" + current + ")");
    }

    private void ensureRunningForRegistration() {
        RuntimeState current = state.get();
        if (current == RuntimeState.RUNNING) {
            return;
        }
        if (current == RuntimeState.FAILED) {
            FfiPanicException failure = panicFailure;
            if (failure != null) {
                throw failure;
            }
            throw new FfiPanicException("LiveKit FFI runtime is in terminal FAILED state");
        }
        throw new LiveKitException(
                "Cannot register resource in runtime state " + current);
    }

    // ------------------------------------------------------------------
    // Diagnostics for deterministic tests
    // ------------------------------------------------------------------

    public int pendingOperationCount() {
        return pendingOperations.size();
    }

    public int liveHandleCount() {
        return handleRegistry.liveCount();
    }

    FfiEventDispatcher dispatcher() {
        return dispatcher;
    }

    private static String resolveSdkVersion() {
        String version = FfiRuntime.class.getPackage().getImplementationVersion();
        return (version == null || version.isBlank()) ? "0.1.0-SNAPSHOT" : version;
    }

    // ------------------------------------------------------------------
    // Registration wrappers
    // ------------------------------------------------------------------

    private static final class RoomRegistration {

        private final Consumer<RoomEvent> listener;
        private final Consumer<Throwable> onTerminalFailure;
        private final SerialExecutor serialExecutor;

        private RoomRegistration(
                Consumer<RoomEvent> listener,
                Consumer<Throwable> onTerminalFailure,
                ExecutorService applicationExecutor) {
            this.listener = listener;
            this.onTerminalFailure = onTerminalFailure;
            this.serialExecutor = new SerialExecutor(applicationExecutor);
        }

        private void dispatch(RoomEvent event) {
            serialExecutor.execute(() -> {
                try {
                    listener.accept(event);
                } catch (Throwable t) {
                    LOGGER.error("Room listener failed for room {}", event.getRoomHandle(), t);
                }
            });
        }

        private void fail(Throwable error) {
            if (onTerminalFailure == null) {
                return;
            }
            serialExecutor.execute(() -> {
                try {
                    onTerminalFailure.accept(error);
                } catch (Throwable t) {
                    LOGGER.error("Room terminal failure callback failed", t);
                }
            });
        }
    }

    private static final class MediaRegistration {

        private final Consumer<FfiEvent> handler;
        private final Consumer<Throwable> onTerminalFailure;
        private final SerialExecutor serialExecutor;

        private MediaRegistration(
                Consumer<FfiEvent> handler,
                Consumer<Throwable> onTerminalFailure,
                ExecutorService applicationExecutor) {
            this.handler = handler;
            this.onTerminalFailure = onTerminalFailure;
            this.serialExecutor = new SerialExecutor(applicationExecutor);
        }

        private void dispatch(FfiEvent event) {
            serialExecutor.execute(() -> {
                try {
                    handler.accept(event);
                } catch (Throwable t) {
                    LOGGER.error("Media stream handler failed", t);
                }
            });
        }

        private void fail(Throwable error) {
            if (onTerminalFailure == null) {
                return;
            }
            serialExecutor.execute(() -> {
                try {
                    onTerminalFailure.accept(error);
                } catch (Throwable t) {
                    LOGGER.error("Media stream terminal failure callback failed", t);
                }
            });
        }
    }

    // ------------------------------------------------------------------
    // Configuration
    // ------------------------------------------------------------------

    /** Immutable runtime configuration. */
    public static final class Config {

        private final boolean captureLogs;
        private final String sdk;
        private final String sdkVersion;
        private final int maxPendingOperations;
        private final int controlIngressCapacity;

        private Config(Builder builder) {
            this.captureLogs = builder.captureLogs;
            this.sdk = builder.sdk;
            this.sdkVersion = builder.sdkVersion;
            this.maxPendingOperations = builder.maxPendingOperations;
            this.controlIngressCapacity = builder.controlIngressCapacity;
        }

        public static Config defaults() {
            return builder().build();
        }

        public static Builder builder() {
            return new Builder();
        }

        public boolean captureLogs() {
            return captureLogs;
        }

        public String sdk() {
            return sdk;
        }

        public String sdkVersion() {
            return sdkVersion;
        }

        public int maxPendingOperations() {
            return maxPendingOperations;
        }

        public int controlIngressCapacity() {
            return controlIngressCapacity;
        }

        public static final class Builder {

            private boolean captureLogs = true;
            private String sdk = SDK_NAME;
            private String sdkVersion = SDK_VERSION;
            private int maxPendingOperations = PendingOperationRegistry.DEFAULT_MAX_OUTSTANDING;
            private int controlIngressCapacity = 65_536;

            private Builder() {
            }

            public Builder captureLogs(boolean captureLogs) {
                this.captureLogs = captureLogs;
                return this;
            }

            public Builder sdk(String sdk) {
                this.sdk = Objects.requireNonNull(sdk, "sdk");
                return this;
            }

            public Builder sdkVersion(String sdkVersion) {
                this.sdkVersion = Objects.requireNonNull(sdkVersion, "sdkVersion");
                return this;
            }

            public Builder maxPendingOperations(int maxPendingOperations) {
                if (maxPendingOperations <= 0) {
                    throw new IllegalArgumentException("maxPendingOperations must be positive");
                }
                this.maxPendingOperations = maxPendingOperations;
                return this;
            }

            public Builder controlIngressCapacity(int controlIngressCapacity) {
                if (controlIngressCapacity <= 0) {
                    throw new IllegalArgumentException("controlIngressCapacity must be positive");
                }
                this.controlIngressCapacity = controlIngressCapacity;
                return this;
            }

            public Config build() {
                return new Config(this);
            }
        }
    }
}
