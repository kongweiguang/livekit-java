/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamReadRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamReadResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SubscribeDataTrackError;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.MediaStreamQueue;
import java.time.Duration;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Active subscription to a {@link RemoteDataTrack}.
 *
 * <p>The stream drives a single-frame pull pump against the native
 * {@code data_track_stream_read} request, copying each received frame into a
 * bounded {@link MediaStreamQueue}. Bounded overflow evicts the oldest copied
 * frame; EOS and terminal subscription errors are kept outside the queue
 * capacity so they are never dropped. Both pull consumption
 * ({@link #nextFrame()}, {@link #pollFrame(Duration)}, {@link Iterable}) and
 * push callbacks ({@link #onFrame(Consumer)}) are supported.
 *
 * <p>The native stream handle is released automatically on EOS/error or
 * explicit {@link #close()}, and the stream registers in the room resource
 * registry so room teardown never leaks it.
 */
public final class DataTrackStream implements AutoCloseable, Iterable<DataTrackFrame> {

    private static final Logger LOGGER = LoggerFactory.getLogger(DataTrackStream.class);

    private final Room room;
    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final MediaStreamQueue<DataTrackFrame> queue;
    private final AutoCloseable registration;
    private final StreamHandler handler;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean released = new AtomicBoolean();
    private final Object pumpLock = new Object();
    private final CopyOnWriteArrayList<Consumer<DataTrackFrame>> frameListeners =
            new CopyOnWriteArrayList<>();
    private boolean readOutstanding;
    private volatile AutoCloseable roomResourceRegistration;

    private DataTrackStream(
            Room room,
            FfiRuntime runtime,
            FfiHandle handle,
            AutoCloseable registration,
            MediaStreamQueue<DataTrackFrame> queue,
            StreamHandler handler) {
        this.room = Objects.requireNonNull(room, "room");
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.handle = Objects.requireNonNull(handle, "handle");
        this.registration = Objects.requireNonNull(registration, "registration");
        this.queue = Objects.requireNonNull(queue, "queue");
        this.handler = Objects.requireNonNull(handler, "handler");
        this.handler.bind(this);
        this.queue.setPushListener(this::notifyFrameListeners);
    }

    static DataTrackStream open(
            Room room, RemoteDataTrack track, Options options) {
        Objects.requireNonNull(room, "room");
        Objects.requireNonNull(track, "track");
        Options effective = options == null ? Options.defaults() : options;
        FfiRuntime runtime = RoomInternals.runtime(room);
        MediaStreamQueue<DataTrackFrame> queue = new MediaStreamQueue<>(effective.capacity());
        StreamHandler handler = new StreamHandler(queue);
        FfiRuntime.OpenedMediaStream opened;
        try {
            opened = track.withNativeHandle(trackHandle -> runtime.openMediaStream(
                    FfiRequest.newBuilder()
                            .setSubscribeDataTrack(RemoteDataTrack.subscribeRequest(
                                    trackHandle, effective))
                            .buildPartial(),
                    response -> {
                        if (response == null || !response.hasSubscribeDataTrack()) {
                            throw new LiveKitException(
                                    "SubscribeDataTrackResponse was missing from FFI response");
                        }
                        return response.getSubscribeDataTrack().getStream().getHandle().getId();
                    },
                    handler::onEvent,
                    handler::onTerminalFailure));
        } catch (RuntimeException | Error e) {
            throw e;
        }
        long handleId = opened.handleId();
        FfiHandle adopted;
        try {
            adopted = runtime.adoptHandle(handleId);
        } catch (RuntimeException | Error e) {
            closeQuietly(opened.registration());
            runtime.dropHandle(handleId);
            throw e;
        }
        DataTrackStream stream;
        try {
            stream = new DataTrackStream(
                    room, runtime, adopted, opened.registration(), queue, handler);
        } catch (RuntimeException | Error e) {
            closeQuietly(opened.registration());
            adopted.close();
            throw e;
        }
        stream.registerRoomResource();
        if (queue.isTerminal()) {
            stream.terminateFromTerminalQueue();
        } else {
            stream.requestNextFrame();
        }
        return stream;
    }

    private void registerRoomResource() {
        try {
            AutoCloseable handle = RoomInternals.stateAccess(room).registerResource(this);
            this.roomResourceRegistration = handle;
            if (closed.get()) {
                closeQuietly(handle);
            }
        } catch (RuntimeException e) {
            LOGGER.debug("DataTrackStream not registered with room resource registry: {}",
                    e.getMessage());
        }
    }

    // ------------------------------------------------------------------
    // Pull API
    // ------------------------------------------------------------------

    /** Blocks until the next frame arrives or the stream ends. */
    public Optional<DataTrackFrame> nextFrame() {
        try {
            return Optional.ofNullable(queue.take());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveKitException("Interrupted while waiting for data track frame", e);
        } catch (LiveKitException e) {
            throw unwrapTerminalFailure(e);
        }
    }

    /** Alias for {@link #pollFrame(Duration)}. */
    public Optional<DataTrackFrame> nextFrame(Duration timeout) {
        return pollFrame(timeout);
    }

    /**
     * Waits up to {@code timeout} for the next frame. Returns empty on timeout
     * or clean EOS; throws {@link SubscribeDataTrackException} on terminal
     * subscription error.
     */
    public Optional<DataTrackFrame> pollFrame(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        try {
            return Optional.ofNullable(queue.poll(timeout));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveKitException("Interrupted while waiting for data track frame", e);
        } catch (LiveKitException e) {
            throw unwrapTerminalFailure(e);
        }
    }

    /** True once EOS, terminal failure or local close occurred. */
    public boolean isEnded() {
        return closed.get() || queue.isTerminal();
    }

    @Override
    public Iterator<DataTrackFrame> iterator() {
        return new Iterator<>() {
            private DataTrackFrame next;
            private boolean prepared;
            private boolean finished;

            @Override
            public boolean hasNext() {
                prepare();
                return !finished;
            }

            @Override
            public DataTrackFrame next() {
                prepare();
                if (finished) {
                    throw new NoSuchElementException("DataTrackStream has ended");
                }
                prepared = false;
                DataTrackFrame current = next;
                next = null;
                return current;
            }

            private void prepare() {
                if (prepared || finished) {
                    return;
                }
                Optional<DataTrackFrame> item = nextFrame();
                if (item.isPresent()) {
                    next = item.get();
                    prepared = true;
                } else {
                    finished = true;
                }
            }
        };
    }

    // ------------------------------------------------------------------
    // Push API
    // ------------------------------------------------------------------

    /** Registers a callback invoked for each frame received on this stream. */
    public void onFrame(Consumer<DataTrackFrame> listener) {
        Objects.requireNonNull(listener, "listener");
        if (!isEnded()) {
            frameListeners.add(listener);
        }
    }

    private void notifyFrameListeners(DataTrackFrame frame) {
        if (closed.get()) {
            return;
        }
        for (Consumer<DataTrackFrame> listener : frameListeners) {
            try {
                listener.accept(frame);
            } catch (Throwable t) {
                LOGGER.warn("DataTrackStream frame listener failed", t);
            }
        }
    }

    // ------------------------------------------------------------------
    // Event handling and native pump
    // ------------------------------------------------------------------

    private void handleEvent(FfiEvent event) {
        if (event == null || !event.hasDataTrackStreamEvent() || closed.get()) {
            return;
        }
        DataTrackStreamEvent streamEvent = event.getDataTrackStreamEvent();
        switch (streamEvent.getDetailCase()) {
            case FRAME_RECEIVED -> handleFrame(streamEvent.getFrameReceived().getFrame());
            case EOS -> handleEos(streamEvent.getEos());
            default -> {
                // Unknown detail; ignore safely.
            }
        }
    }

    private void handleFrame(io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackFrame frame) {
        if (closed.get() || queue.isTerminal()) {
            return;
        }
        DataTrackFrame decoded = toFrame(frame);
        boolean accepted = queue.offer(decoded);
        synchronized (pumpLock) {
            readOutstanding = false;
        }
        if (accepted && !closed.get() && !queue.isTerminal()) {
            requestNextFrame();
        }
    }

    private void handleEos(DataTrackStreamEOS eos) {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        synchronized (pumpLock) {
            readOutstanding = false;
        }
        applyEos(eos, queue);
        releaseResources();
    }

    private void terminateFromTerminalQueue() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        synchronized (pumpLock) {
            readOutstanding = false;
        }
        releaseResources();
    }

    private void terminateWithError(Throwable error) {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        synchronized (pumpLock) {
            readOutstanding = false;
        }
        queue.fail(error);
        releaseResources();
    }

    private void requestNextFrame() {
        synchronized (pumpLock) {
            if (closed.get() || queue.isTerminal() || readOutstanding) {
                return;
            }
            readOutstanding = true;
        }
        FfiResponse response;
        try {
            response = handle.withBorrow(streamHandle -> runtime.sendRequest(
                    FfiRequest.newBuilder()
                            .setDataTrackStreamRead(DataTrackStreamReadRequest.newBuilder()
                                    .setStreamHandle(streamHandle)
                                    .buildPartial())
                            .buildPartial()));
        } catch (Throwable t) {
            if (!closed.get()) {
                terminateWithError(new SubscribeDataTrackException(
                        0, "Failed to read data track stream: " + t.getMessage(), t));
            }
            return;
        }
        if (response == null || !response.hasDataTrackStreamRead()) {
            if (!closed.get()) {
                terminateWithError(new SubscribeDataTrackException(
                        0, "DataTrackStreamReadResponse was missing from FFI response"));
            }
            return;
        }
        DataTrackStreamReadResponse read = response.getDataTrackStreamRead();
        if (read.hasEosEvent()) {
            handleEos(read.getEosEvent());
        }
    }

    private static DataTrackFrame toFrame(
            io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackFrame frame) {
        Long userTimestamp = frame.hasUserTimestamp() ? frame.getUserTimestamp() : null;
        return new DataTrackFrame(frame.getPayload().toByteArray(), userTimestamp);
    }

    private static void applyEos(DataTrackStreamEOS eos, MediaStreamQueue<DataTrackFrame> queue) {
        if (eos != null && eos.hasError()) {
            SubscribeDataTrackError error = eos.getError();
            queue.fail(new SubscribeDataTrackException(
                    error.getCode().getNumber(), error.getMessage()));
        } else {
            queue.complete();
        }
    }

    private void releaseResources() {
        if (!released.compareAndSet(false, true)) {
            return;
        }
        closeQuietly(registration);
        handle.close();
        closeQuietly(roomResourceRegistration);
    }

    private static SubscribeDataTrackException unwrapTerminalFailure(LiveKitException error) {
        if (error.getCause() instanceof SubscribeDataTrackException subscription) {
            return subscription;
        }
        return new SubscribeDataTrackException(0, error.getMessage(), error.getCause());
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close data track stream resource", t);
        }
    }

    /** Idempotently closes the subscription, its queue, registration and handle. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        synchronized (pumpLock) {
            readOutstanding = false;
        }
        queue.complete();
        releaseResources();
    }

    // ------------------------------------------------------------------
    // Early event handler
    // ------------------------------------------------------------------

    private static final class StreamHandler {

        private final MediaStreamQueue<DataTrackFrame> queue;
        private volatile DataTrackStream stream;

        private StreamHandler(MediaStreamQueue<DataTrackFrame> queue) {
            this.queue = queue;
        }

        private void bind(DataTrackStream stream) {
            this.stream = stream;
        }

        private void onEvent(FfiEvent event) {
            DataTrackStream current = stream;
            if (current != null) {
                current.handleEvent(event);
                return;
            }
            decodeEarly(event);
        }

        private void decodeEarly(FfiEvent event) {
            if (event == null || !event.hasDataTrackStreamEvent()) {
                return;
            }
            DataTrackStreamEvent streamEvent = event.getDataTrackStreamEvent();
            switch (streamEvent.getDetailCase()) {
                case FRAME_RECEIVED ->
                        queue.offer(toFrame(streamEvent.getFrameReceived().getFrame()));
                case EOS -> applyEos(streamEvent.getEos(), queue);
                default -> {
                    // Unknown detail; ignore safely.
                }
            }
        }

        private void onTerminalFailure(Throwable error) {
            DataTrackStream current = stream;
            if (current != null) {
                current.terminateWithError(error);
            } else {
                queue.fail(error);
            }
        }
    }

    // ------------------------------------------------------------------
    // Options
    // ------------------------------------------------------------------

    /** Immutable options for subscribing to a remote data track. */
    public static final class Options {

        private static final Options DEFAULTS = builder().build();

        private final Integer bufferSize;
        private final int capacity;

        private Options(Builder builder) {
            this.bufferSize = builder.bufferSize;
            this.capacity = builder.capacity;
        }

        public static Options defaults() {
            return DEFAULTS;
        }

        public static Builder builder() {
            return new Builder();
        }

        /** Native subscribe buffer size option, or {@code null} to use the native default. */
        public Integer bufferSize() {
            return bufferSize;
        }

        /** Java-side bounded queue capacity; {@code 0} means unbounded. */
        public int capacity() {
            return capacity;
        }

        public static final class Builder {

            private Integer bufferSize;
            private int capacity;

            private Builder() {
            }

            /**
             * Native buffer size option. Zero is clamped to one during request
             * serialization, matching the Python SDK.
             */
            public Builder bufferSize(int bufferSize) {
                if (bufferSize < 0) {
                    throw new IllegalArgumentException(
                            "bufferSize must be non-negative: " + bufferSize);
                }
                this.bufferSize = bufferSize;
                return this;
            }

            /** Java-side bounded queue capacity; {@code 0} means unbounded. */
            public Builder capacity(int capacity) {
                if (capacity < 0) {
                    throw new IllegalArgumentException(
                            "capacity must be non-negative: " + capacity);
                }
                this.capacity = capacity;
                return this;
            }

            public Options build() {
                return new Options(this);
            }
        }
    }
}
