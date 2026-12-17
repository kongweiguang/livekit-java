/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderReadAllCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderReadAllRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderReadIncrementalRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Incoming text data stream reader.
 *
 * <p>Supports incremental pull ({@link #nextChunk()}, {@link Iterable}) and
 * whole-stream {@link #readAll()}. Both native request forms consume the owned
 * reader handle via Rust's {@code take_handle()}; the handle is transitioned to
 * CONSUMED atomically under its borrow lock before sending the request so a
 * concurrent {@link #close()} or the Cleaner never double-drops it.
 */
public final class TextStreamReader implements AutoCloseable, Iterable<String> {

    private static final Logger LOGGER = LoggerFactory.getLogger(TextStreamReader.class);
    private static final String DISCONNECT_ERROR = "Disconnected while receiving";
    private static final Signal CLOSED_SIGNAL = new Signal(null, null, true);

    private enum Mode {
        NONE,
        INCREMENTAL,
        READ_ALL
    }

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final long readerHandleId;
    private final AutoCloseable listenerRegistration;
    private volatile AutoCloseable roomResourceRegistration;
    private final BlockingQueue<Signal> queue = new LinkedBlockingQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object modeLock = new Object();
    private Mode mode = Mode.NONE;
    private volatile TextStreamInfo info;
    private volatile StreamException disconnectError;

    /**
     * Internal SDK constructor used when a {@code text_stream_opened} event is
     * dispatched. Prefer consuming the reader supplied to a
     * {@link TextStreamHandler}.
     */
    public TextStreamReader(Room room, TextStreamInfo info, long handleId) {
        Objects.requireNonNull(room, "room");
        this.info = Objects.requireNonNull(info, "info");
        if (handleId == 0L) {
            throw new IllegalArgumentException("reader handle id must be non-zero");
        }
        this.runtime = RoomInternals.runtime(room);
        this.readerHandleId = handleId;
        this.handle = runtime.adoptHandle(handleId);
        AutoCloseable listener = null;
        try {
            listener = runtime.registerReaderListener(handleId, this::onReaderEvent);
            this.listenerRegistration = listener;
            this.roomResourceRegistration = RoomInternals.stateAccess(room).registerResource(
                    this::signalDisconnect);
        } catch (RuntimeException | Error e) {
            closeQuietly(listener);
            handle.close();
            throw e;
        }
    }

    /** Stream header metadata (final trailer attributes are merged on EOS). */
    public TextStreamInfo info() {
        return info;
    }

    /** True after EOS, error, local close or room disconnect. */
    public boolean isClosed() {
        return closed.get();
    }

    /**
     * Blocks until the next non-empty text chunk arrives, returning {@code null}
     * at normal end-of-stream. Throws {@link StreamException} when the sender
     * aborts, the payload is oversized or the room disconnects mid-stream.
     */
    public String nextChunk() {
        Signal buffered = queue.poll();
        if (buffered != null) {
            return processSignal(buffered);
        }
        if (closed.get()) {
            rethrowDisconnectIfNeeded();
            return null;
        }
        if (!ensureIncrementalStarted()) {
            rethrowDisconnectIfNeeded();
            return null;
        }
        Signal signal;
        try {
            signal = queue.take();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StreamException("Interrupted while waiting for text stream chunk", e);
        }
        return processSignal(signal);
    }

    /** Waits up to {@code timeout} for a chunk; empty on timeout or end-of-stream. */
    public Optional<String> pollChunk(java.time.Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        Signal buffered = queue.poll();
        if (buffered != null) {
            return Optional.ofNullable(processSignal(buffered));
        }
        if (closed.get()) {
            rethrowDisconnectIfNeeded();
            return Optional.empty();
        }
        if (!ensureIncrementalStarted()) {
            rethrowDisconnectIfNeeded();
            return Optional.empty();
        }
        try {
            Signal signal = queue.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
            return Optional.ofNullable(signal == null ? null : processSignal(signal));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StreamException("Interrupted while waiting for text stream chunk", e);
        }
    }

    /**
     * Reads the entire stream using the native {@code read_all} request. This
     * consumes the reader handle and cannot be combined with incremental
     * iteration.
     */
    public CompletableFuture<String> readAll() {
        long handleId;
        try {
            synchronized (modeLock) {
                if (mode != Mode.NONE) {
                    return CompletableFuture.failedFuture(
                            new StreamException("Reader is already being consumed"));
                }
                handleId = consumeNativeHandle();
                mode = Mode.READ_ALL;
            }
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
        CompletableFuture<String> future;
        try {
            future = runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setTextReadAll(TextStreamReaderReadAllRequest.newBuilder()
                                    .setReaderHandle(handleId)
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.TEXT_STREAM_READER_READ_ALL,
                    response -> response.getTextReadAll().getAsyncId(),
                    event -> {
                        TextStreamReaderReadAllCallback callback =
                                event.getTextStreamReaderReadAll();
                        if (callback.hasError()) {
                            throw new StreamException(callback.getError().getDescription());
                        }
                        return callback.getContent();
                    },
                    event -> { });
        } catch (Throwable t) {
            future = CompletableFuture.failedFuture(t);
        }
        future.whenComplete((ignored, error) -> close());
        return future;
    }

    @Override
    public Iterator<String> iterator() {
        return new Iterator<>() {
            private String next;
            private boolean prepared;
            private boolean finished;

            @Override
            public boolean hasNext() {
                prepare();
                return !finished;
            }

            @Override
            public String next() {
                prepare();
                if (finished) {
                    throw new NoSuchElementException("TextStreamReader has ended");
                }
                prepared = false;
                String current = next;
                next = null;
                return current;
            }

            private void prepare() {
                if (prepared || finished) {
                    return;
                }
                String chunk = nextChunk();
                if (chunk == null) {
                    finished = true;
                } else {
                    next = chunk;
                    prepared = true;
                }
            }
        };
    }

    /**
     * Idempotently closes the reader: unsubscribes events, wakes pending reads
     * and drops the native handle only if it was never consumed by a read
     * request.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        cleanupAfterClose();
        queue.offer(CLOSED_SIGNAL);
    }

    private void signalDisconnect() {
        if (closed.get()) {
            return;
        }
        disconnectError = new StreamException(DISCONNECT_ERROR);
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        cleanupAfterClose();
        queue.offer(new Signal(null, disconnectError, true));
    }

    private void cleanupAfterClose() {
        closeQuietly(listenerRegistration);
        AutoCloseable resourceRegistration = roomResourceRegistration;
        roomResourceRegistration = null;
        closeQuietly(resourceRegistration);
        handle.close();
    }

    private void rethrowDisconnectIfNeeded() {
        StreamException error = disconnectError;
        if (error != null) {
            throw error;
        }
    }

    private boolean ensureIncrementalStarted() {
        long handleId;
        synchronized (modeLock) {
            if (mode == Mode.INCREMENTAL) {
                return true;
            }
            if (mode != Mode.NONE) {
                throw new StreamException("Reader is already being consumed");
            }
            if (closed.get()) {
                return false;
            }
            handleId = consumeNativeHandle();
            try {
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setTextReadIncremental(
                                TextStreamReaderReadIncrementalRequest.newBuilder()
                                        .setReaderHandle(handleId)
                                        .buildPartial())
                        .buildPartial());
            } catch (RuntimeException | Error e) {
                throw new StreamException("Failed to start incremental text stream read", e);
            }
            mode = Mode.INCREMENTAL;
            return true;
        }
    }

    /**
     * Atomically consumes the owned handle under its borrow lock. This mirrors
     * the Rust {@code take_handle()} ownership transfer in the read requests:
     * if a concurrent close already moved the handle to CLOSED the transfer
     * fails and no request is sent; once CONSUMED, close/Cleaner suppress drops.
     */
    private long consumeNativeHandle() {
        try {
            return handle.withBorrow(id -> {
                if (!handle.markConsumed()) {
                    throw new IllegalStateException("Reader handle is no longer owned");
                }
                return id;
            });
        } catch (IllegalStateException e) {
            throw new StreamException("Reader is closed", e);
        }
    }

    private String processSignal(Signal signal) {
        if (signal.chunk != null) {
            return signal.chunk;
        }
        if (signal.terminal) {
            closeAfterTerminal();
        }
        if (signal.error != null) {
            throw signal.error;
        }
        return null;
    }

    private void closeAfterTerminal() {
        if (closed.compareAndSet(false, true)) {
            cleanupAfterClose();
        }
    }

    private void onReaderEvent(FfiEvent event) {
        if (event == null || !event.hasTextStreamReaderEvent()) {
            return;
        }
        TextStreamReaderEvent readerEvent = event.getTextStreamReaderEvent();
        if (readerEvent.getReaderHandle() != readerHandleId) {
            return;
        }
        if (readerEvent.hasChunkReceived()) {
            String content = readerEvent.getChunkReceived().getContent();
            if (!content.isEmpty()) {
                queue.offer(new Signal(content, null, false));
            }
        } else if (readerEvent.hasEos()) {
            var eos = readerEvent.getEos();
            info = info.withAttributes(eos.getAttributesMap());
            StreamException error = eos.hasError()
                    ? new StreamException(eos.getError().getDescription())
                    : null;
            closeQuietly(listenerRegistration);
            queue.offer(new Signal(null, error, true));
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close text stream reader resource", t);
        }
    }

    private record Signal(String chunk, StreamException error, boolean terminal) {
    }
}
