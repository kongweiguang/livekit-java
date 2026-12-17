/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderReadAllCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderReadAllRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderWriteToFileCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderWriteToFileRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.nio.file.Path;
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
 * Incoming byte data stream reader.
 *
 * <p>Supports incremental pull ({@link #nextChunk()}, {@link Iterable}),
 * whole-stream {@link #readAll()} and native streaming-to-file
 * {@link #writeToFile(Path, String)}. Exactly one of the three consumption
 * modes may issue a native request because each of those requests consumes the
 * owned reader handle through Rust's {@code take_handle()}; the handle is
 * marked consumed atomically under its borrow lock before any request is sent,
 * so {@link #close()} and the Cleaner can never double-drop it.
 */
public final class ByteStreamReader implements AutoCloseable, Iterable<byte[]> {

    private static final Logger LOGGER = LoggerFactory.getLogger(ByteStreamReader.class);
    private static final String DISCONNECT_ERROR = "Disconnected while receiving";
    private static final Signal CLOSED_SIGNAL = new Signal(null, null, true);

    private enum Mode {
        NONE,
        INCREMENTAL,
        READ_ALL,
        WRITE_TO_FILE
    }

    private final Room room;
    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final long readerHandleId;
    private final AutoCloseable listenerRegistration;
    private volatile AutoCloseable roomResourceRegistration;
    private final BlockingQueue<Signal> queue = new LinkedBlockingQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object modeLock = new Object();
    private Mode mode = Mode.NONE;
    private volatile ByteStreamInfo info;
    private volatile StreamException disconnectError;

    /**
     * Internal SDK constructor used when a {@code byte_stream_opened} event is
     * dispatched. Prefer consuming the reader supplied to a
     * {@link ByteStreamHandler}.
     */
    public ByteStreamReader(Room room, ByteStreamInfo info, long handleId) {
        this.room = Objects.requireNonNull(room, "room");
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
                    () -> signalDisconnect());
        } catch (RuntimeException | Error e) {
            closeQuietly(listener);
            handle.close();
            throw e;
        }
    }

    /** Stream header metadata. */
    public ByteStreamInfo info() {
        return info;
    }

    /** True after EOS, error, local close or room disconnect. */
    public boolean isClosed() {
        return closed.get();
    }

    /**
     * Blocks until the next non-empty chunk arrives, returning {@code null} at
     * normal end-of-stream. Throws {@link StreamException} when the sender
     * aborts, the payload is oversized or the room disconnects mid-stream.
     */
    public byte[] nextChunk() {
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
            throw new StreamException("Interrupted while waiting for byte stream chunk", e);
        }
        return processSignal(signal);
    }

    /** Waits up to {@code timeout} for a chunk; empty on timeout or end-of-stream. */
    public Optional<byte[]> pollChunk(java.time.Duration timeout) {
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
            throw new StreamException("Interrupted while waiting for byte stream chunk", e);
        }
    }

    /**
     * Reads the entire stream using the native {@code read_all} request. This
     * consumes the reader handle and cannot be combined with incremental
     * iteration or {@link #writeToFile(Path, String)}.
     */
    public CompletableFuture<byte[]> readAll() {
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
        CompletableFuture<byte[]> future;
        try {
            future = runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setByteReadAll(ByteStreamReaderReadAllRequest.newBuilder()
                                    .setReaderHandle(handleId)
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.BYTE_STREAM_READER_READ_ALL,
                    response -> response.getByteReadAll().getAsyncId(),
                    event -> {
                        ByteStreamReaderReadAllCallback callback =
                                event.getByteStreamReaderReadAll();
                        if (callback.hasError()) {
                            throw new StreamException(callback.getError().getDescription());
                        }
                        return callback.getContent().toByteArray();
                    },
                    event -> { });
        } catch (Throwable t) {
            future = CompletableFuture.failedFuture(t);
        }
        future.whenComplete((ignored, error) -> close());
        return future;
    }

    /**
     * Streams the incoming bytes directly to disk using the native
     * {@code write_to_file} request. This consumes the reader handle and cannot
     * be combined with the other consumption modes.
     *
     * @param directory destination directory, or {@code null} for the system temp dir
     * @param nameOverride optional filename override, or {@code null} to infer
     */
    public CompletableFuture<Path> writeToFile(Path directory, String nameOverride) {
        long handleId;
        try {
            synchronized (modeLock) {
                if (mode != Mode.NONE) {
                    return CompletableFuture.failedFuture(
                            new StreamException("Reader is already being consumed"));
                }
                handleId = consumeNativeHandle();
                mode = Mode.WRITE_TO_FILE;
            }
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
        CompletableFuture<Path> future;
        try {
            future = runtime.sendAsyncRequest(
                    asyncId -> {
                        ByteStreamReaderWriteToFileRequest.Builder builder =
                                ByteStreamReaderWriteToFileRequest.newBuilder()
                                        .setReaderHandle(handleId)
                                        .setRequestAsyncId(asyncId);
                        if (directory != null) {
                            builder.setDirectory(directory.toString());
                        }
                        if (nameOverride != null && !nameOverride.isEmpty()) {
                            builder.setNameOverride(nameOverride);
                        }
                        return FfiRequest.newBuilder()
                                .setByteWriteToFile(builder.buildPartial())
                                .buildPartial();
                    },
                    FfiEvent.MessageCase.BYTE_STREAM_READER_WRITE_TO_FILE,
                    response -> response.getByteWriteToFile().getAsyncId(),
                    event -> {
                        ByteStreamReaderWriteToFileCallback callback =
                                event.getByteStreamReaderWriteToFile();
                        if (callback.hasError()) {
                            throw new StreamException(callback.getError().getDescription());
                        }
                        if (!callback.hasFilePath()) {
                            throw new StreamException(
                                    "writeToFile callback did not include a file path");
                        }
                        return Path.of(callback.getFilePath());
                    },
                    event -> { });
        } catch (Throwable t) {
            future = CompletableFuture.failedFuture(t);
        }
        future.whenComplete((ignored, error) -> close());
        return future;
    }

    @Override
    public Iterator<byte[]> iterator() {
        return new Iterator<>() {
            private byte[] next;
            private boolean prepared;
            private boolean finished;

            @Override
            public boolean hasNext() {
                prepare();
                return !finished;
            }

            @Override
            public byte[] next() {
                prepare();
                if (finished) {
                    throw new NoSuchElementException("ByteStreamReader has ended");
                }
                prepared = false;
                byte[] current = next;
                next = null;
                return current;
            }

            private void prepare() {
                if (prepared || finished) {
                    return;
                }
                byte[] chunk = nextChunk();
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
                        .setByteReadIncremental(
                                io.github.kongweiguang.livekit.rtc.internal.proto
                                        .ByteStreamReaderReadIncrementalRequest.newBuilder()
                                        .setReaderHandle(handleId)
                                        .buildPartial())
                        .buildPartial());
            } catch (RuntimeException | Error e) {
                throw new StreamException("Failed to start incremental byte stream read", e);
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

    private byte[] processSignal(Signal signal) {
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
        if (event == null || !event.hasByteStreamReaderEvent()) {
            return;
        }
        ByteStreamReaderEvent readerEvent = event.getByteStreamReaderEvent();
        if (readerEvent.getReaderHandle() != readerHandleId) {
            return;
        }
        if (readerEvent.hasChunkReceived()) {
            byte[] content = readerEvent.getChunkReceived().getContent().toByteArray();
            if (content.length > 0) {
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
            LOGGER.warn("Failed to close byte stream reader resource", t);
        }
    }

    private record Signal(byte[] chunk, StreamException error, boolean terminal) {
    }
}
