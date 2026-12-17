/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterCloseCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterCloseRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterWriteCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterWriteRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Outgoing incremental text data stream writer.
 *
 * <p>Writes are serialized in call order and each returns its own completion
 * future. {@link #closeAsync()} waits for in-flight writes before sending the
 * native close request, which consumes the owned writer handle via Rust's
 * {@code take_handle()}; the handle is marked consumed atomically before the
 * close request is sent so cleanup can never double-drop it.
 */
public final class TextStreamWriter implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(TextStreamWriter.class);

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private volatile TextStreamInfo info;
    private final Object writeLock = new Object();
    private CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);
    private CompletableFuture<Void> closeFuture;
    private boolean closing;
    private boolean closed;
    private volatile AutoCloseable roomResourceRegistration;

    /**
     * Internal SDK constructor used after the native stream-open callback
     * returns an owned writer handle.
     */
    public TextStreamWriter(Room room, TextStreamInfo info, long handleId) {
        Objects.requireNonNull(room, "room");
        this.info = Objects.requireNonNull(info, "info");
        if (handleId == 0L) {
            throw new IllegalArgumentException("writer handle id must be non-zero");
        }
        this.runtime = RoomInternals.runtime(room);
        this.handle = runtime.adoptHandle(handleId);
        try {
            this.roomResourceRegistration = RoomInternals.stateAccess(room)
                    .registerResource(this::onRoomClosed);
        } catch (RuntimeException | Error e) {
            handle.close();
            throw e;
        }
    }

    /** Stream header metadata returned by the native open callback. */
    public TextStreamInfo info() {
        return info;
    }

    /**
     * Queues one text chunk write. The returned future completes when the
     * native write callback acknowledges this chunk.
     */
    public CompletableFuture<Void> write(String chunk) {
        Objects.requireNonNull(chunk, "chunk");
        CompletableFuture<Void> result;
        synchronized (writeLock) {
            if (closing || closed) {
                return CompletableFuture.failedFuture(
                        new StreamException("Cannot write after stream is closed"));
            }
            CompletableFuture<Void> previous = tail;
            result = previous.handle((ignored, error) -> null)
                    .thenCompose(ignored -> sendWrite(chunk));
            tail = result.handle((ignored, error) -> null);
        }
        return result;
    }

    /** Closes the stream with no reason. Idempotent: repeat calls share the close future. */
    public CompletableFuture<Void> closeAsync() {
        return closeAsync("");
    }

    /** Closes the stream with an optional reason sent in the trailer. */
    public CompletableFuture<Void> closeAsync(String reason) {
        String effectiveReason = reason == null ? "" : reason;
        synchronized (writeLock) {
            if (closeFuture != null) {
                return closeFuture;
            }
            if (closed) {
                closeFuture = CompletableFuture.failedFuture(
                        new StreamException("Stream is closed"));
                return closeFuture;
            }
            closing = true;
            CompletableFuture<Void> previous = tail;
            CompletableFuture<Void> result = previous.handle((ignored, error) -> null)
                    .thenCompose(ignored -> sendClose(effectiveReason));
            tail = result.handle((ignored, error) -> null);
            closeFuture = result;
            return result;
        }
    }

    /**
     * Idempotently initiates close without blocking. The native request is
     * submitted immediately when no writes remain in flight; use
     * {@link #closeAsync()} when a completion future is needed.
     */
    @Override
    public void close() {
        try {
            closeAsync().whenComplete((ignored, error) -> {
                if (error != null) {
                    LOGGER.debug("Text stream close completed with error", error);
                }
            });
        } catch (Throwable t) {
            LOGGER.debug("Text stream close failed", t);
        }
    }

    private CompletableFuture<Void> sendWrite(String chunk) {
        long handleId;
        try {
            handleId = handle.withBorrow(id -> id);
        } catch (IllegalStateException e) {
            return CompletableFuture.failedFuture(
                    new StreamException("Text stream handle is closed", e));
        }
        try {
            return runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setTextStreamWrite(TextStreamWriterWriteRequest.newBuilder()
                                    .setWriterHandle(handleId)
                                    .setText(chunk)
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.TEXT_STREAM_WRITER_WRITE,
                    response -> response.getTextStreamWrite().getAsyncId(),
                    event -> {
                        TextStreamWriterWriteCallback callback =
                                event.getTextStreamWriterWrite();
                        if (callback.hasError()) {
                            throw new StreamException(callback.getError().getDescription());
                        }
                        return null;
                    },
                    event -> { });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new StreamException("Failed to write text stream chunk", t));
        }
    }

    private CompletableFuture<Void> sendClose(String reason) {
        CompletableFuture<Void> future;
        try {
            future = runtime.sendConsumingAsyncRequest(
                    handle,
                    (asyncId, handleId) -> {
                        TextStreamWriterCloseRequest.Builder builder =
                                TextStreamWriterCloseRequest.newBuilder()
                                        .setWriterHandle(handleId)
                                        .setRequestAsyncId(asyncId);
                        if (reason != null && !reason.isEmpty()) {
                            builder.setReason(reason);
                        }
                        return FfiRequest.newBuilder()
                                .setTextStreamClose(builder.buildPartial())
                                .buildPartial();
                    },
                    FfiEvent.MessageCase.TEXT_STREAM_WRITER_CLOSE,
                    response -> response.getTextStreamClose().getAsyncId(),
                    event -> {
                        TextStreamWriterCloseCallback callback =
                                event.getTextStreamWriterClose();
                        if (callback.hasError()) {
                            throw new StreamException(callback.getError().getDescription());
                        }
                        return null;
                    },
                    event -> { });
        } catch (Throwable t) {
            future = CompletableFuture.failedFuture(
                    new StreamException("Failed to close text stream", t));
        }
        // Unregister only after the transactional submission boundary: closing
        // the resource registration invokes onRoomClosed(), which must not
        // close an OWNED handle before sendConsumingAsyncRequest consumes it.
        closeRoomResourceRegistration();
        future.whenComplete((ignored, error) -> {
            // Pre-submission rejection leaves the handle OWNED; release it
            // explicitly once the stream can never be closed natively.
            if (error != null && handle.isOwned()) {
                handle.close();
            }
        });
        return future;
    }

    private void onRoomClosed() {
        synchronized (writeLock) {
            if (closed) {
                return;
            }
            closed = true;
        }
        // Drops only when still OWNED: a close request that already consumed
        // the handle leaves close() as the atomically winning terminal state.
        handle.close();
    }

    private void closeRoomResourceRegistration() {
        AutoCloseable registration = roomResourceRegistration;
        roomResourceRegistration = null;
        if (registration == null) {
            return;
        }
        try {
            registration.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close text stream room resource registration", t);
        }
    }
}
