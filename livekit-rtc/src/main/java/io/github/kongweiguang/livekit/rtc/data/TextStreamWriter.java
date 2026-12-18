/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.data.StreamWriterSerialization;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterCloseCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterCloseRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterWriteCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterWriteRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Outgoing incremental text data stream writer.
 *
 * <p>Writes are serialized on a private cancellation-independent chain;
 * callers receive shielded futures so cancelling a write or queued close can
 * never break ordering or skip native close. Native write submission holds the
 * writer handle borrow across request submission, and close consumes the owned
 * handle transactionally via Wave 1's {@code sendConsumingAsyncRequest}.
 */
public final class TextStreamWriter implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(TextStreamWriter.class);

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final StreamWriterSerialization serial;
    private volatile TextStreamInfo info;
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
        this.serial = new StreamWriterSerialization(runtime);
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
     * Queues one text chunk write. The returned future is a shielded copy of
     * this write's completion and can be cancelled without interrupting the
     * serialization chain.
     */
    public CompletableFuture<Void> write(String chunk) {
        Objects.requireNonNull(chunk, "chunk");
        return serial.write(() -> sendWrite(chunk));
    }

    /** Closes the stream with no reason or trailer attributes. Idempotent: repeat calls share close state. */
    public CompletableFuture<Void> closeAsync() {
        return closeAsync("", Map.of());
    }

    /** Closes the stream with an optional reason and no trailer attributes. */
    public CompletableFuture<Void> closeAsync(String reason) {
        return closeAsync(reason, Map.of());
    }

    /**
     * Closes the stream with final trailer attributes and no reason.
     *
     * <p>Trailer attributes carry metadata finalized at end-of-stream, such as
     * {@code lk.transcription_final} for a completed streaming transcription.
     * The map is defensively copied; {@code null} and empty maps mean no
     * attributes, while null keys or values are rejected.
     *
     * @param attributes final trailer attributes, or {@code null} for none
     * @return a future sharing the idempotent close result
     */
    public CompletableFuture<Void> closeAsync(Map<String, String> attributes) {
        return closeAsync("", attributes);
    }

    /**
     * Closes the stream with an optional reason and final trailer attributes.
     *
     * <p>The attributes are captured when this call is made, so later caller
     * mutations or repeat close calls cannot change the native trailer. See
     * {@link #closeAsync(Map)} for why trailer attributes are useful.
     *
     * @param reason optional reason sent in the trailer
     * @param attributes final trailer attributes, or {@code null} for none
     * @return a future sharing the idempotent close result
     */
    public CompletableFuture<Void> closeAsync(
            String reason, Map<String, String> attributes) {
        Map<String, String> trailerAttributes = copyTrailerAttributes(attributes);
        return serial.closeAsync(reason,
                effectiveReason -> sendClose(effectiveReason, trailerAttributes));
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
        try {
            return handle.withBorrow(handleId -> runtime.sendAsyncRequest(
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
                    event -> { }));
        } catch (IllegalStateException e) {
            return CompletableFuture.failedFuture(
                    new StreamException("Text stream handle is closed", e));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new StreamException("Failed to write text stream chunk", t));
        }
    }

    /** Sends the winning close payload captured by the serialization chain. */
    private CompletableFuture<Void> sendClose(
            String reason, Map<String, String> attributes) {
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
                        builder.putAllAttributes(attributes);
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

    /** Snapshots and validates attributes before the serialization state can change. */
    private static Map<String, String> copyTrailerAttributes(Map<String, String> attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return Map.of();
        }
        Map<String, String> copy = new LinkedHashMap<>();
        attributes.forEach((key, value) -> {
            Objects.requireNonNull(key, "attributes must not contain null keys");
            Objects.requireNonNull(value, "attributes must not contain null values");
            copy.put(key, value);
        });
        return Collections.unmodifiableMap(copy);
    }

    private void onRoomClosed() {
        serial.markClosed();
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
