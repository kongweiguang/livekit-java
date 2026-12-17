/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import com.google.protobuf.ByteString;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackIsPublishedRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackTryPushRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackUnpublishRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Data track published by the local participant.
 *
 * <p>Owns the native handle returned by {@code publish_data_track}; dropping
 * the handle releases the track. Pushing a frame issues a synchronous
 * {@code local_data_track_try_push} request and surfaces native failures as
 * {@link PushFrameException}.
 */
public final class LocalDataTrack implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(LocalDataTrack.class);

    private final Room room;
    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final DataTrackInfo info;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AutoCloseable roomResourceRegistration;

    /** Internal SDK constructor; obtain instances from {@code LocalParticipant}. */
    public LocalDataTrack(Room room, long handleId, DataTrackInfo info) {
        this.room = Objects.requireNonNull(room, "room");
        this.runtime = RoomInternals.runtime(room);
        this.handle = RoomInternals.adoptHandle(room, handleId);
        this.info = Objects.requireNonNull(info, "info");
        AutoCloseable registration;
        try {
            registration = RoomInternals.stateAccess(room).registerResource(this);
        } catch (RuntimeException e) {
            LOGGER.debug("Local data track not registered with room resources: {}",
                    e.getMessage());
            registration = null;
        }
        this.roomResourceRegistration = registration;
    }

    /** Track metadata (SID, name, E2EE flag). */
    public DataTrackInfo info() {
        return info;
    }

    /** Queries whether the track is still published on the room. */
    public boolean isPublished() {
        if (closed.get()) {
            return false;
        }
        FfiResponse response = handle.withBorrow(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setLocalDataTrackIsPublished(LocalDataTrackIsPublishedRequest
                                .newBuilder()
                                .setTrackHandle(handleId)
                                .buildPartial())
                        .buildPartial()));
        if (response == null || !response.hasLocalDataTrackIsPublished()) {
            throw new LiveKitException(
                    "LocalDataTrackIsPublishedResponse was missing from FFI response");
        }
        return response.getLocalDataTrackIsPublished().getIsPublished();
    }

    /**
     * Attempts to push one frame to subscribers of this data track.
     *
     * @throws PushFrameException when the native layer rejects the push
     */
    public void tryPush(DataTrackFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (closed.get()) {
            throw new PushFrameException("Local data track is closed");
        }
        io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackFrame.Builder protoFrame =
                io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackFrame.newBuilder()
                        .setPayload(ByteString.copyFrom(frame.payload()));
        if (frame.userTimestamp() != null) {
            protoFrame.setUserTimestamp(frame.userTimestamp());
        }
        io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackFrame builtProtoFrame =
                protoFrame.buildPartial();
        FfiResponse response;
        try {
            response = handle.withBorrow(handleId -> runtime.sendRequest(
                    FfiRequest.newBuilder()
                            .setLocalDataTrackTryPush(LocalDataTrackTryPushRequest.newBuilder()
                                    .setTrackHandle(handleId)
                                    .setFrame(builtProtoFrame)
                                    .buildPartial())
                            .buildPartial()));
        } catch (PushFrameException e) {
            throw e;
        } catch (Throwable t) {
            throw new PushFrameException(0, "Failed to push data track frame: " + t.getMessage(), t);
        }
        if (response == null || !response.hasLocalDataTrackTryPush()) {
            throw new PushFrameException(
                    "LocalDataTrackTryPushResponse was missing from FFI response");
        }
        io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackTryPushResponse result =
                response.getLocalDataTrackTryPush();
        if (result.hasError()) {
            var error = result.getError();
            throw new PushFrameException(
                    error.getCode().getNumber(),
                    error.getMessage());
        }
    }

    /** Unpublishes this data track from the room. */
    public void unpublish() {
        if (closed.get()) {
            return;
        }
        FfiResponse response = handle.withBorrow(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setLocalDataTrackUnpublish(LocalDataTrackUnpublishRequest.newBuilder()
                                .setTrackHandle(handleId)
                                .buildPartial())
                        .buildPartial()));
        if (response == null || !response.hasLocalDataTrackUnpublish()) {
            throw new LiveKitException(
                    "LocalDataTrackUnpublishResponse was missing from FFI response");
        }
    }

    /** Idempotently unregisters from the room and releases the native data track handle. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            AutoCloseable registration = roomResourceRegistration;
            if (registration != null) {
                try {
                    registration.close();
                } catch (Throwable t) {
                    LOGGER.warn("Failed to unregister local data track", t);
                }
            }
            handle.close();
        }
    }

    @Override
    public String toString() {
        return "LocalDataTrack{info=" + info + '}';
    }
}
