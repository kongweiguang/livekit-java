/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackSubscribeOptions;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RemoteDataTrackIsPublishedRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RemoteDataTrackPipelineOptions;
import io.github.kongweiguang.livekit.rtc.internal.proto.RemoteDataTrackSetPipelineOptionsRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SubscribeDataTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Data track published by a remote participant.
 *
 * <p>Owns the native handle delivered by {@code data_track_published} events.
 * The room closes this track when the publisher unpublishes it or the session
 * tears down.
 */
public final class RemoteDataTrack implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(RemoteDataTrack.class);

    private final Room room;
    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final DataTrackInfo info;
    private final String publisherIdentity;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AutoCloseable roomResourceRegistration;

    /** Internal SDK constructor; obtain instances from room events. */
    public RemoteDataTrack(
            Room room, long handleId, DataTrackInfo info, String publisherIdentity) {
        this.room = Objects.requireNonNull(room, "room");
        this.runtime = RoomInternals.runtime(room);
        this.handle = RoomInternals.adoptHandle(room, handleId);
        this.info = Objects.requireNonNull(info, "info");
        this.publisherIdentity =
                publisherIdentity == null ? "" : publisherIdentity;
        AutoCloseable registration;
        try {
            registration = RoomInternals.stateAccess(room).registerResource(this);
        } catch (RuntimeException e) {
            LOGGER.debug("Remote data track not registered with room resources: {}",
                    e.getMessage());
            registration = null;
        }
        this.roomResourceRegistration = registration;
    }

    public DataTrackInfo info() {
        return info;
    }

    public String publisherIdentity() {
        return publisherIdentity;
    }

    /** Queries whether the track is still published on the room. */
    public boolean isPublished() {
        if (closed.get()) {
            return false;
        }
        FfiResponse response = handle.withBorrow(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setRemoteDataTrackIsPublished(RemoteDataTrackIsPublishedRequest
                                .newBuilder()
                                .setTrackHandle(handleId)
                                .buildPartial())
                        .buildPartial()));
        if (response == null || !response.hasRemoteDataTrackIsPublished()) {
            throw new LiveKitException(
                    "RemoteDataTrackIsPublishedResponse was missing from FFI response");
        }
        return response.getRemoteDataTrackIsPublished().getIsPublished();
    }

    /** Subscribes to this data track using default stream options. */
    public DataTrackStream subscribe() {
        return subscribe(DataTrackStream.Options.defaults());
    }

    /** Subscribes to this data track with explicit stream options. */
    public DataTrackStream subscribe(DataTrackStream.Options options) {
        if (closed.get()) {
            throw new LiveKitException("Remote data track is closed");
        }
        DataTrackStream.Options effective =
                options == null ? DataTrackStream.Options.defaults() : options;
        return DataTrackStream.open(room, this, effective);
    }

    /**
     * Configures pipeline options for incoming packets of this remote track.
     *
     * @param maxPartialFrames maximum concurrent partial frames; zero is
     *     clamped to one, {@code null} keeps the current native value
     */
    public void setPipelineOptions(Integer maxPartialFrames) {
        if (closed.get()) {
            throw new LiveKitException("Remote data track is closed");
        }
        RemoteDataTrackPipelineOptions.Builder options =
                RemoteDataTrackPipelineOptions.newBuilder();
        if (maxPartialFrames != null) {
            if (maxPartialFrames < 0) {
                throw new IllegalArgumentException(
                        "maxPartialFrames must be non-negative: " + maxPartialFrames);
            }
            options.setMaxPartialFrames(Math.max(1, maxPartialFrames));
        }
        RemoteDataTrackPipelineOptions builtOptions = options.buildPartial();
        FfiResponse response = handle.withBorrow(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setRemoteDataTrackSetPipelineOptions(
                                RemoteDataTrackSetPipelineOptionsRequest.newBuilder()
                                        .setTrackHandle(handleId)
                                        .setOptions(builtOptions)
                                        .buildPartial())
                        .buildPartial()));
        if (response == null || !response.hasRemoteDataTrackSetPipelineOptions()) {
            throw new LiveKitException(
                    "RemoteDataTrackSetPipelineOptionsResponse was missing from FFI response");
        }
    }

    /** Internal SDK plumbing: borrows the native track handle. */
    <T> T withNativeHandle(java.util.function.LongFunction<T> action) {
        return handle.withBorrow(Objects.requireNonNull(action, "action"));
    }

    /** Internal SDK plumbing: builds the native subscribe request payload. */
    static SubscribeDataTrackRequest subscribeRequest(
            long trackHandle, DataTrackStream.Options options) {
        DataTrackSubscribeOptions.Builder subscribeOptions =
                DataTrackSubscribeOptions.newBuilder();
        if (options.bufferSize() != null) {
            subscribeOptions.setBufferSize(Math.max(1, options.bufferSize()));
        }
        return SubscribeDataTrackRequest.newBuilder()
                .setTrackHandle(trackHandle)
                .setOptions(subscribeOptions.buildPartial())
                .buildPartial();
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
                    LOGGER.warn("Failed to unregister remote data track", t);
                }
            }
            handle.close();
        }
    }

    @Override
    public String toString() {
        return "RemoteDataTrack{info=" + info
                + ", publisherIdentity=" + publisherIdentity
                + '}';
    }
}
