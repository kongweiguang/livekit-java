/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.CreateVideoTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainProtoMapping;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoInternals;
import io.github.kongweiguang.livekit.rtc.video.EncodedVideoSource;
import io.github.kongweiguang.livekit.rtc.video.VideoSource;
import java.util.Objects;

/** A local video track. */
public final class LocalVideoTrack extends LocalTrack {

    /** Internal SDK constructor; applications normally use {@link #createVideoTrack}. */
    public LocalVideoTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }

    /** Standalone constructor used by the source-backed factories before room attach. */
    LocalVideoTrack(FfiRuntime runtime, TrackSnapshot snapshot, long handleId) {
        super(runtime, snapshot, handleId);
    }

    /**
     * Creates a native local video track backed by the given {@link VideoSource}.
     *
     * <p>The returned track is not attached to a room yet; publish it through a
     * connected {@code Room.localParticipant().publishTrack(track)}.
     */
    public static LocalVideoTrack createVideoTrack(String name, VideoSource source) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(source, "source");
        FfiRuntime runtime = VideoInternals.sourceRuntime(source);
        FfiResponse response = VideoInternals.withSourceHandle(
                source,
                sourceHandle -> runtime.sendRequest(FfiRequest.newBuilder()
                        .setCreateVideoTrack(CreateVideoTrackRequest.newBuilder()
                                .setName(name)
                                .setSourceHandle(sourceHandle)
                                .buildPartial())
                        .buildPartial()));
        return adoptCreated(runtime, response);
    }

    /**
     * Creates a native local video track backed by the given
     * {@link EncodedVideoSource}. Publish it with a matching
     * {@link TrackPublishOptions#videoCodec()} and
     * {@link VideoEncoderBackend#PRE_ENCODED} encoder backend and with simulcast
     * disabled.
     */
    public static LocalVideoTrack createVideoTrack(String name, EncodedVideoSource source) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(source, "source");
        FfiRuntime runtime = VideoInternals.encodedSourceRuntime(source);
        FfiResponse response = VideoInternals.withEncodedSourceHandle(
                source,
                sourceHandle -> runtime.sendRequest(FfiRequest.newBuilder()
                        .setCreateVideoTrack(CreateVideoTrackRequest.newBuilder()
                                .setName(name)
                                .setSourceHandle(sourceHandle)
                                .buildPartial())
                        .buildPartial()));
        return adoptCreated(runtime, response);
    }

    private static LocalVideoTrack adoptCreated(FfiRuntime runtime, FfiResponse response) {
        if (response == null
                || response.getMessageCase() != FfiResponse.MessageCase.CREATE_VIDEO_TRACK) {
            throw new LiveKitException("CreateVideoTrackResponse was missing from FFI response");
        }
        OwnedTrack ownedTrack = response.getCreateVideoTrack().getTrack();
        long handleId = ownedTrack.getHandle().getId();
        if (handleId == 0L) {
            throw new LiveKitException(
                    "CreateVideoTrackResponse did not include a valid handle");
        }
        TrackSnapshot snapshot = DomainProtoMapping.trackSnapshot(ownedTrack.getInfo());
        try {
            return new LocalVideoTrack(runtime, snapshot, handleId);
        } catch (RuntimeException | Error e) {
            runtime.dropHandle(handleId);
            throw e;
        }
    }
}
