/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.internal.audio.AudioInternals;
import io.github.kongweiguang.livekit.rtc.internal.proto.CreateAudioTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainProtoMapping;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;

/** A local audio track. */
public final class LocalAudioTrack extends LocalTrack {

    /** Internal SDK constructor; applications normally use {@link #createAudioTrack}. */
    public LocalAudioTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }

    /** Standalone constructor used by the source-backed factory before room attach. */
    LocalAudioTrack(FfiRuntime runtime, TrackSnapshot snapshot, long handleId) {
        super(runtime, snapshot, handleId);
    }

    /**
     * Creates a native local audio track backed by the given {@link AudioSource}.
     *
     * <p>The returned track is not attached to a room yet; publish it through a
     * connected {@code Room.localParticipant().publishTrack(track)}.
     */
    public static LocalAudioTrack createAudioTrack(String name, AudioSource source) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(source, "source");
        FfiRuntime runtime = AudioInternals.sourceRuntime(source);
        FfiResponse response = AudioInternals.withSourceHandle(
                source,
                sourceHandle -> runtime.sendRequest(FfiRequest.newBuilder()
                        .setCreateAudioTrack(CreateAudioTrackRequest.newBuilder()
                                .setName(name)
                                .setSourceHandle(sourceHandle)
                                .buildPartial())
                        .buildPartial()));
        if (response == null || !response.hasCreateAudioTrack()) {
            throw new LiveKitException("CreateAudioTrackResponse was missing from FFI response");
        }
        OwnedTrack ownedTrack = response.getCreateAudioTrack().getTrack();
        long handleId = ownedTrack.getHandle().getId();
        if (handleId == 0L) {
            throw new LiveKitException("CreateAudioTrackResponse did not include a valid handle");
        }
        TrackSnapshot snapshot = DomainProtoMapping.trackSnapshot(ownedTrack.getInfo());
        try {
            return new LocalAudioTrack(runtime, snapshot, handleId);
        } catch (RuntimeException | Error e) {
            runtime.dropHandle(handleId);
            throw e;
        }
    }
}
