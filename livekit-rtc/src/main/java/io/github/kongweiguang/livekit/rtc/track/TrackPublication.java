/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.List;
import java.util.Objects;
import java.util.function.LongFunction;

/**
 * Base metadata view for a local or remote track publication.
 *
 * <p>A publication owns its native FFI handle until it is unpublished, its
 * participant disconnects, or the room session closes. Mutable fields are
 * updated on the room serial lane and read through volatile references.
 */
public abstract class TrackPublication {

    static {
        DomainInternals.registerPublicationAccess(new DomainInternals.TrackPublicationAccess() {
            @Override
            public FfiRuntime runtime(TrackPublication publication) {
                return publication.runtime;
            }

            @Override
            public <T> T withNativeHandle(
                    TrackPublication publication, LongFunction<T> action) {
                return publication.handle.withBorrow(action);
            }

            @Override
            public void closeNativeHandle(TrackPublication publication) {
                publication.handle.close();
            }

            @Override
            public void updateMuted(TrackPublication publication, boolean muted) {
                publication.muted = muted;
            }

            @Override
            public void updateTrack(TrackPublication publication, Track track) {
                publication.track = track;
            }

            @Override
            public void clearTrack(TrackPublication publication) {
                publication.track = null;
            }

            @Override
            public void applyInfo(
                    TrackPublication publication, TrackPublicationSnapshot snapshot) {
                Objects.requireNonNull(snapshot, "snapshot");
                publication.sid = snapshot.sid();
                publication.name = snapshot.name();
                publication.kind = snapshot.kind();
                publication.source = snapshot.source();
                publication.simulcasted = snapshot.simulcasted();
                publication.width = snapshot.width();
                publication.height = snapshot.height();
                publication.mimeType = snapshot.mimeType();
                publication.muted = snapshot.muted();
                publication.encryptionType = snapshot.encryptionType();
                publication.audioFeatures = snapshot.audioFeatures();
                publication.frameMetadataFeatures = snapshot.frameMetadataFeatures();
            }
        });
    }

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private volatile String sid;
    private volatile String name;
    private volatile TrackKind kind;
    private volatile TrackSource source;
    private volatile boolean simulcasted;
    private volatile int width;
    private volatile int height;
    private volatile String mimeType;
    private volatile boolean muted;
    private volatile EncryptionType encryptionType;
    private volatile List<AudioTrackFeature> audioFeatures;
    private volatile List<FrameMetadataFeature> frameMetadataFeatures;
    private volatile Track track;

    protected TrackPublication(Room room, TrackPublicationSnapshot snapshot, long handleId) {
        Objects.requireNonNull(room, "room");
        Objects.requireNonNull(snapshot, "snapshot");
        this.runtime = RoomInternals.runtime(room);
        this.handle = RoomInternals.adoptHandle(room, handleId);
        this.sid = snapshot.sid();
        this.name = snapshot.name();
        this.kind = snapshot.kind();
        this.source = snapshot.source();
        this.simulcasted = snapshot.simulcasted();
        this.width = snapshot.width();
        this.height = snapshot.height();
        this.mimeType = snapshot.mimeType();
        this.muted = snapshot.muted();
        this.encryptionType = snapshot.encryptionType();
        this.audioFeatures = snapshot.audioFeatures();
        this.frameMetadataFeatures = snapshot.frameMetadataFeatures();
    }

    public String sid() {
        return sid;
    }

    public String name() {
        return name;
    }

    public TrackKind kind() {
        return kind;
    }

    public TrackSource source() {
        return source;
    }

    public boolean simulcasted() {
        return simulcasted;
    }

    public int width() {
        return width;
    }

    public int height() {
        return height;
    }

    public String mimeType() {
        return mimeType;
    }

    public boolean muted() {
        return muted;
    }

    /** End-to-end encryption scheme applied to this publication's media. */
    public EncryptionType encryptionType() {
        return encryptionType;
    }

    public List<AudioTrackFeature> audioFeatures() {
        return audioFeatures;
    }

    public List<FrameMetadataFeature> frameMetadataFeatures() {
        return frameMetadataFeatures;
    }

    /** Subscribed/published track backing this publication, or {@code null}. */
    public Track track() {
        return track;
    }

    FfiRuntime runtimeInternal() {
        return runtime;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "{sid=" + sid
                + ", name=" + name
                + ", kind=" + kind
                + ", source=" + source
                + '}';
    }
}
