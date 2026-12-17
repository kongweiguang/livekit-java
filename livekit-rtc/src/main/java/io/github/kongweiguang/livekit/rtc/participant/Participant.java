/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.audio.AudioInternals;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongFunction;

/**
 * Base type for local and remote room participants.
 *
 * <p>A participant owns one native FFI handle adopted from the connect result
 * or a {@code participant_connected} event. The handle is closed when the
 * participant disconnects or the room session tears down. Metadata updates are
 * applied on the room's serial lane and published through volatile immutable
 * snapshots so reads from application threads are race-free.
 */
public abstract class Participant {

    static {
        AudioInternals.registerParticipantAccess(new AudioInternals.ParticipantAccess() {
            @Override
            public io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime runtime(
                    Participant participant) {
                return io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals.runtime(
                        participant.room);
            }

            @Override
            public <T> T withNativeHandle(Participant participant, LongFunction<T> action) {
                return participant.handle.withBorrow(action);
            }

            @Override
            public Room room(Participant participant) {
                return participant.room;
            }
        });
        VideoInternals.registerParticipantAccess(new VideoInternals.ParticipantAccess() {
            @Override
            public io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime runtime(
                    Participant participant) {
                return io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals.runtime(
                        participant.room);
            }

            @Override
            public <T> T withNativeHandle(Participant participant, LongFunction<T> action) {
                return participant.handle.withBorrow(action);
            }

            @Override
            public Room room(Participant participant) {
                return participant.room;
            }
        });
    }

    private final Room room;
    private final FfiHandle handle;
    private volatile String sid;
    private volatile String name;
    private volatile String identity;
    private volatile String metadata;
    private volatile Map<String, String> attributes;
    private volatile ParticipantKind kind;
    private volatile List<ParticipantKindDetail> kindDetails;
    private volatile ParticipantState state;
    private volatile DisconnectReason disconnectReason;
    private volatile ConnectionQuality connectionQuality = ConnectionQuality.UNKNOWN;

    protected Participant(Room room, ParticipantSnapshot snapshot, long handleId) {
        Objects.requireNonNull(snapshot, "snapshot");
        this.room = Objects.requireNonNull(room, "room");
        this.handle = RoomInternals.adoptHandle(room, handleId);
        this.sid = snapshot.sid();
        this.name = snapshot.name();
        this.identity = snapshot.identity();
        this.metadata = snapshot.metadata();
        this.attributes = snapshot.attributes();
        this.kind = snapshot.kind();
        this.kindDetails = snapshot.kindDetails();
        this.state = snapshot.state();
        this.disconnectReason = snapshot.disconnectReason();
    }

    public String sid() {
        return sid;
    }

    public String name() {
        return name;
    }

    public String identity() {
        return identity;
    }

    public String metadata() {
        return metadata;
    }

    /** Unmodifiable snapshot of custom participant attributes. */
    public Map<String, String> attributes() {
        return attributes;
    }

    public ParticipantKind kind() {
        return kind;
    }

    /** Unmodifiable list of additional kind details. */
    public List<ParticipantKindDetail> kindDetails() {
        return kindDetails;
    }

    public ParticipantState state() {
        return state;
    }

    public DisconnectReason disconnectReason() {
        return disconnectReason;
    }

    /** Most recent connection-quality report, {@link ConnectionQuality#UNKNOWN} initially. */
    public ConnectionQuality connectionQuality() {
        return connectionQuality;
    }

    /** Unmodifiable publication map keyed by track/publication SID. */
    public abstract Map<String, ? extends TrackPublication> trackPublications();

    /**
     * Internal SDK plumbing: borrows the participant handle for a native
     * request so a concurrent close cannot drop it mid-call.
     */
    public <T> T withNativeHandle(LongFunction<T> action) {
        return handle.withBorrow(Objects.requireNonNull(action, "action"));
    }

    /** Internal SDK plumbing: drops the owned native participant handle once. */
    public void closeNativeHandle() {
        handle.close();
    }

    /** Internal SDK plumbing: applies a metadata change from a room event. */
    public void updateMetadata(String newMetadata) {
        this.metadata = newMetadata == null ? "" : newMetadata;
    }

    /** Internal SDK plumbing: applies a name change from a room event. */
    public void updateName(String newName) {
        this.name = newName == null ? "" : newName;
    }

    /** Internal SDK plumbing: replaces attributes with a full immutable map. */
    public void updateAttributes(Map<String, String> newAttributes) {
        this.attributes = newAttributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(newAttributes));
    }

    /** Internal SDK plumbing: applies a participant state change. */
    public void updateState(ParticipantState newState) {
        this.state = newState == null ? ParticipantState.JOINED : newState;
    }

    /** Internal SDK plumbing: records the disconnect reason on participant removal. */
    public void updateDisconnectReason(DisconnectReason reason) {
        this.disconnectReason = reason == null ? DisconnectReason.UNKNOWN : reason;
    }

    /** Internal SDK plumbing: applies a connection-quality report. */
    public void updateConnectionQuality(ConnectionQuality quality) {
        this.connectionQuality = quality == null ? ConnectionQuality.UNKNOWN : quality;
    }

    /** Internal SDK plumbing: applies a full info snapshot from participants_updated. */
    public void applyInfo(ParticipantSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        this.sid = snapshot.sid();
        this.name = snapshot.name();
        this.identity = snapshot.identity();
        this.metadata = snapshot.metadata();
        this.attributes = snapshot.attributes();
        this.kind = snapshot.kind();
        this.kindDetails = snapshot.kindDetails();
        this.state = snapshot.state();
        this.disconnectReason = snapshot.disconnectReason();
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "{identity=" + identity
                + ", sid=" + sid
                + ", name=" + name
                + '}';
    }
}
