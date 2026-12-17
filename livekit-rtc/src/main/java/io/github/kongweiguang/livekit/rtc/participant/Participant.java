/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.audio.AudioInternals;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoInternals;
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
                return RoomInternals.runtime(participant.room);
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
                return RoomInternals.runtime(participant.room);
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
        DomainInternals.registerParticipantAccess(new DomainInternals.ParticipantAccess() {
            @Override
            public io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime runtime(
                    Participant participant) {
                return RoomInternals.runtime(participant.room);
            }

            @Override
            public <T> T withNativeHandle(Participant participant, LongFunction<T> action) {
                return participant.handle.withBorrow(action);
            }

            @Override
            public void closeNativeHandle(Participant participant) {
                participant.handle.close();
            }

            @Override
            public void updateMetadata(Participant participant, String metadata) {
                participant.applyMetadata(metadata);
            }

            @Override
            public void updateName(Participant participant, String name) {
                participant.applyName(name);
            }

            @Override
            public void updateAttributes(
                    Participant participant, Map<String, String> attributes) {
                participant.applyAttributes(attributes);
            }

            @Override
            public void updateState(Participant participant, ParticipantState state) {
                participant.applyState(state);
            }

            @Override
            public void updateDisconnectReason(
                    Participant participant, DisconnectReason reason) {
                participant.applyDisconnectReason(reason);
            }

            @Override
            public void updateConnectionQuality(
                    Participant participant, ConnectionQuality quality) {
                participant.applyConnectionQuality(quality);
            }

            @Override
            public void applyInfo(Participant participant, ParticipantSnapshot snapshot) {
                participant.applySnapshot(snapshot);
            }
        });
    }

    final Room room;
    final FfiHandle handle;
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

    <T> T borrowHandle(LongFunction<T> action) {
        return handle.withBorrow(Objects.requireNonNull(action, "action"));
    }

    private void applyMetadata(String newMetadata) {
        this.metadata = newMetadata == null ? "" : newMetadata;
    }

    private void applyName(String newName) {
        this.name = newName == null ? "" : newName;
    }

    private void applyAttributes(Map<String, String> newAttributes) {
        this.attributes = newAttributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(newAttributes));
    }

    private void applyState(ParticipantState newState) {
        this.state = newState == null ? ParticipantState.JOINED : newState;
    }

    private void applyDisconnectReason(DisconnectReason reason) {
        this.disconnectReason = reason == null ? DisconnectReason.UNKNOWN : reason;
    }

    private void applyConnectionQuality(ConnectionQuality quality) {
        this.connectionQuality = quality == null ? ConnectionQuality.UNKNOWN : quality;
    }

    private void applySnapshot(ParticipantSnapshot snapshot) {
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
