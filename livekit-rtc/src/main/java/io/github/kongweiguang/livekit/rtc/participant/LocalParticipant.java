/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.ParticipantTrackPermission;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * The participant representing the local client in a room.
 *
 * <p>Publishing, data, metadata and subscription-permission operations submit
 * native requests through the room session and complete on the room's serial
 * lane, keeping local publication state consistent with inbound room events.
 */
public final class LocalParticipant extends Participant {

    private final Room room;
    private final Object publicationLock = new Object();
    private final Map<String, LocalTrackPublication> publications = new LinkedHashMap<>();
    private volatile Map<String, LocalTrackPublication> publicationsView = Map.of();

    /** Internal SDK constructor used when installing the connect snapshot. */
    public LocalParticipant(Room room, ParticipantSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
        this.room = Objects.requireNonNull(room, "room");
    }

    @Override
    public Map<String, LocalTrackPublication> trackPublications() {
        return publicationsView;
    }

    public CompletableFuture<LocalTrackPublication> publishTrack(LocalTrack track) {
        return publishTrack(track, TrackPublishOptions.defaults());
    }

    public CompletableFuture<LocalTrackPublication> publishTrack(
            LocalTrack track, TrackPublishOptions options) {
        Objects.requireNonNull(track, "track");
        Objects.requireNonNull(options, "options");
        return RoomInternals.domain(room).publishTrack(track, options);
    }

    public CompletableFuture<Void> unpublishTrack(String trackSid) {
        Objects.requireNonNull(trackSid, "trackSid");
        return RoomInternals.domain(room).unpublishTrack(trackSid);
    }

    public CompletableFuture<Void> publishData(byte[] payload) {
        return publishData(payload, DataPublishOptions.defaults());
    }

    public CompletableFuture<Void> publishData(byte[] payload, DataPublishOptions options) {
        Objects.requireNonNull(payload, "payload");
        return RoomInternals.domain(room).publishData(payload, options);
    }

    public CompletableFuture<Void> setMetadata(String metadata) {
        Objects.requireNonNull(metadata, "metadata");
        return RoomInternals.domain(room).setMetadata(metadata);
    }

    public CompletableFuture<Void> setName(String name) {
        Objects.requireNonNull(name, "name");
        return RoomInternals.domain(room).setName(name);
    }

    public CompletableFuture<Void> setAttributes(Map<String, String> attributes) {
        Objects.requireNonNull(attributes, "attributes");
        return RoomInternals.domain(room).setAttributes(attributes);
    }

    public CompletableFuture<Void> setTrackSubscriptionPermissions(
            boolean allowAllParticipants, List<ParticipantTrackPermission> permissions) {
        List<ParticipantTrackPermission> effective =
                permissions == null ? List.of() : List.copyOf(permissions);
        return RoomInternals.domain(room)
                .setTrackSubscriptionPermissions(allowAllParticipants, effective);
    }

    /** Internal SDK plumbing: adds a publication to the local map. */
    public void putPublication(LocalTrackPublication publication) {
        Objects.requireNonNull(publication, "publication");
        synchronized (publicationLock) {
            publications.put(publication.sid(), publication);
            refreshPublicationsView();
        }
    }

    /** Internal SDK plumbing: removes a publication by SID. */
    public LocalTrackPublication removePublication(String sid) {
        synchronized (publicationLock) {
            LocalTrackPublication removed = publications.remove(sid);
            if (removed != null) {
                refreshPublicationsView();
            }
            return removed;
        }
    }

    /** Internal SDK plumbing: looks up a publication by SID on the room lane. */
    public LocalTrackPublication getPublication(String sid) {
        synchronized (publicationLock) {
            return publications.get(sid);
        }
    }

    private void refreshPublicationsView() {
        publicationsView = Collections.unmodifiableMap(new LinkedHashMap<>(publications));
    }
}
