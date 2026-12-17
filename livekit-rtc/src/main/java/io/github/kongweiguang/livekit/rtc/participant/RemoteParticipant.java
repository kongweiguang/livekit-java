/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A remote participant observed in a room, keyed by identity in
 * {@code Room.remoteParticipants()}.
 */
public final class RemoteParticipant extends Participant {

    static {
        DomainInternals.registerRemoteParticipantAccess(
                new DomainInternals.RemoteParticipantAccess() {
                    @Override
                    public void putPublication(
                            RemoteParticipant participant,
                            RemoteTrackPublication publication) {
                        participant.putPublicationInternal(publication);
                    }

                    @Override
                    public RemoteTrackPublication removePublication(
                            RemoteParticipant participant, String sid) {
                        return participant.removePublicationInternal(sid);
                    }

                    @Override
                    public RemoteTrackPublication getPublication(
                            RemoteParticipant participant, String sid) {
                        return participant.getPublicationInternal(sid);
                    }
                });
    }

    private final Object publicationLock = new Object();
    private final Map<String, RemoteTrackPublication> publications = new LinkedHashMap<>();
    private volatile Map<String, RemoteTrackPublication> publicationsView = Map.of();

    /** Internal SDK constructor used for connect snapshots and join events. */
    public RemoteParticipant(Room room, ParticipantSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }

    @Override
    public Map<String, RemoteTrackPublication> trackPublications() {
        return publicationsView;
    }

    private void putPublicationInternal(RemoteTrackPublication publication) {
        Objects.requireNonNull(publication, "publication");
        synchronized (publicationLock) {
            publications.put(publication.sid(), publication);
            refreshPublicationsView();
        }
    }

    private RemoteTrackPublication removePublicationInternal(String sid) {
        synchronized (publicationLock) {
            RemoteTrackPublication removed = publications.remove(sid);
            if (removed != null) {
                refreshPublicationsView();
            }
            return removed;
        }
    }

    private RemoteTrackPublication getPublicationInternal(String sid) {
        synchronized (publicationLock) {
            return publications.get(sid);
        }
    }

    private void refreshPublicationsView() {
        publicationsView = Collections.unmodifiableMap(new LinkedHashMap<>(publications));
    }
}
