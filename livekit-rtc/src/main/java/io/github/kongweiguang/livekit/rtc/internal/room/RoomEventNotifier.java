/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.ConnectionState;
import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.SipDTMF;
import io.github.kongweiguang.livekit.rtc.data.TranscriptionSegment;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.participant.ConnectionQuality;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import java.util.List;
import java.util.Map;

/**
 * Internal sink receiving lifecycle notifications from
 * {@link RoomSessionStateMachine}.
 *
 * <p>Invoked only on the room's serial application lane, so ordering is
 * preserved and the control dispatcher thread never runs user code. The public
 * {@code Room} aggregates its {@code RoomListener} list behind this interface.
 */
public interface RoomEventNotifier {

    void connected();

    void disconnected(DisconnectReason reason);

    void reconnecting();

    void reconnected();

    void connectionStateChanged(ConnectionState state);

    void roomUpdated();

    void roomMetadataChanged(String oldMetadata, String newMetadata);

    void moved();

    void tokenRefreshed();

    default void participantConnected(RemoteParticipant participant) {
    }

    default void participantDisconnected(RemoteParticipant participant) {
    }

    default void participantActive(RemoteParticipant participant) {
    }

    default void localTrackPublished(LocalTrackPublication publication, LocalTrack track) {
    }

    default void localTrackUnpublished(LocalTrackPublication publication) {
    }

    default void localTrackRepublished(LocalTrackPublication publication, String previousSid) {
    }

    default void localTrackSubscribed(LocalTrack track) {
    }

    default void trackPublished(
            RemoteTrackPublication publication, RemoteParticipant participant) {
    }

    default void trackUnpublished(
            RemoteTrackPublication publication, RemoteParticipant participant) {
    }

    default void trackSubscribed(
            RemoteTrack track,
            RemoteTrackPublication publication,
            RemoteParticipant participant) {
    }

    default void trackUnsubscribed(
            RemoteTrack track,
            RemoteTrackPublication publication,
            RemoteParticipant participant) {
    }

    default void trackSubscriptionFailed(
            RemoteParticipant participant, String trackSid, String error) {
    }

    default void trackMuted(Participant participant, TrackPublication publication) {
    }

    default void trackUnmuted(Participant participant, TrackPublication publication) {
    }

    default void e2eeStateChanged(Participant participant, EncryptionState state) {
    }

    default void participantEncryptionStatusChanged(
            Participant participant, boolean isEncrypted) {
    }

    default void dataTrackPublished(
            io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack track) {
    }

    default void dataTrackUnpublished(String sid) {
    }

    default void activeSpeakersChanged(List<Participant> activeSpeakers) {
    }

    default void participantMetadataChanged(
            Participant participant, String oldMetadata, String newMetadata) {
    }

    default void participantNameChanged(
            Participant participant, String oldName, String newName) {
    }

    default void participantAttributesChanged(
            Participant participant, Map<String, String> changedAttributes) {
    }

    default void participantPermissionsChanged(Participant participant) {
    }

    default void connectionQualityChanged(Participant participant, ConnectionQuality quality) {
    }

    default void dataReceived(DataPacket packet) {
    }

    default void transcriptionReceived(
            List<TranscriptionSegment> segments,
            Participant participant,
            TrackPublication publication) {
    }

    default void sipDtmfReceived(SipDTMF dtmf) {
    }
}
