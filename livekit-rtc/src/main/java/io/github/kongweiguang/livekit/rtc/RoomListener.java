/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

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
 * Observer for room lifecycle and metadata events.
 *
 * <p>All methods are default no-ops so applications only override what they
 * need. Callbacks run off the native control dispatcher, in per-room arrival
 * order, and listener exceptions are isolated from the state machine and from
 * other listeners.
 */
public interface RoomListener {

    /** Called once a connection has completed the readiness handshake. */
    default void onConnected(Room room) {
    }

    /** Called when the room disconnects, either locally or remotely. */
    default void onDisconnected(Room room, DisconnectReason reason) {
    }

    /** Called when the SDK starts attempting to reconnect. */
    default void onReconnecting(Room room) {
    }

    /** Called when a reconnect attempt succeeds. */
    default void onReconnected(Room room) {
    }

    /** Called whenever the connection state changes. */
    default void onConnectionStateChanged(Room room, ConnectionState state) {
    }

    /** Called when room information is refreshed by a room update event. */
    default void onRoomUpdated(Room room) {
    }

    /** Called when the room metadata changes; both values are non-null strings. */
    default void onRoomMetadataChanged(
            Room room, String oldMetadata, String newMetadata) {
    }

    /** Called when the local participant is moved to another room. */
    default void onMoved(Room room) {
    }

    /** Called when the native layer delivers a refreshed token. */
    default void onTokenRefreshed(Room room) {
    }

    /** Called when a remote participant joins the room. */
    default void onParticipantConnected(Room room, RemoteParticipant participant) {
    }

    /** Called when a remote participant leaves the room. */
    default void onParticipantDisconnected(Room room, RemoteParticipant participant) {
    }

    /** Called when a remote participant becomes active. */
    default void onParticipantActive(Room room, RemoteParticipant participant) {
    }

    /** Called when a local track publication is acknowledged by the server. */
    default void onLocalTrackPublished(
            Room room, LocalTrackPublication publication, LocalTrack track) {
    }

    /** Called when a local track publication is removed. */
    default void onLocalTrackUnpublished(Room room, LocalTrackPublication publication) {
    }

    /** Called when a local publication is re-issued under a new SID after reconnect. */
    default void onLocalTrackRepublished(
            Room room, LocalTrackPublication publication, String previousSid) {
    }

    /** Called when the server reports the first subscription for a local track. */
    default void onLocalTrackSubscribed(Room room, LocalTrack track) {
    }

    /** Called when a remote participant publishes a track publication. */
    default void onTrackPublished(
            Room room, RemoteTrackPublication publication, RemoteParticipant participant) {
    }

    /** Called when a remote publication is unpublished. */
    default void onTrackUnpublished(
            Room room, RemoteTrackPublication publication, RemoteParticipant participant) {
    }

    /** Called when a remote track is subscribed and its native handle is available. */
    default void onTrackSubscribed(
            Room room,
            RemoteTrack track,
            RemoteTrackPublication publication,
            RemoteParticipant participant) {
    }

    /** Called when a subscribed remote track is unsubscribed. */
    default void onTrackUnsubscribed(
            Room room,
            RemoteTrack track,
            RemoteTrackPublication publication,
            RemoteParticipant participant) {
    }

    /** Called when subscribing to a remote track fails. */
    default void onTrackSubscriptionFailed(
            Room room, RemoteParticipant participant, String trackSid, String error) {
    }

    /** Called when a local or remote track is muted. */
    default void onTrackMuted(Room room, Participant participant, TrackPublication publication) {
    }

    /** Called when a local or remote track is unmuted. */
    default void onTrackUnmuted(Room room, Participant participant, TrackPublication publication) {
    }

    /** Called with the current active speaker list. */
    default void onActiveSpeakersChanged(Room room, List<Participant> activeSpeakers) {
    }

    /** Called when a participant's metadata changes. */
    default void onParticipantMetadataChanged(
            Room room, Participant participant, String oldMetadata, String newMetadata) {
    }

    /** Called when a participant's display name changes. */
    default void onParticipantNameChanged(
            Room room, Participant participant, String oldName, String newName) {
    }

    /** Called with the attributes that changed on a participant. */
    default void onParticipantAttributesChanged(
            Room room, Participant participant, Map<String, String> changedAttributes) {
    }

    /** Called when a participant's permissions change. */
    default void onParticipantPermissionsChanged(Room room, Participant participant) {
    }

    /** Called when a participant's connection quality changes. */
    default void onConnectionQualityChanged(
            Room room, Participant participant, ConnectionQuality quality) {
    }

    /** Called when a participant's E2EE state changes. */
    default void onE2eeStateChanged(Room room, Participant participant, EncryptionState state) {
    }

    /** Called when a participant's encryption status (encrypted/plain) changes. */
    default void onParticipantEncryptionStatusChanged(
            Room room, Participant participant, boolean isEncrypted) {
    }

    /** Called when a remote participant publishes a data track. */
    default void onDataTrackPublished(
            Room room, io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack track) {
    }

    /** Called when a remote data track is unpublished, by SID. */
    default void onDataTrackUnpublished(Room room, String sid) {
    }

    /** Called when a user data packet is received from the room. */
    default void onDataReceived(Room room, DataPacket packet) {
    }

    /** Called when a transcription payload is received from the room. */
    default void onTranscriptionReceived(
            Room room,
            List<TranscriptionSegment> segments,
            Participant participant,
            TrackPublication publication) {
    }

    /** Called when a SIP DTMF signal is received from the room. */
    default void onSipDtmfReceived(Room room, SipDTMF dtmf) {
    }
}
