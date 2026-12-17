/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.internal.proto.ActiveSpeakersChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.ChatMessageReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionQualityChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionStateChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataChannelBufferedAmountLowThresholdChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataStreamChunkReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataStreamHeaderReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataStreamTrailerReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.Disconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeStateChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackRepublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantActive;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantAttributesChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantDisconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantEncryptionStatusChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantNameChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantPermissionChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantsUpdated;
import io.github.kongweiguang.livekit.rtc.internal.proto.Reconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.Reconnecting;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomSidChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.TokenRefreshed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackMuted;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscriptionFailed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnmuted;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnsubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TranscriptionReceived;

/**
 * Typed internal hook for later SDK phases (participants/tracks/data in
 * Phase 2B, streams/RPC/transcription in Phase 5A, E2EE/DataTrack in Phase 5B)
 * to participate in room event routing without modifying the lifecycle state
 * machine.
 *
 * <p>All methods default to returning {@code false}, meaning "not handled".
 * For events that transfer native owned handles, returning {@code true}
 * transfers ownership of those handles to the sink (the sink must adopt and
 * eventually close them); returning {@code false} lets {@link RoomEventRouter}
 * drop them via {@code OwnedHandleExtractor} so nothing leaks in Phase 2A.
 * The first sink returning {@code true} claims the event.
 */
public interface RoomEventSink {

    /**
     * Called with the initial participants returned by a successful connect
     * callback. Returning {@code true} transfers ownership of all
     * participant/publication handles (excluding the room handle, which the
     * state machine always adopts).
     */
    default boolean onConnectResult(RoomStateAccess room, ConnectCallback.Result result) {
        return false;
    }

    default boolean onParticipantConnected(RoomStateAccess room, ParticipantConnected event) {
        return false;
    }

    default boolean onParticipantDisconnected(RoomStateAccess room, ParticipantDisconnected event) {
        return false;
    }

    default boolean onParticipantActive(RoomStateAccess room, ParticipantActive event) {
        return false;
    }

    default boolean onLocalTrackPublished(RoomStateAccess room, LocalTrackPublished event) {
        return false;
    }

    default boolean onLocalTrackUnpublished(RoomStateAccess room, LocalTrackUnpublished event) {
        return false;
    }

    default boolean onLocalTrackSubscribed(RoomStateAccess room, LocalTrackSubscribed event) {
        return false;
    }

    default boolean onLocalTrackRepublished(RoomStateAccess room, LocalTrackRepublished event) {
        return false;
    }

    default boolean onTrackPublished(RoomStateAccess room, TrackPublished event) {
        return false;
    }

    default boolean onTrackUnpublished(RoomStateAccess room, TrackUnpublished event) {
        return false;
    }

    default boolean onTrackSubscribed(RoomStateAccess room, TrackSubscribed event) {
        return false;
    }

    default boolean onTrackUnsubscribed(RoomStateAccess room, TrackUnsubscribed event) {
        return false;
    }

    default boolean onTrackSubscriptionFailed(RoomStateAccess room, TrackSubscriptionFailed event) {
        return false;
    }

    default boolean onTrackMuted(RoomStateAccess room, TrackMuted event) {
        return false;
    }

    default boolean onTrackUnmuted(RoomStateAccess room, TrackUnmuted event) {
        return false;
    }

    default boolean onE2eeStateChanged(RoomStateAccess room, E2eeStateChanged event) {
        return false;
    }

    default boolean onActiveSpeakersChanged(RoomStateAccess room, ActiveSpeakersChanged event) {
        return false;
    }

    default boolean onRoomMetadataChanged(RoomStateAccess room, RoomMetadataChanged event) {
        return false;
    }

    default boolean onRoomSidChanged(RoomStateAccess room, RoomSidChanged event) {
        return false;
    }

    default boolean onParticipantMetadataChanged(
            RoomStateAccess room, ParticipantMetadataChanged event) {
        return false;
    }

    default boolean onParticipantNameChanged(
            RoomStateAccess room, ParticipantNameChanged event) {
        return false;
    }

    default boolean onParticipantAttributesChanged(
            RoomStateAccess room, ParticipantAttributesChanged event) {
        return false;
    }

    default boolean onParticipantEncryptionStatusChanged(
            RoomStateAccess room, ParticipantEncryptionStatusChanged event) {
        return false;
    }

    default boolean onParticipantPermissionChanged(
            RoomStateAccess room, ParticipantPermissionChanged event) {
        return false;
    }

    default boolean onConnectionQualityChanged(
            RoomStateAccess room, ConnectionQualityChanged event) {
        return false;
    }

    default boolean onConnectionStateChanged(
            RoomStateAccess room, ConnectionStateChanged event) {
        return false;
    }

    default boolean onDisconnected(RoomStateAccess room, Disconnected event) {
        return false;
    }

    default boolean onReconnecting(RoomStateAccess room, Reconnecting event) {
        return false;
    }

    default boolean onReconnected(RoomStateAccess room, Reconnected event) {
        return false;
    }

    default boolean onEos(RoomStateAccess room, RoomEOS event) {
        return false;
    }

    default boolean onDataPacketReceived(RoomStateAccess room, DataPacketReceived event) {
        return false;
    }

    default boolean onTranscriptionReceived(RoomStateAccess room, TranscriptionReceived event) {
        return false;
    }

    default boolean onChatMessageReceived(RoomStateAccess room, ChatMessageReceived event) {
        return false;
    }

    default boolean onStreamHeaderReceived(RoomStateAccess room, DataStreamHeaderReceived event) {
        return false;
    }

    default boolean onStreamChunkReceived(RoomStateAccess room, DataStreamChunkReceived event) {
        return false;
    }

    default boolean onStreamTrailerReceived(RoomStateAccess room, DataStreamTrailerReceived event) {
        return false;
    }

    default boolean onDataChannelLowThresholdChanged(
            RoomStateAccess room, DataChannelBufferedAmountLowThresholdChanged event) {
        return false;
    }

    default boolean onByteStreamOpened(RoomStateAccess room, ByteStreamOpened event) {
        return false;
    }

    default boolean onTextStreamOpened(RoomStateAccess room, TextStreamOpened event) {
        return false;
    }

    default boolean onRoomUpdated(RoomStateAccess room, RoomInfo event) {
        return false;
    }

    default boolean onMoved(RoomStateAccess room, RoomInfo event) {
        return false;
    }

    default boolean onParticipantsUpdated(RoomStateAccess room, ParticipantsUpdated event) {
        return false;
    }

    default boolean onTokenRefreshed(RoomStateAccess room, TokenRefreshed event) {
        return false;
    }

    default boolean onDataTrackPublished(RoomStateAccess room, DataTrackPublished event) {
        return false;
    }

    default boolean onDataTrackUnpublished(RoomStateAccess room, DataTrackUnpublished event) {
        return false;
    }

    /**
     * Called when the room session tears down (disconnect, EOS, failure or
     * close). Sinks should release handles/state they own for this session.
     */
    default void onSessionClosed(RoomStateAccess room, DisconnectReason reason) {
    }
}
