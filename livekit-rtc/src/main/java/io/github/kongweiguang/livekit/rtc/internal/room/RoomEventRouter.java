/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ordered dispatcher of {@link RoomEvent} messages to registered typed
 * {@link RoomEventSink}s.
 *
 * <p>Routing is switch-based on the protobuf oneof case so each later phase
 * overrides only the typed methods it cares about. Sink exceptions are isolated
 * and logged so one extension cannot break the room state machine or other
 * extensions.
 */
public final class RoomEventRouter {

    private static final Logger LOGGER = LoggerFactory.getLogger(RoomEventRouter.class);

    private final CopyOnWriteArrayList<SinkEntry> sinks = new CopyOnWriteArrayList<>();

    /** Registers a sink; closing the returned handle unregisters it. */
    public AutoCloseable register(RoomEventSink sink) {
        Objects.requireNonNull(sink, "sink");
        SinkEntry entry = new SinkEntry(sink);
        sinks.add(entry);
        return () -> sinks.remove(entry);
    }

    /** Unregisters a previously registered sink instance. */
    public void unregister(RoomEventSink sink) {
        Objects.requireNonNull(sink, "sink");
        sinks.removeIf(entry -> entry.sink == sink);
    }

    /**
     * Routes initial connect result participants to the first sink that claims
     * them.
     *
     * @return true when a sink took ownership of participant/publication handles
     */
    public boolean dispatchConnectResult(RoomStateAccess state, ConnectCallback.Result result) {
        for (SinkEntry entry : sinks) {
            try {
                if (entry.sink.onConnectResult(state, result)) {
                    return true;
                }
            } catch (Throwable t) {
                LOGGER.error("RoomEventSink.onConnectResult failed; dropping ownership claim", t);
            }
        }
        return false;
    }

    /**
     * Routes one room event to the first sink that returns {@code true}.
     *
     * @return true when a sink claimed the event (and any owned handles it carries)
     */
    public boolean dispatch(RoomStateAccess state, RoomEvent event) {
        if (event == null || event.getMessageCase() == null) {
            return false;
        }
        for (SinkEntry entry : sinks) {
            boolean handled;
            try {
                handled = invoke(entry.sink, state, event);
            } catch (Throwable t) {
                LOGGER.error("RoomEventSink failed while handling {}",
                        event.getMessageCase(), t);
                handled = false;
            }
            if (handled) {
                return true;
            }
        }
        return false;
    }

    void notifySessionClosed(RoomStateAccess state, DisconnectReason reason) {
        for (SinkEntry entry : sinks) {
            try {
                entry.sink.onSessionClosed(state, reason);
            } catch (Throwable t) {
                LOGGER.warn("RoomEventSink.onSessionClosed failed", t);
            }
        }
    }

    private static boolean invoke(RoomEventSink sink, RoomStateAccess state, RoomEvent event) {
        return switch (event.getMessageCase()) {
            case PARTICIPANT_CONNECTED ->
                    sink.onParticipantConnected(state, event.getParticipantConnected());
            case PARTICIPANT_DISCONNECTED ->
                    sink.onParticipantDisconnected(state, event.getParticipantDisconnected());
            case PARTICIPANT_ACTIVE ->
                    sink.onParticipantActive(state, event.getParticipantActive());
            case LOCAL_TRACK_PUBLISHED ->
                    sink.onLocalTrackPublished(state, event.getLocalTrackPublished());
            case LOCAL_TRACK_UNPUBLISHED ->
                    sink.onLocalTrackUnpublished(state, event.getLocalTrackUnpublished());
            case LOCAL_TRACK_SUBSCRIBED ->
                    sink.onLocalTrackSubscribed(state, event.getLocalTrackSubscribed());
            case LOCAL_TRACK_REPUBLISHED ->
                    sink.onLocalTrackRepublished(state, event.getLocalTrackRepublished());
            case TRACK_PUBLISHED ->
                    sink.onTrackPublished(state, event.getTrackPublished());
            case TRACK_UNPUBLISHED ->
                    sink.onTrackUnpublished(state, event.getTrackUnpublished());
            case TRACK_SUBSCRIBED ->
                    sink.onTrackSubscribed(state, event.getTrackSubscribed());
            case TRACK_UNSUBSCRIBED ->
                    sink.onTrackUnsubscribed(state, event.getTrackUnsubscribed());
            case TRACK_SUBSCRIPTION_FAILED ->
                    sink.onTrackSubscriptionFailed(state, event.getTrackSubscriptionFailed());
            case TRACK_MUTED -> sink.onTrackMuted(state, event.getTrackMuted());
            case TRACK_UNMUTED -> sink.onTrackUnmuted(state, event.getTrackUnmuted());
            case ACTIVE_SPEAKERS_CHANGED ->
                    sink.onActiveSpeakersChanged(state, event.getActiveSpeakersChanged());
            case ROOM_METADATA_CHANGED ->
                    sink.onRoomMetadataChanged(state, event.getRoomMetadataChanged());
            case ROOM_SID_CHANGED -> sink.onRoomSidChanged(state, event.getRoomSidChanged());
            case PARTICIPANT_METADATA_CHANGED ->
                    sink.onParticipantMetadataChanged(state, event.getParticipantMetadataChanged());
            case PARTICIPANT_NAME_CHANGED ->
                    sink.onParticipantNameChanged(state, event.getParticipantNameChanged());
            case PARTICIPANT_ATTRIBUTES_CHANGED ->
                    sink.onParticipantAttributesChanged(state, event.getParticipantAttributesChanged());
            case PARTICIPANT_ENCRYPTION_STATUS_CHANGED ->
                    sink.onParticipantEncryptionStatusChanged(
                            state, event.getParticipantEncryptionStatusChanged());
            case PARTICIPANT_PERMISSION_CHANGED ->
                    sink.onParticipantPermissionChanged(state, event.getParticipantPermissionChanged());
            case CONNECTION_QUALITY_CHANGED ->
                    sink.onConnectionQualityChanged(state, event.getConnectionQualityChanged());
            case CONNECTION_STATE_CHANGED ->
                    sink.onConnectionStateChanged(state, event.getConnectionStateChanged());
            case DISCONNECTED -> sink.onDisconnected(state, event.getDisconnected());
            case RECONNECTING -> sink.onReconnecting(state, event.getReconnecting());
            case RECONNECTED -> sink.onReconnected(state, event.getReconnected());
            case E2EE_STATE_CHANGED ->
                    sink.onE2eeStateChanged(state, event.getE2EeStateChanged());
            case EOS -> sink.onEos(state, event.getEos());
            case DATA_PACKET_RECEIVED ->
                    sink.onDataPacketReceived(state, event.getDataPacketReceived());
            case TRANSCRIPTION_RECEIVED ->
                    sink.onTranscriptionReceived(state, event.getTranscriptionReceived());
            case CHAT_MESSAGE -> sink.onChatMessageReceived(state, event.getChatMessage());
            case STREAM_HEADER_RECEIVED ->
                    sink.onStreamHeaderReceived(state, event.getStreamHeaderReceived());
            case STREAM_CHUNK_RECEIVED ->
                    sink.onStreamChunkReceived(state, event.getStreamChunkReceived());
            case STREAM_TRAILER_RECEIVED ->
                    sink.onStreamTrailerReceived(state, event.getStreamTrailerReceived());
            case DATA_CHANNEL_LOW_THRESHOLD_CHANGED ->
                    sink.onDataChannelLowThresholdChanged(
                            state, event.getDataChannelLowThresholdChanged());
            case BYTE_STREAM_OPENED ->
                    sink.onByteStreamOpened(state, event.getByteStreamOpened());
            case TEXT_STREAM_OPENED ->
                    sink.onTextStreamOpened(state, event.getTextStreamOpened());
            case ROOM_UPDATED -> sink.onRoomUpdated(state, event.getRoomUpdated());
            case MOVED -> sink.onMoved(state, event.getMoved());
            case PARTICIPANTS_UPDATED ->
                    sink.onParticipantsUpdated(state, event.getParticipantsUpdated());
            case TOKEN_REFRESHED -> sink.onTokenRefreshed(state, event.getTokenRefreshed());
            case DATA_TRACK_PUBLISHED ->
                    sink.onDataTrackPublished(state, event.getDataTrackPublished());
            case DATA_TRACK_UNPUBLISHED ->
                    sink.onDataTrackUnpublished(state, event.getDataTrackUnpublished());
            case MESSAGE_NOT_SET -> false;
        };
    }

    /** Snapshot of registered sinks for diagnostics/tests. */
    public List<RoomEventSink> sinks() {
        return sinks.stream().map(entry -> entry.sink).toList();
    }

    private static final class SinkEntry {

        private final RoomEventSink sink;

        private SinkEntry(RoomEventSink sink) {
            this.sink = sink;
        }
    }
}
