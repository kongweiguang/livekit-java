/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedCaptureSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamEvent;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Central ownership extractor for every {@code FfiOwnedHandle} carried by
 * {@link FfiEvent} and {@link FfiResponse} protocol messages.
 *
 * <p>The explicit switch extraction and the policy table are kept in lockstep
 * by {@code OwnedHandleCoverageTest}, which traverses the generated Protobuf
 * descriptors from both root messages and fails if any field of type
 * {@code livekit.proto.FfiOwnedHandle} is unaccounted for.
 */
public final class OwnedHandleExtractor {

    private static final Logger LOGGER = LoggerFactory.getLogger(OwnedHandleExtractor.class);

    /** Intended ownership route for a schema field carrying an owned handle. */
    public enum OwnershipPolicy {
        /** Handle is transferred into the room/participant/track resource graph. */
        ROOM_OWNED,
        /** Handle is returned directly to the requesting caller. */
        CALLER_OWNED,
        /** Per-frame media handle routed to a stream ring buffer. */
        STREAM_FRAME,
        /** Handle embedded in an event payload that the receiver owns. */
        EVENT_PAYLOAD
    }

    private static final Map<String, OwnershipPolicy> POLICIES;
    private static final Set<String> PATHS;

    static {
        Map<String, OwnershipPolicy> policies = new TreeMap<>();

        // FfiResponse: every owned handle is handed to the caller of the request.
        policies.put("new_audio_stream.stream.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("audio_stream_from_participant.stream.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_audio_source.source.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_audio_resampler.resampler.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("remix_and_resample.buffer.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_apm.apm.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_sox_resampler.resampler.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_platform_audio.platform_audio.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_video_stream.stream.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("video_stream_from_participant.stream.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_video_source.source.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("video_convert.buffer.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("create_video_track.track.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("create_audio_track.track.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("subscribe_data_track.stream.handle", OwnershipPolicy.CALLER_OWNED);

        // FfiEvent RoomEvent ownership-transfer cases (7 total).
        policies.put("room_event.participant_connected.info.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("room_event.track_published.publication.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("room_event.track_subscribed.track.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("room_event.data_packet_received.user.data.handle", OwnershipPolicy.EVENT_PAYLOAD);
        policies.put("room_event.byte_stream_opened.reader.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("room_event.text_stream_opened.reader.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("room_event.data_track_published.track.handle", OwnershipPolicy.ROOM_OWNED);

        // Media stream frame events.
        policies.put("audio_stream_event.frame_received.frame.handle", OwnershipPolicy.STREAM_FRAME);
        policies.put("video_stream_event.frame_received.buffer.handle", OwnershipPolicy.STREAM_FRAME);

        // Async callback payloads.
        policies.put("connect.result.room.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("connect.result.local_participant.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("connect.result.participants.participant.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("connect.result.participants.publications.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("publish_track.publication.handle", OwnershipPolicy.ROOM_OWNED);
        policies.put("byte_stream_open.writer.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("text_stream_open.writer.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("publish_data_track.track.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_capture_source.source.handle", OwnershipPolicy.CALLER_OWNED);
        policies.put("new_capture_source.source.info.video_source.handle", OwnershipPolicy.CALLER_OWNED);

        POLICIES = Collections.unmodifiableMap(policies);
        PATHS = Collections.unmodifiableSet(new TreeSet<>(policies.keySet()));
    }

    private OwnedHandleExtractor() {
    }

    /** All schema paths containing an {@code FfiOwnedHandle} under FfiEvent/FfiResponse. */
    public static Set<String> coveredFieldPaths() {
        return PATHS;
    }

    /** Complete schema-path-to-ownership-policy table. */
    public static Map<String, OwnershipPolicy> ownershipPolicies() {
        return POLICIES;
    }

    /**
     * Extracts every non-zero owned handle id transferred by an event,
     * including nested/repeated payloads and both handles in a capture-source
     * callback.
     */
    public static List<Long> extractEventHandles(FfiEvent event) {
        List<Long> handles = new ArrayList<>(4);
        switch (event.getMessageCase()) {
            case ROOM_EVENT -> collectRoomEventHandles(event.getRoomEvent(), handles);
            case AUDIO_STREAM_EVENT -> {
                AudioStreamEvent audio = event.getAudioStreamEvent();
                if (audio.getMessageCase() == AudioStreamEvent.MessageCase.FRAME_RECEIVED) {
                    addHandle(handles, audio.getFrameReceived().getFrame().getHandle().getId());
                }
            }
            case VIDEO_STREAM_EVENT -> {
                VideoStreamEvent video = event.getVideoStreamEvent();
                if (video.getMessageCase() == VideoStreamEvent.MessageCase.FRAME_RECEIVED) {
                    addHandle(handles, video.getFrameReceived().getBuffer().getHandle().getId());
                }
            }
            case CONNECT -> {
                var callback = event.getConnect();
                if (callback.hasResult()) {
                    var result = callback.getResult();
                    addHandle(handles, result.getRoom().getHandle().getId());
                    addHandle(handles, result.getLocalParticipant().getHandle().getId());
                    for (int i = 0; i < result.getParticipantsCount(); i++) {
                        var participant = result.getParticipants(i);
                        addHandle(handles, participant.getParticipant().getHandle().getId());
                        for (int j = 0; j < participant.getPublicationsCount(); j++) {
                            addHandle(handles,
                                    participant.getPublications(j).getHandle().getId());
                        }
                    }
                }
            }
            case PUBLISH_TRACK -> {
                var callback = event.getPublishTrack();
                if (callback.hasPublication()) {
                    addHandle(handles, callback.getPublication().getHandle().getId());
                }
            }
            case BYTE_STREAM_OPEN -> {
                var callback = event.getByteStreamOpen();
                if (callback.hasWriter()) {
                    addHandle(handles, callback.getWriter().getHandle().getId());
                }
            }
            case TEXT_STREAM_OPEN -> {
                var callback = event.getTextStreamOpen();
                if (callback.hasWriter()) {
                    addHandle(handles, callback.getWriter().getHandle().getId());
                }
            }
            case PUBLISH_DATA_TRACK -> {
                var callback = event.getPublishDataTrack();
                if (callback.hasTrack()) {
                    addHandle(handles, callback.getTrack().getHandle().getId());
                }
            }
            case NEW_CAPTURE_SOURCE -> {
                var callback = event.getNewCaptureSource();
                if (callback.hasSource()) {
                    OwnedCaptureSource source = callback.getSource();
                    addHandle(handles, source.getHandle().getId());
                    addHandle(handles, source.getInfo().getVideoSource().getHandle().getId());
                }
            }
            default -> {
                // No owned handles in logs, panic, reader events, RPC invocation, etc.
            }
        }
        return handles;
    }

    /**
     * Extracts every non-zero owned handle id transferred by a synchronous
     * request response.
     */
    public static List<Long> extractResponseHandles(FfiResponse response) {
        List<Long> handles = new ArrayList<>(2);
        switch (response.getMessageCase()) {
            case NEW_AUDIO_STREAM -> addHandle(handles,
                    response.getNewAudioStream().getStream().getHandle().getId());
            case AUDIO_STREAM_FROM_PARTICIPANT -> addHandle(handles,
                    response.getAudioStreamFromParticipant().getStream().getHandle().getId());
            case NEW_AUDIO_SOURCE -> addHandle(handles,
                    response.getNewAudioSource().getSource().getHandle().getId());
            case NEW_AUDIO_RESAMPLER -> addHandle(handles,
                    response.getNewAudioResampler().getResampler().getHandle().getId());
            case REMIX_AND_RESAMPLE -> addHandle(handles,
                    response.getRemixAndResample().getBuffer().getHandle().getId());
            case NEW_APM -> addHandle(handles, response.getNewApm().getApm().getHandle().getId());
            case NEW_SOX_RESAMPLER -> {
                if (response.getNewSoxResampler().hasResampler()) {
                    addHandle(handles,
                            response.getNewSoxResampler().getResampler().getHandle().getId());
                }
            }
            case NEW_PLATFORM_AUDIO -> {
                if (response.getNewPlatformAudio().hasPlatformAudio()) {
                    addHandle(handles,
                            response.getNewPlatformAudio().getPlatformAudio().getHandle().getId());
                }
            }
            case NEW_VIDEO_STREAM -> addHandle(handles,
                    response.getNewVideoStream().getStream().getHandle().getId());
            case VIDEO_STREAM_FROM_PARTICIPANT -> addHandle(handles,
                    response.getVideoStreamFromParticipant().getStream().getHandle().getId());
            case NEW_VIDEO_SOURCE -> addHandle(handles,
                    response.getNewVideoSource().getSource().getHandle().getId());
            case VIDEO_CONVERT -> {
                if (response.getVideoConvert().hasBuffer()) {
                    addHandle(handles,
                            response.getVideoConvert().getBuffer().getHandle().getId());
                }
            }
            case CREATE_VIDEO_TRACK -> addHandle(handles,
                    response.getCreateVideoTrack().getTrack().getHandle().getId());
            case CREATE_AUDIO_TRACK -> addHandle(handles,
                    response.getCreateAudioTrack().getTrack().getHandle().getId());
            case SUBSCRIBE_DATA_TRACK -> addHandle(handles,
                    response.getSubscribeDataTrack().getStream().getHandle().getId());
            default -> {
                // Response cases without owned handles (async ack, error-only, etc.).
            }
        }
        return handles;
    }

    /**
     * Drops every owned handle in an event. Individual drop failures are
     * logged and swallowed so one bad handle never prevents the remaining
     * handles from being released.
     */
    public static void dropEventHandles(FfiEvent event, FfiTransport transport) {
        List<Long> handles = extractEventHandles(event);
        for (long handleId : handles) {
            try {
                transport.dropHandle(handleId);
            } catch (Throwable t) {
                LOGGER.warn("Failed to drop owned FFI handle {} from event {}", handleId,
                        event.getMessageCase(), t);
            }
        }
    }

    /**
     * Extracts every non-zero owned handle id transferred by one {@code RoomEvent}
     * (participant, publication, track, data buffer, stream reader, data track).
     */
    public static List<Long> extractRoomEventHandles(RoomEvent roomEvent) {
        List<Long> handles = new ArrayList<>(2);
        collectRoomEventHandles(roomEvent, handles);
        return handles;
    }

    /**
     * Drops every owned handle carried by a room event with per-handle error
     * isolation. Used when no room/extension handler claims the event.
     */
    public static void dropRoomEventHandles(RoomEvent roomEvent, FfiTransport transport) {
        List<Long> handles = extractRoomEventHandles(roomEvent);
        for (long handleId : handles) {
            try {
                transport.dropHandle(handleId);
            } catch (Throwable t) {
                LOGGER.warn("Failed to drop owned FFI handle {} from room event {}", handleId,
                        roomEvent.getMessageCase(), t);
            }
        }
    }

    private static void collectRoomEventHandles(RoomEvent roomEvent, List<Long> handles) {
        if (roomEvent == null) {
            return;
        }
        switch (roomEvent.getMessageCase()) {
            case PARTICIPANT_CONNECTED -> addHandle(handles,
                    roomEvent.getParticipantConnected().getInfo().getHandle().getId());
            case TRACK_PUBLISHED -> addHandle(handles,
                    roomEvent.getTrackPublished().getPublication().getHandle().getId());
            case TRACK_SUBSCRIBED -> addHandle(handles,
                    roomEvent.getTrackSubscribed().getTrack().getHandle().getId());
            case DATA_PACKET_RECEIVED -> {
                var packet = roomEvent.getDataPacketReceived();
                if (packet.hasUser()) {
                    addHandle(handles, packet.getUser().getData().getHandle().getId());
                }
            }
            case BYTE_STREAM_OPENED -> addHandle(handles,
                    roomEvent.getByteStreamOpened().getReader().getHandle().getId());
            case TEXT_STREAM_OPENED -> addHandle(handles,
                    roomEvent.getTextStreamOpened().getReader().getHandle().getId());
            case DATA_TRACK_PUBLISHED -> addHandle(handles,
                    roomEvent.getDataTrackPublished().getTrack().getHandle().getId());
            default -> {
                // No owned handles in the other RoomEvent cases.
            }
        }
    }

    private static void addHandle(List<Long> handles, long handleId) {
        if (handleId != 0L) {
            handles.add(handleId);
        }
    }
}
