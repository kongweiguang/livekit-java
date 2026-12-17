/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.FieldDescriptor;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamFromParticipantResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpenCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureSourceInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.CreateAudioTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.CreateVideoTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewApmResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewCaptureSourceCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewPlatformAudioResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewSoxResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioFrameBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioResampler;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioStream;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedApm;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedByteStreamReader;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedCaptureSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedDataTrackStream;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedLocalDataTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedPlatformAudio;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRemoteDataTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedSoxResampler;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTextStreamReader;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTextStreamWriter;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoStream;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.RemixAndResampleResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.SubscribeDataTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpenCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.UserPacket;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoConvertResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamFromParticipantResponse;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * Protobuf descriptor gate proving every {@code FfiOwnedHandle} field reachable
 * from {@code FfiEvent} or {@code FfiResponse} is registered with an ownership
 * policy and actually extracted by {@link OwnedHandleExtractor}.
 */
class OwnedHandleCoverageTest {

    @Test
    void descriptorTraversalMatchesExtractorPolicyTableExactly() {
        Set<String> discovered = new TreeSet<>();
        discovered.addAll(discoverPaths(FfiEvent.getDescriptor()));
        discovered.addAll(discoverPaths(FfiResponse.getDescriptor()));

        assertThat(discovered).hasSize(34);
        assertThat(OwnedHandleExtractor.coveredFieldPaths()).isEqualTo(discovered);
        assertThat(OwnedHandleExtractor.ownershipPolicies().keySet()).isEqualTo(discovered);
        assertThat(OwnedHandleExtractor.ownershipPolicies().values()).doesNotContainNull();
    }

    @Test
    void extractsAllRoomEventOwnershipCases() {
        assertThat(OwnedHandleExtractor.extractEventHandles(participantConnectedEvent(101)))
                .containsExactly(101L);

        FfiEvent trackPublished = roomEvent(RoomEvent.newBuilder()
                .setTrackPublished(TrackPublished.newBuilder()
                        .setParticipantIdentity("p")
                        .setPublication(ownedTrackPublication(102))
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(trackPublished))
                .containsExactly(102L);

        FfiEvent trackSubscribed = roomEvent(RoomEvent.newBuilder()
                .setTrackSubscribed(TrackSubscribed.newBuilder()
                        .setParticipantIdentity("p")
                        .setTrack(ownedTrack(103))
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(trackSubscribed))
                .containsExactly(103L);

        FfiEvent dataPacket = roomEvent(RoomEvent.newBuilder()
                .setDataPacketReceived(DataPacketReceived.newBuilder()
                        .setKind(DataPacketKind.KIND_RELIABLE)
                        .setParticipantIdentity("p")
                        .setUser(UserPacket.newBuilder()
                                .setData(OwnedBuffer.newBuilder()
                                        .setHandle(handle(104))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(dataPacket)).containsExactly(104L);

        FfiEvent byteOpened = roomEvent(RoomEvent.newBuilder()
                .setByteStreamOpened(ByteStreamOpened.newBuilder()
                        .setParticipantIdentity("p")
                        .setReader(OwnedByteStreamReader.newBuilder()
                                .setHandle(handle(105))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(byteOpened)).containsExactly(105L);

        FfiEvent textOpened = roomEvent(RoomEvent.newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("p")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(handle(106))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(textOpened)).containsExactly(106L);

        FfiEvent dataTrackPublished = roomEvent(RoomEvent.newBuilder()
                .setDataTrackPublished(DataTrackPublished.newBuilder()
                        .setTrack(OwnedRemoteDataTrack.newBuilder()
                                .setHandle(handle(107))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(dataTrackPublished))
                .containsExactly(107L);
    }

    @Test
    void extractsMediaFrameAndAsyncCallbackHandles() {
        FfiEvent audioFrame = FfiEvent.newBuilder()
                .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                        .setStreamHandle(1L)
                        .setFrameReceived(AudioFrameReceived.newBuilder()
                                .setFrame(OwnedAudioFrameBuffer.newBuilder()
                                        .setHandle(handle(108))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(audioFrame)).containsExactly(108L);

        FfiEvent videoFrame = FfiEvent.newBuilder()
                .setVideoStreamEvent(VideoStreamEvent.newBuilder()
                        .setStreamHandle(2L)
                        .setFrameReceived(VideoFrameReceived.newBuilder()
                                .setBuffer(OwnedVideoBuffer.newBuilder()
                                        .setHandle(handle(109))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(videoFrame)).containsExactly(109L);

        ConnectCallback.ParticipantWithTracks first = ConnectCallback.ParticipantWithTracks
                .newBuilder()
                .setParticipant(ownedParticipant(203))
                .addPublications(ownedTrackPublication(204))
                .addPublications(ownedTrackPublication(205))
                .buildPartial();
        ConnectCallback.ParticipantWithTracks second = ConnectCallback.ParticipantWithTracks
                .newBuilder()
                .setParticipant(ownedParticipant(206))
                .addPublications(ownedTrackPublication(207))
                .buildPartial();
        ConnectCallback.Result result = ConnectCallback.Result.newBuilder()
                .setRoom(OwnedRoom.newBuilder().setHandle(handle(201)).buildPartial())
                .setLocalParticipant(ownedParticipant(202))
                .addParticipants(first)
                .addParticipants(second)
                .buildPartial();
        FfiEvent connect = FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(5L)
                        .setResult(result)
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(connect))
                .containsExactly(201L, 202L, 203L, 204L, 205L, 206L, 207L);

        FfiEvent publishTrack = FfiEvent.newBuilder()
                .setPublishTrack(PublishTrackCallback.newBuilder()
                        .setAsyncId(6L)
                        .setPublication(ownedTrackPublication(301))
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(publishTrack)).containsExactly(301L);

        FfiEvent byteStreamOpen = FfiEvent.newBuilder()
                .setByteStreamOpen(ByteStreamOpenCallback.newBuilder()
                        .setAsyncId(7L)
                        .setWriter(OwnedByteStreamWriter.newBuilder()
                                .setHandle(handle(302))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(byteStreamOpen)).containsExactly(302L);

        FfiEvent textStreamOpen = FfiEvent.newBuilder()
                .setTextStreamOpen(TextStreamOpenCallback.newBuilder()
                        .setAsyncId(8L)
                        .setWriter(OwnedTextStreamWriter.newBuilder()
                                .setHandle(handle(303))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(textStreamOpen)).containsExactly(303L);

        FfiEvent publishDataTrack = FfiEvent.newBuilder()
                .setPublishDataTrack(PublishDataTrackCallback.newBuilder()
                        .setAsyncId(9L)
                        .setTrack(OwnedLocalDataTrack.newBuilder()
                                .setHandle(handle(304))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(publishDataTrack)).containsExactly(304L);

        OwnedCaptureSource captureSource = OwnedCaptureSource.newBuilder()
                .setHandle(handle(305))
                .setInfo(CaptureSourceInfo.newBuilder()
                        .setVideoSource(OwnedVideoSource.newBuilder()
                                .setHandle(handle(306))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        FfiEvent newCaptureSource = FfiEvent.newBuilder()
                .setNewCaptureSource(NewCaptureSourceCallback.newBuilder()
                        .setAsyncId(10L)
                        .setSource(captureSource)
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(newCaptureSource))
                .containsExactly(305L, 306L);
    }

    @Test
    void videoFrameMetadataKeepsSameOwnedHandleExtractionPolicy() {
        FfiEvent videoFrame = FfiEvent.newBuilder()
                .setVideoStreamEvent(VideoStreamEvent.newBuilder()
                        .setStreamHandle(2L)
                        .setFrameReceived(VideoFrameReceived.newBuilder()
                                .setBuffer(OwnedVideoBuffer.newBuilder()
                                        .setHandle(handle(119))
                                        .buildPartial())
                                .setMetadata(io.github.kongweiguang.livekit.rtc.internal.proto
                                        .FrameMetadata.newBuilder()
                                        .setUserTimestamp(55L)
                                        .setFrameId(7)
                                        .setUserData(com.google.protobuf.ByteString
                                                .copyFrom(new byte[] {1, 2}))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(videoFrame))
                .containsExactly(119L);
        RecordingTransport transport = new RecordingTransport();
        OwnedHandleExtractor.dropEventHandles(videoFrame, transport);
        assertThat(transport.attemptedDrops).containsExactly(119L);
    }

    @Test
    void extractsEveryResponseOwnedHandleCase() {
        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                        .setStream(ownedAudioStream(401)).buildPartial())
                .buildPartial())).containsExactly(401L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setAudioStreamFromParticipant(AudioStreamFromParticipantResponse.newBuilder()
                        .setStream(ownedAudioStream(402)).buildPartial())
                .buildPartial())).containsExactly(402L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewAudioSource(NewAudioSourceResponse.newBuilder()
                        .setSource(OwnedAudioSource.newBuilder()
                                .setHandle(handle(403)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(403L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewAudioResampler(NewAudioResamplerResponse.newBuilder()
                        .setResampler(OwnedAudioResampler.newBuilder()
                                .setHandle(handle(404)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(404L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setRemixAndResample(RemixAndResampleResponse.newBuilder()
                        .setBuffer(OwnedAudioFrameBuffer.newBuilder()
                                .setHandle(handle(405)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(405L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewApm(NewApmResponse.newBuilder()
                        .setApm(OwnedApm.newBuilder().setHandle(handle(406)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(406L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewSoxResampler(NewSoxResamplerResponse.newBuilder()
                        .setResampler(OwnedSoxResampler.newBuilder()
                                .setHandle(handle(407)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(407L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewPlatformAudio(NewPlatformAudioResponse.newBuilder()
                        .setPlatformAudio(OwnedPlatformAudio.newBuilder()
                                .setHandle(handle(408)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(408L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewVideoStream(NewVideoStreamResponse.newBuilder()
                        .setStream(ownedVideoStream(409)).buildPartial())
                .buildPartial())).containsExactly(409L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setVideoStreamFromParticipant(VideoStreamFromParticipantResponse.newBuilder()
                        .setStream(ownedVideoStream(410)).buildPartial())
                .buildPartial())).containsExactly(410L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewVideoSource(NewVideoSourceResponse.newBuilder()
                        .setSource(OwnedVideoSource.newBuilder()
                                .setHandle(handle(411)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(411L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setVideoConvert(VideoConvertResponse.newBuilder()
                        .setBuffer(OwnedVideoBuffer.newBuilder()
                                .setHandle(handle(412)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(412L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setCreateVideoTrack(CreateVideoTrackResponse.newBuilder()
                        .setTrack(ownedTrack(413)).buildPartial())
                .buildPartial())).containsExactly(413L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setCreateAudioTrack(CreateAudioTrackResponse.newBuilder()
                        .setTrack(ownedTrack(414)).buildPartial())
                .buildPartial())).containsExactly(414L);

        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setSubscribeDataTrack(SubscribeDataTrackResponse.newBuilder()
                        .setStream(OwnedDataTrackStream.newBuilder()
                                .setHandle(handle(415)).buildPartial())
                        .buildPartial())
                .buildPartial())).containsExactly(415L);
    }

    @Test
    void phase3AudioHandlePoliciesAreRegisteredAndExtracted() {
        assertThat(OwnedHandleExtractor.ownershipPolicies())
                .containsEntry("new_audio_stream.stream.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("audio_stream_from_participant.stream.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("new_audio_source.source.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("new_sox_resampler.resampler.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("create_audio_track.track.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("audio_stream_event.frame_received.frame.handle",
                        OwnedHandleExtractor.OwnershipPolicy.STREAM_FRAME);

        FfiEvent frameEvent = FfiEvent.newBuilder()
                .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                        .setStreamHandle(501L)
                        .setFrameReceived(AudioFrameReceived.newBuilder()
                                .setFrame(OwnedAudioFrameBuffer.newBuilder()
                                        .setHandle(handle(601L))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(frameEvent)).containsExactly(601L);

        FfiResponse newStream = FfiResponse.newBuilder()
                .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                        .setStream(OwnedAudioStream.newBuilder()
                                .setHandle(handle(602L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractResponseHandles(newStream)).containsExactly(602L);
    }

    @Test
    void phase4VideoHandlePoliciesAreRegisteredAndExtracted() {
        assertThat(OwnedHandleExtractor.ownershipPolicies())
                .containsEntry("new_video_stream.stream.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("video_stream_from_participant.stream.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("new_video_source.source.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("video_convert.buffer.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("create_video_track.track.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("video_stream_event.frame_received.buffer.handle",
                        OwnedHandleExtractor.OwnershipPolicy.STREAM_FRAME);

        FfiEvent frameEvent = FfiEvent.newBuilder()
                .setVideoStreamEvent(VideoStreamEvent.newBuilder()
                        .setStreamHandle(502L)
                        .setFrameReceived(VideoFrameReceived.newBuilder()
                                .setBuffer(OwnedVideoBuffer.newBuilder()
                                        .setHandle(handle(611L))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(frameEvent)).containsExactly(611L);

        FfiResponse convert = FfiResponse.newBuilder()
                .setVideoConvert(VideoConvertResponse.newBuilder()
                        .setBuffer(OwnedVideoBuffer.newBuilder()
                                .setHandle(handle(612L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractResponseHandles(convert)).containsExactly(612L);
    }

    @Test
    void phase5bDataTrackAndApmOwnedHandlesAreRegisteredAndExtracted() {
        assertThat(OwnedHandleExtractor.ownershipPolicies())
                .containsEntry("publish_data_track.track.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("subscribe_data_track.stream.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("room_event.data_track_published.track.handle",
                        OwnedHandleExtractor.OwnershipPolicy.ROOM_OWNED)
                .containsEntry("new_apm.apm.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED);

        FfiEvent publishTrack = FfiEvent.newBuilder()
                .setPublishDataTrack(PublishDataTrackCallback.newBuilder()
                        .setAsyncId(1L)
                        .setTrack(OwnedLocalDataTrack.newBuilder()
                                .setHandle(handle(801L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(publishTrack)).containsExactly(801L);

        FfiEvent remoteTrack = roomEvent(RoomEvent.newBuilder()
                .setDataTrackPublished(DataTrackPublished.newBuilder()
                        .setTrack(OwnedRemoteDataTrack.newBuilder()
                                .setHandle(handle(802L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(remoteTrack)).containsExactly(802L);

        FfiResponse subscribe = FfiResponse.newBuilder()
                .setSubscribeDataTrack(SubscribeDataTrackResponse.newBuilder()
                        .setStream(OwnedDataTrackStream.newBuilder()
                                .setHandle(handle(803L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractResponseHandles(subscribe)).containsExactly(803L);

        FfiResponse newApm = FfiResponse.newBuilder()
                .setNewApm(NewApmResponse.newBuilder()
                        .setApm(OwnedApm.newBuilder()
                                .setHandle(handle(804L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractResponseHandles(newApm)).containsExactly(804L);
    }

    @Test
    void phase5DataStreamOwnedHandlesAreRegisteredAndExtracted() {
        assertThat(OwnedHandleExtractor.ownershipPolicies())
                .containsEntry("room_event.byte_stream_opened.reader.handle",
                        OwnedHandleExtractor.OwnershipPolicy.ROOM_OWNED)
                .containsEntry("room_event.text_stream_opened.reader.handle",
                        OwnedHandleExtractor.OwnershipPolicy.ROOM_OWNED)
                .containsEntry("byte_stream_open.writer.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED)
                .containsEntry("text_stream_open.writer.handle",
                        OwnedHandleExtractor.OwnershipPolicy.CALLER_OWNED);

        FfiEvent byteOpened = roomEvent(RoomEvent.newBuilder()
                .setByteStreamOpened(ByteStreamOpened.newBuilder()
                        .setParticipantIdentity("p")
                        .setReader(OwnedByteStreamReader.newBuilder()
                                .setHandle(handle(701L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(OwnedHandleExtractor.extractEventHandles(byteOpened)).containsExactly(701L);

        FfiEvent textOpen = FfiEvent.newBuilder()
                .setTextStreamOpen(TextStreamOpenCallback.newBuilder()
                        .setAsyncId(1L)
                        .setWriter(OwnedTextStreamWriter.newBuilder()
                                .setHandle(handle(702L))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThat(OwnedHandleExtractor.extractEventHandles(textOpen)).containsExactly(702L);
    }

    @Test
    void errorVariantsAndZeroHandleIdsAreIgnored() {
        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewSoxResampler(NewSoxResamplerResponse.newBuilder()
                        .setError("failed").buildPartial())
                .buildPartial())).isEmpty();
        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setNewPlatformAudio(NewPlatformAudioResponse.newBuilder()
                        .setError("failed").buildPartial())
                .buildPartial())).isEmpty();
        assertThat(OwnedHandleExtractor.extractResponseHandles(FfiResponse.newBuilder()
                .setVideoConvert(VideoConvertResponse.newBuilder()
                        .setError("failed").buildPartial())
                .buildPartial())).isEmpty();
        assertThat(OwnedHandleExtractor.extractEventHandles(participantConnectedEvent(0)))
                .isEmpty();
    }

    @Test
    void dropEventHandlesAttemptsEveryHandleEvenWhenOneDropFails() {
        RecordingTransport transport = new RecordingTransport();
        transport.failOnHandle = 201L;
        ConnectCallback.Result result = ConnectCallback.Result.newBuilder()
                .setRoom(OwnedRoom.newBuilder().setHandle(handle(201)).buildPartial())
                .setLocalParticipant(ownedParticipant(202))
                .buildPartial();
        FfiEvent event = FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(1L)
                        .setResult(result)
                        .buildPartial())
                .buildPartial();

        assertThatCode(() -> OwnedHandleExtractor.dropEventHandles(event, transport))
                .doesNotThrowAnyException();
        assertThat(transport.attemptedDrops).containsExactly(201L, 202L);
    }

    private static FfiEvent participantConnectedEvent(long handleId) {
        return roomEvent(RoomEvent.newBuilder()
                .setParticipantConnected(ParticipantConnected.newBuilder()
                        .setInfo(ownedParticipant(handleId))
                        .buildPartial())
                .buildPartial());
    }

    private static FfiEvent roomEvent(RoomEvent roomEvent) {
        return FfiEvent.newBuilder().setRoomEvent(roomEvent).buildPartial();
    }

    private static FfiOwnedHandle handle(long id) {
        return FfiOwnedHandle.newBuilder().setId(id).buildPartial();
    }

    private static OwnedParticipant ownedParticipant(long id) {
        return OwnedParticipant.newBuilder().setHandle(handle(id)).buildPartial();
    }

    private static OwnedTrack ownedTrack(long id) {
        return OwnedTrack.newBuilder().setHandle(handle(id)).buildPartial();
    }

    private static OwnedTrackPublication ownedTrackPublication(long id) {
        return OwnedTrackPublication.newBuilder().setHandle(handle(id)).buildPartial();
    }

    private static OwnedAudioStream ownedAudioStream(long id) {
        return OwnedAudioStream.newBuilder().setHandle(handle(id)).buildPartial();
    }

    private static OwnedVideoStream ownedVideoStream(long id) {
        return OwnedVideoStream.newBuilder().setHandle(handle(id)).buildPartial();
    }

    private static Set<String> discoverPaths(Descriptors.Descriptor root) {
        Set<String> paths = new TreeSet<>();
        walk(root, "", paths, new LinkedHashSet<>());
        return paths;
    }

    private static void walk(
            Descriptors.Descriptor descriptor,
            String prefix,
            Set<String> paths,
            Set<String> activeDescriptors) {
        if (!activeDescriptors.add(descriptor.getFullName())) {
            return;
        }
        try {
            for (FieldDescriptor field : descriptor.getFields()) {
                String path = prefix.isEmpty() ? field.getName() : prefix + "." + field.getName();
                if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                    continue;
                }
                Descriptors.Descriptor fieldType = field.getMessageType();
                if ("livekit.proto.FfiOwnedHandle".equals(fieldType.getFullName())) {
                    paths.add(path);
                    continue;
                }
                if (field.isMapField()) {
                    continue;
                }
                walk(fieldType, path, paths, activeDescriptors);
            }
        } finally {
            activeDescriptors.remove(descriptor.getFullName());
        }
    }

    private static final class RecordingTransport implements FfiTransport {

        final List<Long> attemptedDrops = new ArrayList<>();
        long failOnHandle = -1L;

        @Override
        public void initialize(
                Consumer<byte[]> eventCallback, boolean captureLogs, String sdk, String sdkVersion) {
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            return new byte[0];
        }

        @Override
        public boolean dropHandle(long handleId) {
            attemptedDrops.add(handleId);
            if (handleId == failOnHandle) {
                throw new IllegalStateException("simulated drop failure");
            }
            return true;
        }

        @Override
        public void dispose() {
        }
    }
}
