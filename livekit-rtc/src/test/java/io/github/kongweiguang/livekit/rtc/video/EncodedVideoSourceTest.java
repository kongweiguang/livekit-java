/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureEncodedVideoFrameRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureEncodedVideoFrameResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.CreateVideoTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.EncodedRateControl;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.TakeEncodedVideoSourceFeedbackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceType;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class EncodedVideoSourceTest {

    private static final long SOURCE_HANDLE = 5201L;

    private VideoTestFakeTransport fake;
    private FfiRuntime runtime;
    private final List<AutoCloseable> cleanup = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() {
        fake = new VideoTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
    }

    @AfterEach
    void tearDown() {
        for (AutoCloseable closeable : cleanup) {
            try {
                closeable.close();
            } catch (Throwable ignored) {
                // Best effort.
            }
        }
        cleanup.clear();
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
        assertThat(fake.dropsAfterDispose).as("drops after dispose").isEmpty();
        assertThat(fake.openBufferCount()).as("unclosed native buffers").isZero();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void constructorSendsEncodedSourceRequestAndValidatesDimensions() {
        fake.trackHandle(SOURCE_HANDLE);
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_SOURCE
                        ? sourceResponse(SOURCE_HANDLE, VideoSourceType.VIDEO_SOURCE_ENCODED)
                        : FfiResponse.getDefaultInstance();
        EncodedVideoSource source = new EncodedVideoSource(runtime, 640, 360);
        cleanup.add(source);

        assertThat(source.width()).isEqualTo(640);
        assertThat(source.height()).isEqualTo(360);
        var newSourceRequest = fake.lastRequest(FfiRequest.MessageCase.NEW_VIDEO_SOURCE)
                .getNewVideoSource();
        assertThat(newSourceRequest.getType()).isEqualTo(VideoSourceType.VIDEO_SOURCE_ENCODED);
        assertThat(newSourceRequest.getResolution().getWidth()).isEqualTo(640);
        assertThat(newSourceRequest.getResolution().getHeight()).isEqualTo(360);
        assertThat(newSourceRequest.hasIsScreencast()).isFalse();

        assertThatThrownBy(() -> new EncodedVideoSource(runtime, 0, 360))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new EncodedVideoSource(runtime, 640, 0))
                .isInstanceOf(IllegalArgumentException.class);
        fake.requestHandler = request -> sourceResponse(0L, VideoSourceType.VIDEO_SOURCE_ENCODED);
        assertThatThrownBy(() -> new EncodedVideoSource(runtime, 640, 360))
                .isInstanceOf(LiveKitException.class);
        fake.requestHandler = request -> FfiResponse.getDefaultInstance();
        assertThatThrownBy(() -> new EncodedVideoSource(runtime, 640, 360))
                .isInstanceOf(LiveKitException.class);
    }

    @Test
    void captureFrameSendsAccessUnitCopiesPayloadAndClosesNativeBuffer() {
        EncodedVideoSource source = createSource();
        byte[] payload = new byte[] {0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x11};
        FrameMetadata metadata = new FrameMetadata(55L, 3, new byte[] {9, 8});
        EncodedVideoFrame frame = new EncodedVideoFrame(
                payload, 1280, 720, VideoCodec.H265, EncodedFrameType.KEY, 777L, metadata);
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case CAPTURE_ENCODED_VIDEO_FRAME -> FfiResponse.newBuilder()
                    .setCaptureEncodedVideoFrame(CaptureEncodedVideoFrameResponse.newBuilder()
                            .setAccepted(true)
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };

        assertThat(source.captureFrame(frame)).isTrue();

        CaptureEncodedVideoFrameRequest capture = fake
                .lastRequest(FfiRequest.MessageCase.CAPTURE_ENCODED_VIDEO_FRAME)
                .getCaptureEncodedVideoFrame();
        assertThat(capture.getSourceHandle()).isEqualTo(SOURCE_HANDLE);
        assertThat(capture.getBuffer().getDataPtr()).isEqualTo(fake.lastBuffer().address);
        assertThat(capture.getBuffer().getDataLen()).isEqualTo(payload.length);
        assertThat(capture.getCodec()).isEqualTo(
                io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.H265);
        assertThat(capture.getFrameType()).isEqualTo(
                io.github.kongweiguang.livekit.rtc.internal.proto.EncodedFrameType
                        .ENCODED_FRAME_KEY);
        assertThat(capture.getWidth()).isEqualTo(1280);
        assertThat(capture.getHeight()).isEqualTo(720);
        assertThat(capture.getTimestampUs()).isEqualTo(777L);
        assertThat(capture.getMetadata().getUserTimestamp()).isEqualTo(55L);
        assertThat(capture.getMetadata().getFrameId()).isEqualTo(3);
        assertThat(capture.getMetadata().getUserData().toByteArray()).containsExactly(9, 8);
        assertThat(fake.lastBuffer().bytes).isEqualTo(payload);
        assertThat(fake.lastBuffer().closed).isTrue();
        assertThat(fake.openBufferCount()).isZero();

        fake.requestHandler = request -> FfiResponse.newBuilder()
                .setCaptureEncodedVideoFrame(CaptureEncodedVideoFrameResponse.newBuilder()
                        .setAccepted(false)
                        .buildPartial())
                .buildPartial();
        assertThat(source.captureFrame(new EncodedVideoFrame(
                payload, 1280, 720, VideoCodec.VP8, EncodedFrameType.DELTA, 778L))).isFalse();
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void captureRejectsUnsupportedFrameTypesAndClosedSource() {
        EncodedVideoSource source = createSource();
        byte[] payload = new byte[] {1, 2, 3};
        assertThatThrownBy(() -> source.captureFrame(new EncodedVideoFrame(
                payload, 16, 16, VideoCodec.VP8, EncodedFrameType.EMPTY, 1L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> source.captureFrame(new EncodedVideoFrame(
                payload, 16, 16, VideoCodec.VP8, EncodedFrameType.UNKNOWN, 1L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_ENCODED_VIDEO_FRAME))
                .isZero();
        assertThat(fake.openBufferCount()).isZero();

        source.close();
        assertThat(fake.liveHandles).doesNotContain(SOURCE_HANDLE);
        assertThat(countDrops(SOURCE_HANDLE)).isEqualTo(1);
        source.close();
        assertThat(countDrops(SOURCE_HANDLE)).isEqualTo(1);
        assertThat(source.captureFrame(new EncodedVideoFrame(
                payload, 16, 16, VideoCodec.VP8, EncodedFrameType.KEY, 1L))).isFalse();
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_ENCODED_VIDEO_FRAME))
                .isZero();
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void takeFeedbackParsesKeyframeAndRateControlAndReturnsEmptyWhenClosed() {
        EncodedVideoSource source = createSource();
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case TAKE_ENCODED_VIDEO_SOURCE_FEEDBACK -> FfiResponse.newBuilder()
                    .setTakeEncodedVideoSourceFeedback(
                            TakeEncodedVideoSourceFeedbackResponse.newBuilder()
                                    .setKeyframeRequested(true)
                                    .setRateControl(EncodedRateControl.newBuilder()
                                            .setTargetBitrateBps(1_250_000L)
                                            .setFramerateFps(29.97)
                                            .buildPartial())
                                    .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };

        EncodedVideoSourceFeedback feedback = source.takeFeedback();
        assertThat(feedback.keyframeRequested()).isTrue();
        assertThat(feedback.rateControl()).isNotNull();
        assertThat(feedback.rateControl().targetBitrateBps()).isEqualTo(1_250_000L);
        assertThat(feedback.rateControl().framerateFps()).isEqualTo(29.97);
        var feedbackRequest = fake
                .lastRequest(FfiRequest.MessageCase.TAKE_ENCODED_VIDEO_SOURCE_FEEDBACK)
                .getTakeEncodedVideoSourceFeedback();
        assertThat(feedbackRequest.getSourceHandle()).isEqualTo(SOURCE_HANDLE);

        fake.requestHandler = request -> FfiResponse.newBuilder()
                .setTakeEncodedVideoSourceFeedback(
                        TakeEncodedVideoSourceFeedbackResponse.newBuilder()
                                .setKeyframeRequested(false)
                                .buildPartial())
                .buildPartial();
        EncodedVideoSourceFeedback empty = source.takeFeedback();
        assertThat(empty.keyframeRequested()).isFalse();
        assertThat(empty.rateControl()).isNull();

        source.close();
        int requestsBefore = fake.requestCount(
                FfiRequest.MessageCase.TAKE_ENCODED_VIDEO_SOURCE_FEEDBACK);
        EncodedVideoSourceFeedback afterClose = source.takeFeedback();
        assertThat(afterClose.keyframeRequested()).isFalse();
        assertThat(afterClose.rateControl()).isNull();
        assertThat(fake.requestCount(FfiRequest.MessageCase.TAKE_ENCODED_VIDEO_SOURCE_FEEDBACK))
                .isEqualTo(requestsBefore);
    }

    @Test
    void encodedFrameRecordValidatesAndCopiesPayload() {
        byte[] payload = new byte[] {4, 5, 6};
        EncodedVideoFrame frame = new EncodedVideoFrame(
                payload, 16, 8, VideoCodec.VP8, EncodedFrameType.KEY, 10L);
        payload[0] = 99;
        assertThat(frame.data()).containsExactly(4, 5, 6);
        byte[] read = frame.data();
        read[0] = 77;
        assertThat(frame.data()).containsExactly(4, 5, 6);
        assertThat(frame.metadata()).isNull();

        assertThatThrownBy(() -> new EncodedVideoFrame(
                new byte[0], 16, 8, VideoCodec.VP8, EncodedFrameType.KEY, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new EncodedVideoFrame(
                null, 16, 8, VideoCodec.VP8, EncodedFrameType.KEY, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new EncodedVideoFrame(
                new byte[] {1}, 0, 8, VideoCodec.VP8, EncodedFrameType.KEY, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new EncodedVideoFrame(
                new byte[] {1}, 16, 8, null, EncodedFrameType.KEY, 1L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new EncodedVideoFrame(
                new byte[] {1}, 16, 8, VideoCodec.VP8, null, 1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void localVideoTrackFactorySupportsEncodedSource() {
        EncodedVideoSource source = createSource();
        long trackHandle = 9200L;
        fake.trackHandle(trackHandle);
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.CREATE_VIDEO_TRACK
                        ? FfiResponse.newBuilder()
                                .setCreateVideoTrack(CreateVideoTrackResponse.newBuilder()
                                        .setTrack(OwnedTrack.newBuilder()
                                                .setHandle(FfiOwnedHandle.newBuilder()
                                                        .setId(trackHandle))
                                                .setInfo(TrackInfo.newBuilder()
                                                        .setSid("TR_encoded")
                                                        .setName("encoded-video")
                                                        .setKind(TrackKind.KIND_VIDEO)
                                                        .setStreamState(
                                                                io.github.kongweiguang.livekit.rtc
                                                                        .internal.proto.StreamState
                                                                        .STATE_ACTIVE)
                                                        .setMuted(false)
                                                        .setRemote(false)
                                                        .buildPartial())
                                                .buildPartial())
                                        .buildPartial())
                                .buildPartial()
                        : FfiResponse.getDefaultInstance();

        LocalVideoTrack track = LocalVideoTrack.createVideoTrack("encoded-video", source);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        var createRequest = fake.lastRequest(FfiRequest.MessageCase.CREATE_VIDEO_TRACK)
                .getCreateVideoTrack();
        assertThat(createRequest.getName()).isEqualTo("encoded-video");
        assertThat(createRequest.getSourceHandle()).isEqualTo(SOURCE_HANDLE);
        assertThat(track.sid()).isEqualTo("TR_encoded");
        assertThat(fake.liveHandles).contains(trackHandle, SOURCE_HANDLE);
    }

    private EncodedVideoSource createSource() {
        fake.trackHandle(SOURCE_HANDLE);
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_SOURCE
                        ? sourceResponse(SOURCE_HANDLE, VideoSourceType.VIDEO_SOURCE_ENCODED)
                        : FfiResponse.getDefaultInstance();
        EncodedVideoSource source = new EncodedVideoSource(runtime, 320, 240);
        cleanup.add(source);
        return source;
    }

    private static FfiResponse sourceResponse(long handleId, VideoSourceType type) {
        return FfiResponse.newBuilder()
                .setNewVideoSource(NewVideoSourceResponse.newBuilder()
                        .setSource(OwnedVideoSource.newBuilder()
                                .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                                .setInfo(VideoSourceInfo.newBuilder()
                                        .setType(type)
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private int countDrops(long handleId) {
        int count = 0;
        for (Long dropped : fake.allDrops) {
            if (dropped == handleId) {
                count++;
            }
        }
        return count;
    }
}
