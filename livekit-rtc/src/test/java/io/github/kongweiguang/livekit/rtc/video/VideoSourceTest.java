/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.proto.CreateVideoTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceType;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import io.github.kongweiguang.livekit.rtc.track.VideoEncoderBackend;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class VideoSourceTest {

    private static final long SOURCE_HANDLE = 5001L;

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
    void constructorSendsNativeSourceRequestAndValidatesGeometry() {
        fake.trackHandle(SOURCE_HANDLE);
        installSourceResponse(SOURCE_HANDLE);
        VideoSource source = new VideoSource(runtime, 320, 240);
        cleanup.add(source);

        assertThat(source.width()).isEqualTo(320);
        assertThat(source.height()).isEqualTo(240);
        NewVideoSourceRequest newSourceRequest = fake
                .lastRequest(FfiRequest.MessageCase.NEW_VIDEO_SOURCE)
                .getNewVideoSource();
        assertThat(newSourceRequest.getType()).isEqualTo(VideoSourceType.VIDEO_SOURCE_NATIVE);
        assertThat(newSourceRequest.getResolution().getWidth()).isEqualTo(320);
        assertThat(newSourceRequest.getResolution().getHeight()).isEqualTo(240);
        assertThat(newSourceRequest.hasIsScreencast()).isTrue();
        assertThat(newSourceRequest.getIsScreencast()).isFalse();

        int before = fake.requestCount(FfiRequest.MessageCase.NEW_VIDEO_SOURCE);
        assertThatThrownBy(() -> new VideoSource(runtime, 0, 240))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VideoSource(runtime, 320, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(fake.requestCount(FfiRequest.MessageCase.NEW_VIDEO_SOURCE)).isEqualTo(before);

        installSourceResponse(0L);
        assertThatThrownBy(() -> new VideoSource(runtime, 320, 240))
                .isInstanceOf(LiveKitException.class);
        fake.requestHandler = request -> FfiResponse.getDefaultInstance();
        assertThatThrownBy(() -> new VideoSource(runtime, 320, 240))
                .isInstanceOf(LiveKitException.class);
    }

    @Test
    void captureRgbaFrameForwardsTimestampRotationMetadataAndClosesBufferImmediately() {
        fake.trackHandle(SOURCE_HANDLE);
        installSourceResponse(SOURCE_HANDLE);
        VideoSource source = new VideoSource(runtime, 320, 240);
        cleanup.add(source);

        VideoFrame frame = new VideoFrame(4, 3, VideoBufferType.RGBA, pattern(48));
        FrameMetadata metadata = new FrameMetadata(9876L, 12, new byte[] {1, 2, 3});
        source.captureFrame(frame, 123_456L, VideoRotation.ROTATION_270, metadata);

        var capture = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .getCaptureVideoFrame();
        assertThat(capture.getSourceHandle()).isEqualTo(SOURCE_HANDLE);
        assertThat(capture.getTimestampUs()).isEqualTo(123_456L);
        assertThat(capture.getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_270);
        assertThat(capture.getMetadata().getUserTimestamp()).isEqualTo(9876L);
        assertThat(capture.getMetadata().getFrameId()).isEqualTo(12);
        assertThat(capture.getMetadata().getUserData().toByteArray())
                .containsExactly(1, 2, 3);
        VideoBufferInfo buffer = capture.getBuffer();
        assertThat(buffer.getType())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.RGBA);
        assertThat(buffer.getWidth()).isEqualTo(4);
        assertThat(buffer.getHeight()).isEqualTo(3);
        assertThat(buffer.getStride()).isEqualTo(16);
        assertThat(buffer.getComponentsCount()).isZero();
        assertThat(buffer.getDataPtr()).isEqualTo(fake.lastBuffer().address);
        assertThat(fake.lastBuffer().bytes).isEqualTo(frame.data());
        assertThat(fake.lastBuffer().closed).isTrue();
        assertThat(fake.openBufferCount()).isZero();
        assertThat(fake.liveHandles).contains(SOURCE_HANDLE);
    }

    @Test
    void capturePlanarI420OddFrameBuildsExactPlaneComponents() {
        fake.trackHandle(SOURCE_HANDLE);
        installSourceResponse(SOURCE_HANDLE);
        VideoSource source = new VideoSource(runtime, 17, 13);
        cleanup.add(source);
        VideoFrame frame = new VideoFrame(17, 13, VideoBufferType.I420, pattern(347));

        source.captureFrame(frame, 42L, VideoRotation.ROTATION_90);

        var capture = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .getCaptureVideoFrame();
        assertThat(capture.getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_90);
        assertThat(capture.getTimestampUs()).isEqualTo(42L);
        assertThat(capture.hasMetadata()).isFalse();
        VideoBufferInfo buffer = capture.getBuffer();
        long base = buffer.getDataPtr();
        assertThat(buffer.getStride()).isZero();
        assertThat(buffer.getType())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I420);
        assertThat(buffer.getComponentsCount()).isEqualTo(3);
        assertThat(buffer.getComponents(0).getDataPtr()).isEqualTo(base);
        assertThat(buffer.getComponents(0).getStride()).isEqualTo(17);
        assertThat(buffer.getComponents(0).getSize()).isEqualTo(221);
        assertThat(buffer.getComponents(1).getDataPtr()).isEqualTo(base + 221);
        assertThat(buffer.getComponents(1).getStride()).isEqualTo(9);
        assertThat(buffer.getComponents(1).getSize()).isEqualTo(63);
        assertThat(buffer.getComponents(2).getDataPtr()).isEqualTo(base + 221 + 63);
        assertThat(buffer.getComponents(2).getStride()).isEqualTo(9);
        assertThat(buffer.getComponents(2).getSize()).isEqualTo(63);
        assertThat(fake.lastBuffer().bytes).isEqualTo(frame.data());
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void captureFailureStillClosesNativeBuffer() {
        fake.trackHandle(SOURCE_HANDLE);
        installSourceResponse(SOURCE_HANDLE);
        VideoSource source = new VideoSource(runtime, 4, 3);
        cleanup.add(source);
        fake.requestHandler = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) {
                throw new IllegalStateException("native capture rejected");
            }
            return FfiResponse.getDefaultInstance();
        };
        VideoFrame frame = new VideoFrame(4, 3, VideoBufferType.RGBA, new byte[48]);
        assertThatThrownBy(() -> source.captureFrame(frame))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("native capture rejected");
        assertThat(fake.openBufferCount()).isZero();
        assertThat(fake.liveHandles).contains(SOURCE_HANDLE);
    }

    @Test
    void closeIsIdempotentAndCaptureAfterCloseIsNoOp() {
        fake.trackHandle(SOURCE_HANDLE);
        installSourceResponse(SOURCE_HANDLE);
        VideoSource source = new VideoSource(runtime, 4, 3);
        cleanup.add(source);
        VideoFrame frame = new VideoFrame(4, 3, VideoBufferType.RGBA, new byte[48]);

        source.captureFrame(frame);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isEqualTo(1);

        source.close();
        assertThat(fake.liveHandles).doesNotContain(SOURCE_HANDLE);
        assertThat(countDrops(SOURCE_HANDLE)).isEqualTo(1);
        source.close();
        assertThat(countDrops(SOURCE_HANDLE)).isEqualTo(1);

        source.captureFrame(frame);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isEqualTo(1);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void captureRejectsNullArgumentsWithoutNativeRequests() {
        fake.trackHandle(SOURCE_HANDLE);
        installSourceResponse(SOURCE_HANDLE);
        VideoSource source = new VideoSource(runtime, 4, 3);
        cleanup.add(source);
        VideoFrame frame = new VideoFrame(4, 3, VideoBufferType.RGBA, new byte[48]);

        assertThatThrownBy(() -> source.captureFrame(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> source.captureFrame(frame, 0L, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isZero();
    }

    @Test
    void localVideoTrackFactorySendsCreateRequestAndAdoptsTrackHandle() {
        fake.trackHandle(SOURCE_HANDLE);
        long trackHandle = 9100L;
        fake.trackHandle(trackHandle);
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case NEW_VIDEO_SOURCE -> sourceResponse(SOURCE_HANDLE);
            case CREATE_VIDEO_TRACK -> FfiResponse.newBuilder()
                    .setCreateVideoTrack(CreateVideoTrackResponse.newBuilder()
                            .setTrack(OwnedTrack.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder().setId(trackHandle))
                                    .setInfo(TrackInfo.newBuilder()
                                            .setSid("TR_video")
                                            .setName("camera")
                                            .setKind(TrackKind.KIND_VIDEO)
                                            .setStreamState(
                                                    io.github.kongweiguang.livekit.rtc.internal.proto
                                                            .StreamState.STATE_ACTIVE)
                                            .setMuted(false)
                                            .setRemote(false)
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
        VideoSource source = new VideoSource(runtime, 320, 240);
        cleanup.add(source);

        LocalVideoTrack track = LocalVideoTrack.createVideoTrack("camera", source);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        var createRequest = fake.lastRequest(FfiRequest.MessageCase.CREATE_VIDEO_TRACK)
                .getCreateVideoTrack();
        assertThat(createRequest.getName()).isEqualTo("camera");
        assertThat(createRequest.getSourceHandle()).isEqualTo(SOURCE_HANDLE);
        assertThat(track.sid()).isEqualTo("TR_video");
        assertThat(track.name()).isEqualTo("camera");
        assertThat(fake.liveHandles).contains(trackHandle, SOURCE_HANDLE);

        DomainInternals.closeTrackHandle(track);
        assertThat(fake.liveHandles).doesNotContain(trackHandle);
        assertThat(fake.liveHandles).contains(SOURCE_HANDLE);
        assertThat(countDrops(trackHandle)).isEqualTo(1);
    }

    private void installSourceResponse(long handleId) {
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_SOURCE
                        ? sourceResponse(handleId)
                        : FfiResponse.getDefaultInstance();
    }

    private static FfiResponse sourceResponse(long handleId) {
        return FfiResponse.newBuilder()
                .setNewVideoSource(NewVideoSourceResponse.newBuilder()
                        .setSource(OwnedVideoSource.newBuilder()
                                .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                                .setInfo(VideoSourceInfo.newBuilder()
                                        .setType(VideoSourceType.VIDEO_SOURCE_NATIVE)
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static byte[] pattern(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) (i * 7 + 3);
        }
        return data;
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
