/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoConvertRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoConvertResponse;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoFrameCodec;
import java.util.Arrays;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class VideoFrameTest {

    private VideoTestFakeTransport fake;
    private FfiRuntime runtime;

    @BeforeEach
    void setUp() {
        fake = new VideoTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
    }

    @AfterEach
    void tearDown() {
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
        assertThat(fake.dropsAfterDispose).as("drops after dispose").isEmpty();
        assertThat(fake.openBufferCount()).as("unclosed native buffers").isZero();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void expectedSizeMatchesPackedLayoutForOddAndEvenDimensions() {
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.RGBA)).isEqualTo(884);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.ABGR)).isEqualTo(884);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.ARGB)).isEqualTo(884);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.BGRA)).isEqualTo(884);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.RGB24)).isEqualTo(663);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.I420)).isEqualTo(347);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.I420A)).isEqualTo(568);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.I422)).isEqualTo(455);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.I444)).isEqualTo(663);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.I010)).isEqualTo(694);
        assertThat(VideoFrame.expectedSize(17, 13, VideoBufferType.NV12)).isEqualTo(347);

        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.RGBA)).isEqualTo(12_288);
        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.RGB24)).isEqualTo(9_216);
        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.I420)).isEqualTo(4_608);
        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.I420A)).isEqualTo(7_680);
        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.I422)).isEqualTo(6_144);
        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.I444)).isEqualTo(9_216);
        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.I010)).isEqualTo(9_216);
        assertThat(VideoFrame.expectedSize(64, 48, VideoBufferType.NV12)).isEqualTo(4_608);
    }

    @Test
    void constructorValidatesGeometryTypeAndPayloadAndCopiesDefensively() {
        byte[] source = new byte[347];
        source[0] = 7;
        VideoFrame frame = new VideoFrame(17, 13, VideoBufferType.I420, source);
        source[0] = 99;
        assertThat(frame.width()).isEqualTo(17);
        assertThat(frame.height()).isEqualTo(13);
        assertThat(frame.type()).isEqualTo(VideoBufferType.I420);
        assertThat(frame.data()[0]).isEqualTo((byte) 7);

        byte[] read = frame.data();
        read[0] = 42;
        assertThat(frame.data()[0]).isEqualTo((byte) 7);

        assertThatThrownBy(() -> new VideoFrame(0, 13, VideoBufferType.I420, new byte[347]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VideoFrame(17, 0, VideoBufferType.I420, new byte[347]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VideoFrame(17, 13, null, new byte[347]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VideoFrame(17, 13, VideoBufferType.I420, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VideoFrame(17, 13, VideoBufferType.I420, new byte[346]))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new VideoFrame(1, 1, VideoBufferType.RGBA, new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void convertSendsPackedBufferInfoAndDropsResponseHandleImmediately() {
        byte[] sourceData = new byte[4 * 3 * 4];
        for (int i = 0; i < sourceData.length; i++) {
            sourceData[i] = (byte) (i + 1);
        }
        VideoFrame source = new VideoFrame(4, 3, VideoBufferType.RGBA, sourceData);

        long handleId = 7001L;
        long address = 0x310000L;
        byte[] convertedPacked = new byte[20];
        for (int i = 0; i < convertedPacked.length; i++) {
            convertedPacked[i] = (byte) (0xA0 + i);
        }
        fake.trackHandle(handleId);
        fake.preloadMemory(address, convertedPacked);
        fake.requestHandler = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.VIDEO_CONVERT) {
                return FfiResponse.newBuilder()
                        .setVideoConvert(VideoConvertResponse.newBuilder()
                                .setBuffer(OwnedVideoBuffer.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                                        .setInfo(VideoBufferInfo.newBuilder()
                                                .setType(io.github.kongweiguang.livekit.rtc
                                                        .internal.proto.VideoBufferType.I420)
                                                .setWidth(4)
                                                .setHeight(3)
                                                .setDataPtr(address)
                                                .setStride(0)
                                                .buildPartial())
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial();
            }
            return FfiResponse.getDefaultInstance();
        };

        VideoFrame converted = source.convert(VideoBufferType.I420, false, runtime);

        assertThat(converted.width()).isEqualTo(4);
        assertThat(converted.height()).isEqualTo(3);
        assertThat(converted.type()).isEqualTo(VideoBufferType.I420);
        assertThat(converted.data()).isEqualTo(convertedPacked);
        assertThat(fake.liveHandles).doesNotContain(handleId);
        assertThat(countDrops(handleId)).isEqualTo(1);
        assertThat(fake.openBufferCount()).isZero();

        VideoConvertRequest request = fake.lastRequest(FfiRequest.MessageCase.VIDEO_CONVERT)
                .getVideoConvert();
        assertThat(request.getDstType())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I420);
        assertThat(request.getFlipY()).isFalse();
        VideoBufferInfo info = request.getBuffer();
        assertThat(info.getType())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.RGBA);
        assertThat(info.getWidth()).isEqualTo(4);
        assertThat(info.getHeight()).isEqualTo(3);
        assertThat(info.getStride()).isEqualTo(16);
        assertThat(info.getComponentsCount()).isZero();
        assertThat(info.getDataPtr()).isEqualTo(fake.lastBuffer().address);
        assertThat(fake.lastBuffer().bytes).isEqualTo(sourceData);
    }

    @Test
    void convertForwardsFlipYAndPlanarComponentsForOddDimensions() {
        byte[] sourceData = new byte[347];
        for (int i = 0; i < sourceData.length; i++) {
            sourceData[i] = (byte) (i * 3);
        }
        VideoFrame source = new VideoFrame(17, 13, VideoBufferType.I420, sourceData);

        long handleId = 7002L;
        fake.trackHandle(handleId);
        long yAddress = 0x320000L;
        long uAddress = 0x321000L;
        long vAddress = 0x322000L;
        int yStride = 32;
        int chromaStride = 16;
        byte[] yNative = planeWithPadding(13, yStride, 17, 10);
        byte[] uNative = planeWithPadding(7, chromaStride, 9, 20);
        byte[] vNative = planeWithPadding(7, chromaStride, 9, 30);
        fake.preloadMemory(yAddress, yNative);
        fake.preloadMemory(uAddress, uNative);
        fake.preloadMemory(vAddress, vNative);

        byte[] expected = new byte[347];
        copyPlane(yNative, yStride, 17, 13, expected, 0);
        copyPlane(uNative, chromaStride, 9, 7, expected, 221);
        copyPlane(vNative, chromaStride, 9, 7, expected, 221 + 63);

        fake.requestHandler = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.VIDEO_CONVERT) {
                return FfiResponse.newBuilder()
                        .setVideoConvert(VideoConvertResponse.newBuilder()
                                .setBuffer(OwnedVideoBuffer.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                                        .setInfo(VideoBufferInfo.newBuilder()
                                                .setType(io.github.kongweiguang.livekit.rtc
                                                        .internal.proto.VideoBufferType.I420)
                                                .setWidth(17)
                                                .setHeight(13)
                                                .setDataPtr(yAddress)
                                                .setStride(0)
                                                .addComponents(component(yAddress, yStride,
                                                        yStride * 13))
                                                .addComponents(component(uAddress, chromaStride,
                                                        chromaStride * 7))
                                                .addComponents(component(vAddress, chromaStride,
                                                        chromaStride * 7))
                                                .buildPartial())
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial();
            }
            return FfiResponse.getDefaultInstance();
        };

        VideoFrame converted = source.convert(VideoBufferType.I420, true, runtime);
        assertThat(converted.type()).isEqualTo(VideoBufferType.I420);
        assertThat(converted.width()).isEqualTo(17);
        assertThat(converted.height()).isEqualTo(13);
        assertThat(converted.data()).isEqualTo(expected);
        assertThat(countDrops(handleId)).isEqualTo(1);
        assertThat(fake.openBufferCount()).isZero();

        VideoConvertRequest request = fake.lastRequest(FfiRequest.MessageCase.VIDEO_CONVERT)
                .getVideoConvert();
        assertThat(request.getFlipY()).isTrue();
        assertThat(request.getBuffer().getComponentsCount()).isEqualTo(3);
        assertThat(request.getBuffer().getComponents(0).getStride()).isEqualTo(17);
        assertThat(request.getBuffer().getComponents(0).getSize()).isEqualTo(221);
        assertThat(request.getBuffer().getComponents(1).getStride()).isEqualTo(9);
        assertThat(request.getBuffer().getComponents(1).getSize()).isEqualTo(63);
        assertThat(request.getBuffer().getComponents(2).getDataPtr())
                .isEqualTo(request.getBuffer().getDataPtr() + 221 + 63);
        assertThat(request.getBuffer().getDataPtr()).isEqualTo(fake.lastBuffer().address);
    }

    @Test
    void convertUnpacksPackedBufferWithPaddedStride() {
        VideoFrame source = new VideoFrame(3, 2, VideoBufferType.RGBA, new byte[24]);
        long handleId = 7003L;
        long address = 0x330000L;
        int stride = 16;
        int rowBytes = 12;
        byte[] nativeRows = new byte[stride * 2];
        Arrays.fill(nativeRows, (byte) 0xEE);
        for (int r = 0; r < 2; r++) {
            for (int c = 0; c < rowBytes; c++) {
                nativeRows[r * stride + c] = (byte) (r * rowBytes + c + 1);
            }
        }
        fake.trackHandle(handleId);
        fake.preloadMemory(address, nativeRows);
        fake.requestHandler = request -> FfiResponse.newBuilder()
                .setVideoConvert(VideoConvertResponse.newBuilder()
                        .setBuffer(OwnedVideoBuffer.newBuilder()
                                .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                                .setInfo(VideoBufferInfo.newBuilder()
                                        .setType(io.github.kongweiguang.livekit.rtc.internal.proto
                                                .VideoBufferType.RGBA)
                                        .setWidth(3)
                                        .setHeight(2)
                                        .setDataPtr(address)
                                        .setStride(stride)
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();

        VideoFrame converted = source.convert(VideoBufferType.RGBA, false, runtime);
        byte[] expected = new byte[24];
        for (int i = 0; i < 24; i++) {
            expected[i] = (byte) (i + 1);
        }
        assertThat(converted.data()).isEqualTo(expected);
        assertThat(countDrops(handleId)).isEqualTo(1);
    }

    @Test
    void convertErrorResponseThrowsAndClosesBuffer() {
        VideoFrame source = new VideoFrame(2, 2, VideoBufferType.RGBA, new byte[16]);
        fake.requestHandler = request -> FfiResponse.newBuilder()
                .setVideoConvert(VideoConvertResponse.newBuilder()
                        .setError("unsupported conversion")
                        .buildPartial())
                .buildPartial();

        assertThatThrownBy(() -> source.convert(VideoBufferType.I420, false, runtime))
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("unsupported conversion");
        assertThat(fake.openBufferCount()).isZero();
        assertThat(fake.liveHandles).isEmpty();
    }

    @Test
    void malformedNativeBuffersThrowAndStillDropOwnedHandle() {
        long handleId = 7004L;
        fake.trackHandle(handleId);
        long address = 0x340000L;
        fake.preloadMemory(address, new byte[1024]);
        VideoBufferInfo badStride = VideoBufferInfo.newBuilder()
                .setType(io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I420)
                .setWidth(17)
                .setHeight(13)
                .setDataPtr(address)
                .addComponents(component(address, 8, 1024))
                .addComponents(component(address, 16, 1024))
                .addComponents(component(address, 16, 1024))
                .buildPartial();
        OwnedVideoBuffer owned = OwnedVideoBuffer.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                .setInfo(badStride)
                .buildPartial();
        assertThatThrownBy(() -> VideoFrameCodec.fromOwnedBuffer(owned, runtime))
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("stride");
        assertThat(countDrops(handleId)).isEqualTo(1);

        long handleId2 = 7005L;
        fake.trackHandle(handleId2);
        OwnedVideoBuffer missingPointer = OwnedVideoBuffer.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder().setId(handleId2))
                .setInfo(VideoBufferInfo.newBuilder()
                        .setType(io.github.kongweiguang.livekit.rtc.internal.proto
                                .VideoBufferType.RGBA)
                        .setWidth(2)
                        .setHeight(2)
                        .setDataPtr(0L)
                        .buildPartial())
                .buildPartial();
        assertThatThrownBy(() -> VideoFrameCodec.fromOwnedBuffer(missingPointer, runtime))
                .isInstanceOf(LiveKitException.class);
        assertThat(countDrops(handleId2)).isEqualTo(1);
    }

    private static VideoBufferInfo.ComponentInfo component(long pointer, int stride, int size) {
        return VideoBufferInfo.ComponentInfo.newBuilder()
                .setDataPtr(pointer)
                .setStride(stride)
                .setSize(size)
                .buildPartial();
    }

    private static byte[] planeWithPadding(int rows, int stride, int rowBytes, int base) {
        byte[] plane = new byte[rows * stride];
        Arrays.fill(plane, (byte) 0xCC);
        for (int row = 0; row < rows; row++) {
            for (int col = 0; col < rowBytes; col++) {
                plane[row * stride + col] = (byte) (base + row + col);
            }
        }
        return plane;
    }

    private static void copyPlane(
            byte[] source, int stride, int rowBytes, int rows, byte[] destination, int offset) {
        for (int row = 0; row < rows; row++) {
            System.arraycopy(
                    source, row * stride, destination, offset + row * rowBytes, rowBytes);
        }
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
