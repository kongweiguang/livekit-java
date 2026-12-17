/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.video;

import com.google.protobuf.ByteString;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureVideoFrameRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoConvertRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoConvertResponse;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.video.EncodedFrameType;
import io.github.kongweiguang.livekit.rtc.video.FrameMetadata;
import io.github.kongweiguang.livekit.rtc.video.VideoBufferType;
import io.github.kongweiguang.livekit.rtc.video.VideoFrame;
import io.github.kongweiguang.livekit.rtc.video.VideoRotation;
import java.util.Objects;

/**
 * Packed frame geometry, native buffer layout conversion and FFI video request
 * helpers.
 *
 * <p>All layout arithmetic is done with {@code long} intermediates so odd
 * dimensions and oversized requests fail cleanly instead of overflowing. Native
 * buffers are always unpacked row-by-row using each plane's reported stride
 * (or the packed stride) into tightly packed Java arrays, and owned frame
 * handles are dropped in a {@code finally} block even when validation or memory
 * reads fail.
 */
public final class VideoFrameCodec {

    private VideoFrameCodec() {
    }

    private record Plane(int offset, int rowBytes, int rows, int size) {
    }

    /** Returns the packed byte size required for a frame geometry. */
    public static int expectedSize(int width, int height, VideoBufferType type) {
        if (width <= 0) {
            throw new IllegalArgumentException("width must be positive: " + width);
        }
        if (height <= 0) {
            throw new IllegalArgumentException("height must be positive: " + height);
        }
        if (type == null) {
            throw new IllegalArgumentException("type must not be null");
        }
        long total;
        if (isPlanar(type)) {
            Plane[] planes = planarPlanes(type, width, height);
            total = planes[planes.length - 1].offset() + (long) planes[planes.length - 1].size();
        } else {
            long rowBytes = packedRowBytes(type, width);
            long size = rowBytes * height;
            if (size > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(
                        "video frame payload exceeds Java array limit: " + size + " bytes");
            }
            return (int) size;
        }
        if (total > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "video frame payload exceeds Java array limit: " + total + " bytes");
        }
        return (int) total;
    }

    public static boolean isPlanar(VideoBufferType type) {
        return switch (type) {
            case I420, I420A, I422, I444, I010, NV12 -> true;
            case RGBA, ABGR, ARGB, BGRA, RGB24 -> false;
        };
    }

    private static int packedRowBytes(VideoBufferType type, int width) {
        long rowBytes = switch (type) {
            case RGBA, ABGR, ARGB, BGRA -> (long) width * 4L;
            case RGB24 -> (long) width * 3L;
            default -> throw new IllegalArgumentException(
                    "packed row bytes requested for planar type " + type);
        };
        if (rowBytes <= 0 || rowBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("invalid packed row size: " + rowBytes);
        }
        return (int) rowBytes;
    }

    private static Plane[] planarPlanes(VideoBufferType type, int width, int height) {
        long chromaWidth = (width + 1L) / 2L;
        long chromaHeight = (height + 1L) / 2L;
        return switch (type) {
            case I420 -> planes(
                    new long[] {width, height},
                    new long[] {chromaWidth, chromaHeight},
                    new long[] {chromaWidth, chromaHeight});
            case I420A -> planes(
                    new long[] {width, height},
                    new long[] {chromaWidth, chromaHeight},
                    new long[] {chromaWidth, chromaHeight},
                    new long[] {width, height});
            case I422 -> planes(
                    new long[] {width, height},
                    new long[] {chromaWidth, height},
                    new long[] {chromaWidth, height});
            case I444 -> planes(
                    new long[] {width, height},
                    new long[] {width, height},
                    new long[] {width, height});
            case I010 -> planes(
                    new long[] {2L * width, height},
                    new long[] {2L * chromaWidth, chromaHeight},
                    new long[] {2L * chromaWidth, chromaHeight});
            case NV12 -> planes(
                    new long[] {width, height},
                    new long[] {2L * chromaWidth, chromaHeight});
            default -> throw new IllegalArgumentException("not a planar type: " + type);
        };
    }

    private static Plane[] planes(long[]... specifications) {
        Plane[] result = new Plane[specifications.length];
        long offset = 0L;
        for (int i = 0; i < specifications.length; i++) {
            long rowBytesLong = specifications[i][0];
            long rowsLong = specifications[i][1];
            long sizeLong = rowBytesLong * rowsLong;
            long end = offset + sizeLong;
            if (rowBytesLong <= 0 || rowsLong <= 0
                    || rowBytesLong > Integer.MAX_VALUE
                    || sizeLong > Integer.MAX_VALUE
                    || end > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(
                        "video plane geometry exceeds Java array limit");
            }
            result[i] = new Plane(
                    (int) offset, (int) rowBytesLong, (int) rowsLong, (int) sizeLong);
            offset = end;
        }
        return result;
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType toProto(
            VideoBufferType type) {
        return switch (type) {
            case RGBA ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.RGBA;
            case ABGR ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.ABGR;
            case ARGB ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.ARGB;
            case BGRA ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.BGRA;
            case RGB24 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.RGB24;
            case I420 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I420;
            case I420A ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I420A;
            case I422 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I422;
            case I444 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I444;
            case I010 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I010;
            case NV12 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.NV12;
        };
    }

    public static VideoBufferType fromProto(
            io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType type) {
        return switch (type) {
            case RGBA -> VideoBufferType.RGBA;
            case ABGR -> VideoBufferType.ABGR;
            case ARGB -> VideoBufferType.ARGB;
            case BGRA -> VideoBufferType.BGRA;
            case RGB24 -> VideoBufferType.RGB24;
            case I420 -> VideoBufferType.I420;
            case I420A -> VideoBufferType.I420A;
            case I422 -> VideoBufferType.I422;
            case I444 -> VideoBufferType.I444;
            case I010 -> VideoBufferType.I010;
            case NV12 -> VideoBufferType.NV12;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation toProto(
            VideoRotation rotation) {
        return switch (rotation) {
            case ROTATION_0 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                            .VIDEO_ROTATION_0;
            case ROTATION_90 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                            .VIDEO_ROTATION_90;
            case ROTATION_180 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                            .VIDEO_ROTATION_180;
            case ROTATION_270 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                            .VIDEO_ROTATION_270;
        };
    }

    public static VideoRotation fromProto(
            io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation rotation) {
        return switch (rotation) {
            case VIDEO_ROTATION_0 -> VideoRotation.ROTATION_0;
            case VIDEO_ROTATION_90 -> VideoRotation.ROTATION_90;
            case VIDEO_ROTATION_180 -> VideoRotation.ROTATION_180;
            case VIDEO_ROTATION_270 -> VideoRotation.ROTATION_270;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.EncodedFrameType toProto(
            EncodedFrameType type) {
        return switch (type) {
            case KEY ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.EncodedFrameType
                            .ENCODED_FRAME_KEY;
            case DELTA ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.EncodedFrameType
                            .ENCODED_FRAME_DELTA;
            case EMPTY, UNKNOWN -> throw new IllegalArgumentException(
                    "encoded frame type " + type + " is not supported by livekit-ffi 0.18.0");
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec toProto(
            io.github.kongweiguang.livekit.rtc.track.VideoCodec codec) {
        return switch (codec) {
            case VP8 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP8;
            case H264 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.H264;
            case AV1 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.AV1;
            case VP9 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP9;
            case H265 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.H265;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadata toProto(
            FrameMetadata metadata) {
        io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadata.Builder builder =
                io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadata.newBuilder();
        if (metadata.userTimestamp() != null) {
            builder.setUserTimestamp(metadata.userTimestamp());
        }
        if (metadata.frameId() != null) {
            builder.setFrameId(metadata.frameId());
        }
        if (metadata.userData() != null) {
            builder.setUserData(ByteString.copyFrom(metadata.userData()));
        }
        return builder.buildPartial();
    }

    public static FrameMetadata fromProto(
            io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadata metadata) {
        Long userTimestamp = metadata.hasUserTimestamp() ? metadata.getUserTimestamp() : null;
        Integer frameId = metadata.hasFrameId() ? metadata.getFrameId() : null;
        byte[] userData = metadata.hasUserData()
                ? metadata.getUserData().toByteArray() : null;
        return new FrameMetadata(userTimestamp, frameId, userData);
    }

    /** Builds native buffer metadata for a packed frame laid out at {@code baseAddress}. */
    public static VideoBufferInfo buildBufferInfo(VideoFrame frame, long baseAddress) {
        Objects.requireNonNull(frame, "frame");
        VideoBufferInfo.Builder builder = VideoBufferInfo.newBuilder()
                .setType(toProto(frame.type()))
                .setWidth(frame.width())
                .setHeight(frame.height())
                .setDataPtr(baseAddress);
        if (isPlanar(frame.type())) {
            builder.setStride(0);
            Plane[] planes = planarPlanes(frame.type(), frame.width(), frame.height());
            for (int i = 0; i < planes.length; i++) {
                Plane plane = planes[i];
                builder.addComponents(VideoBufferInfo.ComponentInfo.newBuilder()
                        .setDataPtr(baseAddress + plane.offset())
                        .setStride(plane.rowBytes())
                        .setSize(plane.size())
                        .buildPartial());
            }
        } else {
            builder.setStride(packedRowBytes(frame.type(), frame.width()));
        }
        return builder.buildPartial();
    }

    /**
     * Copies an owned native video buffer into an immutable packed frame and
     * always drops its native handle in a {@code finally} block.
     */
    public static VideoFrame fromOwnedBuffer(OwnedVideoBuffer owned, FfiRuntime runtime) {
        Objects.requireNonNull(owned, "owned");
        Objects.requireNonNull(runtime, "runtime");
        long handleId = owned.getHandle().getId();
        try {
            VideoBufferInfo info = owned.getInfo();
            VideoBufferType type = fromProto(info.getType());
            int width = unsignedPositiveInt(info.getWidth(), "width");
            int height = unsignedPositiveInt(info.getHeight(), "height");
            byte[] data = readBuffer(info, type, width, height, runtime);
            return new VideoFrame(width, height, type, data);
        } finally {
            if (handleId != 0L) {
                runtime.dropHandle(handleId);
            }
        }
    }

    private static byte[] readBuffer(
            VideoBufferInfo info,
            VideoBufferType type,
            int width,
            int height,
            FfiRuntime runtime) {
        int expected = expectedSize(width, height, type);
        if (isPlanar(type)) {
            Plane[] planes = planarPlanes(type, width, height);
            int componentCount = info.getComponentsCount();
            if (componentCount == planes.length) {
                byte[] out = new byte[expected];
                long basePtr = info.getDataPtr();
                for (int i = 0; i < planes.length; i++) {
                    readComponentPlane(
                            info.getComponents(i), basePtr, planes[i], out, runtime, i);
                }
                return out;
            }
            if (componentCount == 0) {
                long basePtr = requirePointer(info.getDataPtr(), "data_ptr");
                return runtime.readMemory(basePtr, expected);
            }
            throw new LiveKitException(
                    "VideoBufferInfo components count mismatch for " + type
                            + ": expected " + planes.length + " planes but got "
                            + componentCount);
        }

        int rowBytes = packedRowBytes(type, width);
        long basePtr;
        long stride;
        long componentSize = 0L;
        if (info.getComponentsCount() > 0) {
            VideoBufferInfo.ComponentInfo component = info.getComponents(0);
            basePtr = component.getDataPtr() != 0L
                    ? component.getDataPtr()
                    : requirePointer(info.getDataPtr(), "data_ptr");
            long reportedStride = Integer.toUnsignedLong(component.getStride());
            stride = reportedStride > 0L ? reportedStride : rowBytes;
            componentSize = Integer.toUnsignedLong(component.getSize());
        } else {
            basePtr = requirePointer(info.getDataPtr(), "data_ptr");
            long reportedStride = Integer.toUnsignedLong(info.getStride());
            stride = reportedStride > 0L ? reportedStride : rowBytes;
        }
        if (stride < rowBytes) {
            throw new LiveKitException(
                    "Invalid packed video stride " + stride + " for " + type
                            + " row width " + rowBytes);
        }
        long readLength = (long) (height - 1) * stride + rowBytes;
        validatePlaneLength("packed", componentSize, readLength);
        byte[] raw = runtime.readMemory(basePtr, toIntLength(readLength));
        if (stride == rowBytes) {
            if (raw.length < expected) {
                throw new LiveKitException(
                        "Native video memory shorter than expected frame size: got "
                                + raw.length + ", expected " + expected);
            }
            if (raw.length == expected) {
                return raw;
            }
            byte[] out = new byte[expected];
            System.arraycopy(raw, 0, out, 0, expected);
            return out;
        }
        byte[] out = new byte[expected];
        copyPackedRows(raw, (int) stride, rowBytes, height, out, 0);
        return out;
    }

    private static void readComponentPlane(
            VideoBufferInfo.ComponentInfo component,
            long basePtr,
            Plane plane,
            byte[] out,
            FfiRuntime runtime,
            int index) {
        long pointer = component.getDataPtr() != 0L
                ? component.getDataPtr()
                : (basePtr != 0L ? basePtr + plane.offset() : 0L);
        if (pointer == 0L) {
            throw new LiveKitException("Video plane " + index + " is missing a data pointer");
        }
        long stride = Integer.toUnsignedLong(component.getStride());
        if (stride < plane.rowBytes()) {
            throw new LiveKitException(
                    "Invalid stride " + stride + " for video plane " + index
                            + " (row bytes " + plane.rowBytes() + ")");
        }
        long readLength = (long) (plane.rows() - 1) * stride + plane.rowBytes();
        long size = Integer.toUnsignedLong(component.getSize());
        validatePlaneLength("plane " + index, size, readLength);
        byte[] raw = runtime.readMemory(pointer, toIntLength(readLength));
        if (stride == plane.rowBytes() && raw.length == plane.size()) {
            System.arraycopy(raw, 0, out, plane.offset(), plane.size());
            return;
        }
        copyPackedRows(raw, (int) stride, plane.rowBytes(), plane.rows(), out, plane.offset());
    }

    private static void validatePlaneLength(String label, long reportedSize, long required) {
        if (required <= 0L || required > Integer.MAX_VALUE) {
            throw new LiveKitException(
                    "Video " + label + " read length out of range: " + required);
        }
        if (reportedSize > 0L && reportedSize < required) {
            throw new LiveKitException(
                    "Video " + label + " size " + reportedSize
                            + " is smaller than required " + required + " bytes");
        }
    }

    private static int toIntLength(long length) {
        if (length < 0L || length > Integer.MAX_VALUE) {
            throw new LiveKitException("Native video read length out of range: " + length);
        }
        return (int) length;
    }

    private static long requirePointer(long pointer, String field) {
        if (pointer == 0L) {
            throw new LiveKitException("Video buffer is missing " + field);
        }
        return pointer;
    }

    private static int unsignedPositiveInt(int raw, String field) {
        long value = Integer.toUnsignedLong(raw);
        if (value <= 0L || value > Integer.MAX_VALUE) {
            throw new LiveKitException(
                    "Invalid video " + field + " in native buffer: " + value);
        }
        return (int) value;
    }

    private static void copyPackedRows(
            byte[] source,
            int stride,
            int rowBytes,
            int rows,
            byte[] destination,
            int destinationOffset) {
        for (int row = 0; row < rows; row++) {
            long sourceOffsetLong = (long) row * stride;
            long destinationOffsetLong = (long) destinationOffset + (long) row * rowBytes;
            if (sourceOffsetLong < 0L || sourceOffsetLong + rowBytes > source.length
                    || destinationOffsetLong < 0L
                    || destinationOffsetLong + rowBytes > destination.length) {
                throw new LiveKitException("Native video plane row exceeds buffer bounds");
            }
            System.arraycopy(
                    source, (int) sourceOffsetLong,
                    destination, (int) destinationOffsetLong,
                    rowBytes);
        }
    }

    /** Converts a packed frame via the native {@code VideoConvertRequest}. */
    public static VideoFrame convert(
            VideoFrame frame,
            VideoBufferType dstType,
            boolean flipY,
            FfiRuntime runtime) {
        Objects.requireNonNull(frame, "frame");
        Objects.requireNonNull(dstType, "dstType");
        Objects.requireNonNull(runtime, "runtime");
        NativeBuffer buffer = runtime.allocateBuffer(frame.data());
        try {
            VideoConvertRequest request = VideoConvertRequest.newBuilder()
                    .setFlipY(flipY)
                    .setBuffer(buildBufferInfo(frame, buffer.address()))
                    .setDstType(toProto(dstType))
                    .buildPartial();
            FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                    .setVideoConvert(request)
                    .buildPartial());
            if (response == null
                    || response.getMessageCase() != FfiResponse.MessageCase.VIDEO_CONVERT) {
                throw new LiveKitException(
                        "VideoConvertResponse was missing from FFI response");
            }
            VideoConvertResponse convert = response.getVideoConvert();
            if (convert.getMessageCase() == VideoConvertResponse.MessageCase.ERROR) {
                String error = convert.getError();
                throw new LiveKitException(error == null || error.isEmpty()
                        ? "Video conversion failed"
                        : "Video conversion failed: " + error);
            }
            if (convert.getMessageCase() != VideoConvertResponse.MessageCase.BUFFER) {
                throw new LiveKitException(
                        "VideoConvertResponse did not include an error or buffer");
            }
            return fromOwnedBuffer(convert.getBuffer(), runtime);
        } finally {
            buffer.close();
        }
    }

    /** Sends one synchronous {@code CaptureVideoFrameRequest}. */
    public static void captureFrame(
            FfiRuntime runtime,
            long sourceHandle,
            VideoFrame frame,
            long timestampUs,
            VideoRotation rotation,
            FrameMetadata metadata) {
        Objects.requireNonNull(runtime, "runtime");
        Objects.requireNonNull(frame, "frame");
        Objects.requireNonNull(rotation, "rotation");
        NativeBuffer buffer = runtime.allocateBuffer(frame.data());
        try {
            CaptureVideoFrameRequest.Builder request = CaptureVideoFrameRequest.newBuilder()
                    .setSourceHandle(sourceHandle)
                    .setBuffer(buildBufferInfo(frame, buffer.address()))
                    .setTimestampUs(timestampUs)
                    .setRotation(toProto(rotation));
            if (metadata != null) {
                request.setMetadata(toProto(metadata));
            }
            runtime.sendRequest(FfiRequest.newBuilder()
                    .setCaptureVideoFrame(request.buildPartial())
                    .buildPartial());
        } finally {
            buffer.close();
        }
    }
}
