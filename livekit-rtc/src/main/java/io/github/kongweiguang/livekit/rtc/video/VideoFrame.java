/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

/**
 * Immutable packed video frame.
 *
 * <p>{@code data} always uses the tightly packed layout described by
 * {@link VideoBufferType}: packed formats are row-major with no padding and
 * planar formats store Y, U/V (and alpha for I420A) consecutively using
 * {@code ceil(width / 2)} / {@code ceil(height / 2)} chroma dimensions. A
 * padded native stride is normalized while copying from the FFI buffer and
 * never leaks into this type.
 */
public final class VideoFrame {

    private final int width;
    private final int height;
    private final VideoBufferType type;
    private final byte[] data;

    /**
     * Creates a frame from packed pixel bytes.
     *
     * @param width  frame width in pixels, must be positive
     * @param height frame height in pixels, must be positive
     * @param type   pixel layout, must not be {@code null}
     * @param data   packed pixel data, copied defensively
     * @throws IllegalArgumentException if the geometry is invalid or
     *                                  {@code data} is shorter than the
     *                                  required packed frame size
     */
    public VideoFrame(int width, int height, VideoBufferType type, byte[] data) {
        if (width <= 0) {
            throw new IllegalArgumentException("width must be positive: " + width);
        }
        if (height <= 0) {
            throw new IllegalArgumentException("height must be positive: " + height);
        }
        if (type == null) {
            throw new IllegalArgumentException("type must not be null");
        }
        if (data == null) {
            throw new IllegalArgumentException("data must not be null");
        }
        int required = expectedSize(width, height, type);
        if (data.length < required) {
            throw new IllegalArgumentException(
                    "data length " + data.length + " is smaller than required " + required
                            + " bytes for a " + width + "x" + height + " " + type + " frame");
        }
        this.width = width;
        this.height = height;
        this.type = type;
        this.data = data.clone();
    }

    /**
     * Returns the tightly packed byte size required for the given geometry.
     *
     * @throws IllegalArgumentException if the geometry is invalid or the
     *                                  resulting buffer exceeds Java array
     *                                  limits
     */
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
        return io.github.kongweiguang.livekit.rtc.internal.video.VideoFrameCodec
                .expectedSize(width, height, type);
    }

    public int width() {
        return width;
    }

    public int height() {
        return height;
    }

    public VideoBufferType type() {
        return type;
    }

    /** Defensive copy of the packed pixel payload. */
    public byte[] data() {
        return data.clone();
    }

    /** Converts this frame to {@code dstType} without vertical flipping. */
    public VideoFrame convert(VideoBufferType dstType) {
        return convert(dstType, false);
    }

    /** Converts this frame to {@code dstType}, optionally flipping vertically. */
    public VideoFrame convert(VideoBufferType dstType, boolean flipY) {
        if (dstType == null) {
            throw new IllegalArgumentException("dstType must not be null");
        }
        return io.github.kongweiguang.livekit.rtc.internal.video.VideoFrameCodec
                .convert(this, dstType, flipY,
                        io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime
                                .getInstance());
    }

    /**
     * Deterministic test seam allowing conversion against an isolated runtime.
     * Kept package-private so the public API never exposes runtime internals.
     */
    VideoFrame convert(
            VideoBufferType dstType,
            boolean flipY,
            io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime runtime) {
        if (dstType == null) {
            throw new IllegalArgumentException("dstType must not be null");
        }
        if (runtime == null) {
            throw new IllegalArgumentException("runtime must not be null");
        }
        return io.github.kongweiguang.livekit.rtc.internal.video.VideoFrameCodec
                .convert(this, dstType, flipY, runtime);
    }

    @Override
    public String toString() {
        return "VideoFrame{width=" + width + ", height=" + height
                + ", type=" + type + ", bytes=" + data.length + '}';
    }
}
