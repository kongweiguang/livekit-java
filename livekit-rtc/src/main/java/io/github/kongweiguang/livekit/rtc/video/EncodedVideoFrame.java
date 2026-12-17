/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import java.util.Arrays;
import java.util.Objects;

/**
 * One complete pre-encoded video access unit without a container or RTP
 * headers.
 *
 * <p>{@code data} must contain a single frame in {@code codec} (Annex B for
 * H.264/H.265). {@code timestampUs} is the capture time in microseconds and
 * should increase along the stream. The codec must match the publication and
 * stay fixed for the lifetime of the source.
 */
public record EncodedVideoFrame(
        byte[] data,
        int width,
        int height,
        VideoCodec codec,
        EncodedFrameType frameType,
        long timestampUs,
        FrameMetadata metadata) {

    public EncodedVideoFrame {
        if (data == null) {
            throw new IllegalArgumentException("encoded frame data must not be null");
        }
        if (data.length == 0) {
            throw new IllegalArgumentException("encoded frame data must not be empty");
        }
        if (width <= 0 || height <= 0) {
            throw new IllegalArgumentException(
                    "encoded frame dimensions must be positive: " + width + "x" + height);
        }
        if (codec == null) {
            throw new IllegalArgumentException("codec must not be null");
        }
        if (frameType == null) {
            throw new IllegalArgumentException("frameType must not be null");
        }
        data = data.clone();
    }

    public EncodedVideoFrame(
            byte[] data,
            int width,
            int height,
            VideoCodec codec,
            EncodedFrameType frameType,
            long timestampUs) {
        this(data, width, height, codec, frameType, timestampUs, null);
    }

    @Override
    public byte[] data() {
        return data.clone();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof EncodedVideoFrame that)) {
            return false;
        }
        return width == that.width
                && height == that.height
                && timestampUs == that.timestampUs
                && Arrays.equals(data, that.data)
                && codec == that.codec
                && frameType == that.frameType
                && Objects.equals(metadata, that.metadata);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(width, height, codec, frameType, timestampUs, metadata);
        return 31 * result + Arrays.hashCode(data);
    }

    @Override
    public String toString() {
        return "EncodedVideoFrame{width=" + width + ", height=" + height
                + ", codec=" + codec + ", frameType=" + frameType
                + ", timestampUs=" + timestampUs + ", bytes=" + data.length + '}';
    }
}
