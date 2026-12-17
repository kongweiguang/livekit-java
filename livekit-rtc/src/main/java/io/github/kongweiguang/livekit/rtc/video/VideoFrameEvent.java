/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

/**
 * Immutable video frame event received from a {@link VideoStream}.
 *
 * <p>{@code timestampUs} is the capture timestamp reported by WebRTC in
 * microseconds. {@code rotation} is the display rotation metadata that should
 * be applied by consumers; the pixel buffer itself is never destructively
 * rotated by the SDK. {@code metadata} carries the optional native
 * {@code FrameMetadata} (user timestamp, frame id, user data) when provided.
 */
public record VideoFrameEvent(
        VideoFrame frame,
        long timestampUs,
        VideoRotation rotation,
        FrameMetadata metadata) {

    public VideoFrameEvent {
        if (frame == null) {
            throw new IllegalArgumentException("frame must not be null");
        }
        if (rotation == null) {
            throw new IllegalArgumentException("rotation must not be null");
        }
    }

    /** Backward-compatible constructor without frame metadata. */
    public VideoFrameEvent(VideoFrame frame, long timestampUs, VideoRotation rotation) {
        this(frame, timestampUs, rotation, null);
    }
}
