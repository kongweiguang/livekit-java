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
 * rotated by the SDK.
 */
public record VideoFrameEvent(VideoFrame frame, long timestampUs, VideoRotation rotation) {

    public VideoFrameEvent {
        if (frame == null) {
            throw new IllegalArgumentException("frame must not be null");
        }
        if (rotation == null) {
            throw new IllegalArgumentException("rotation must not be null");
        }
    }
}
