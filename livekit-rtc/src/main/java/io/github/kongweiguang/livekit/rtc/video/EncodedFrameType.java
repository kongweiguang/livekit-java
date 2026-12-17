/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

/**
 * Kind of a pre-encoded video access unit.
 *
 * <p>livekit-ffi 0.18.0 only transports {@link #KEY} and {@link #DELTA};
 * {@link #EMPTY} and {@link #UNKNOWN} are reserved for forward-compatible
 * callers and are rejected by {@code EncodedVideoSource.captureFrame}.
 */
public enum EncodedFrameType {
    KEY,
    DELTA,
    EMPTY,
    UNKNOWN
}
