/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/** Preferred video encoder backend. */
public enum VideoEncoderBackend {
    AUTO,
    SOFTWARE,
    HARDWARE,
    NVENC,
    VAAPI,
    VIDEOTOOLBOX,
    PRE_ENCODED
}
