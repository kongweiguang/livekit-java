/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

/** Pixel layout of a {@link VideoFrame} buffer. */
public enum VideoBufferType {
    RGBA,
    ABGR,
    ARGB,
    BGRA,
    RGB24,
    I420,
    I420A,
    I422,
    I444,
    I010,
    NV12
}
