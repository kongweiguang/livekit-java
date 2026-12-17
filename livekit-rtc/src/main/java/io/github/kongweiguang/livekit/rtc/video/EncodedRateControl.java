/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

/** Latest bitrate and frame-rate targets requested by WebRTC for a pre-encoded source. */
public record EncodedRateControl(long targetBitrateBps, double framerateFps) {
}
