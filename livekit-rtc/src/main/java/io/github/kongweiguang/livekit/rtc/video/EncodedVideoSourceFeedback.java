/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

/**
 * Encoder feedback consumed since the previous call to
 * {@link EncodedVideoSource#takeFeedback()}.
 */
public record EncodedVideoSourceFeedback(boolean keyframeRequested, EncodedRateControl rateControl) {
}
