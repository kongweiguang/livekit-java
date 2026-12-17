/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/** Optional audio processing features advertised by an audio publication. */
public enum AudioTrackFeature {
    STEREO,
    NO_DTX,
    AUTO_GAIN_CONTROL,
    ECHO_CANCELLATION,
    NOISE_SUPPRESSION,
    ENHANCED_NOISE_CANCELLATION,
    PRECONNECT_BUFFER
}
