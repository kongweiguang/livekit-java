/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/** Encoder adaptation strategy under constrained bandwidth. */
public enum DegradationPreference {
    BALANCED,
    MAINTAIN_FRAMERATE,
    MAINTAIN_RESOLUTION,
    MAINTAIN_FRAMERATE_AND_RESOLUTION
}
