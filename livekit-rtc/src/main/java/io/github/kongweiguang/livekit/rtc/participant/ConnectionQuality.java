/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

/** Most recently reported network quality for a participant. */
public enum ConnectionQuality {
    /** No quality update has been reported yet. */
    UNKNOWN,
    POOR,
    GOOD,
    EXCELLENT,
    LOST
}
