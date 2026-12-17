/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.stats;

import java.util.List;

/**
 * Immutable snapshot of session-wide publisher and subscriber RTC statistics.
 *
 * @param publisherStats statistics collected for published media
 * @param subscriberStats statistics collected for subscribed media
 */
public record RtcStatsReport(
        List<RtcStats> publisherStats,
        List<RtcStats> subscriberStats) {

    public RtcStatsReport {
        publisherStats = publisherStats == null ? List.of() : List.copyOf(publisherStats);
        subscriberStats = subscriberStats == null ? List.of() : List.copyOf(subscriberStats);
    }
}
