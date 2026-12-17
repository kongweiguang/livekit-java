/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.stats;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable, protobuf-free representation of one WebRTC statistic entry.
 *
 * <p>{@code values} is a deeply immutable map populated from every set field
 * of the native {@code RtcStats} variant. Keys use the proto field names
 * (e.g. {@code packets_received}, {@code frame_width}), nested messages become
 * nested maps, repeated fields become lists, enum values become their proto
 * names, and bytes become copied byte arrays.
 *
 * @param id native statistics id
 * @param timestampUs native timestamp in microseconds
 * @param type statistic category
 * @param values unmodifiable nested value map
 */
public record RtcStats(
        String id,
        long timestampUs,
        RtcStatsType type,
        Map<String, Object> values) {

    public RtcStats {
        id = id == null ? "" : id;
        type = type == null ? RtcStatsType.UNKNOWN : type;
        values = values == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    /** Looks up a top-level statistic value by proto field name. */
    public Object value(String key) {
        Objects.requireNonNull(key, "key");
        return values.get(key);
    }
}
