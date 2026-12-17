/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable header metadata of an incoming or sent byte stream, matching
 * {@code livekit.proto.ByteStreamInfo}.
 *
 * @param streamId unique stream identifier
 * @param mimeType MIME type
 * @param topic application topic used for handler routing
 * @param timestamp Unix timestamp in milliseconds
 * @param totalSize total payload size in bytes, or {@code null} for unbounded streams
 * @param attributes user-defined stream attributes
 * @param name original file or stream name
 */
public record ByteStreamInfo(
        String streamId,
        String mimeType,
        String topic,
        long timestamp,
        Long totalSize,
        Map<String, String> attributes,
        String name) {

    public ByteStreamInfo {
        streamId = streamId == null ? "" : streamId;
        mimeType = mimeType == null ? "" : mimeType;
        topic = topic == null ? "" : topic;
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
        name = name == null ? "" : name;
    }

    /** Convenience view matching Python's {@code info.size} (0 when unset). */
    public long size() {
        return totalSize == null ? 0L : totalSize;
    }

    /** Returns a copy with updated final attributes (used on EOS trailer merge). */
    public ByteStreamInfo withAttributes(Map<String, String> finalAttributes) {
        if (finalAttributes == null || finalAttributes.isEmpty()) {
            return this;
        }
        Map<String, String> merged = new LinkedHashMap<>(attributes);
        merged.putAll(finalAttributes);
        return new ByteStreamInfo(streamId, mimeType, topic, timestamp, totalSize, merged, name);
    }
}
