/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable header metadata of an incoming or sent text stream, matching
 * {@code livekit.proto.TextStreamInfo}.
 *
 * @param streamId unique stream identifier
 * @param mimeType MIME type, normally {@code text/plain}
 * @param topic application topic used for handler routing
 * @param timestamp Unix timestamp in milliseconds
 * @param totalSize total payload size in bytes, or {@code null} for unbounded streams
 * @param attributes user-defined stream attributes
 * @param attachments attached stream ids (for example file attachment streams)
 */
public record TextStreamInfo(
        String streamId,
        String mimeType,
        String topic,
        long timestamp,
        Long totalSize,
        Map<String, String> attributes,
        List<String> attachments) {

    public TextStreamInfo {
        streamId = streamId == null ? "" : streamId;
        mimeType = mimeType == null ? "" : mimeType;
        topic = topic == null ? "" : topic;
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
        attachments = attachments == null ? List.of() : List.copyOf(attachments);
    }

    /** Convenience view matching Python's {@code info.size} (0 when unset). */
    public long size() {
        return totalSize == null ? 0L : totalSize;
    }

    /** Returns a copy with updated final attributes (used on EOS trailer merge). */
    public TextStreamInfo withAttributes(Map<String, String> finalAttributes) {
        if (finalAttributes == null || finalAttributes.isEmpty()) {
            return this;
        }
        Map<String, String> merged = new LinkedHashMap<>(attributes);
        merged.putAll(finalAttributes);
        return new TextStreamInfo(streamId, mimeType, topic, timestamp, totalSize, merged,
                attachments);
    }
}
