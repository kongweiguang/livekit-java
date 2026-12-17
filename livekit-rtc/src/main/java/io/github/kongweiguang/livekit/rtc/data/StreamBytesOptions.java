/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable options for opening an incremental byte stream writer with
 * {@code LocalParticipant.streamBytes}.
 *
 * @param mimeType MIME type advertised in the stream header
 * @param totalSize optional expected total byte length
 * @param destinationIdentities explicit recipient identities; empty broadcasts
 * @param attributes custom stream attributes
 * @param streamId optional explicit stream id
 * @param compress optional native compression toggle; {@code null} keeps the FFI default
 * @param senderIdentity optional attributed sender identity (defaults to local)
 */
public record StreamBytesOptions(
        String mimeType,
        Long totalSize,
        List<String> destinationIdentities,
        Map<String, String> attributes,
        String streamId,
        Boolean compress,
        String senderIdentity) {

    public StreamBytesOptions {
        mimeType = mimeType == null || mimeType.isEmpty()
                ? "application/octet-stream" : mimeType;
        destinationIdentities = destinationIdentities == null
                ? List.of() : List.copyOf(destinationIdentities);
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
    }

    public static StreamBytesOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private String mimeType = "application/octet-stream";
        private Long totalSize;
        private List<String> destinationIdentities = List.of();
        private Map<String, String> attributes = Map.of();
        private String streamId;
        private Boolean compress;
        private String senderIdentity;

        private Builder() {
        }

        public Builder mimeType(String mimeType) {
            this.mimeType = mimeType;
            return this;
        }

        public Builder totalSize(Long totalSize) {
            this.totalSize = totalSize;
            return this;
        }

        public Builder destinationIdentities(List<String> destinationIdentities) {
            this.destinationIdentities = destinationIdentities == null
                    ? List.of() : List.copyOf(destinationIdentities);
            return this;
        }

        public Builder attributes(Map<String, String> attributes) {
            this.attributes = attributes == null
                    ? Map.of()
                    : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
            return this;
        }

        public Builder streamId(String streamId) {
            this.streamId = streamId;
            return this;
        }

        public Builder id(String streamId) {
            return streamId(streamId);
        }

        public Builder compress(Boolean compress) {
            this.compress = compress;
            return this;
        }

        public Builder senderIdentity(String senderIdentity) {
            this.senderIdentity = senderIdentity;
            return this;
        }

        public StreamBytesOptions build() {
            return new StreamBytesOptions(mimeType, totalSize, destinationIdentities, attributes,
                    streamId, compress, senderIdentity);
        }
    }
}
