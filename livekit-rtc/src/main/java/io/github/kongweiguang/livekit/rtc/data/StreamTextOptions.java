/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable options for opening an incremental text stream writer with
 * {@code LocalParticipant.streamText}.
 *
 * @param destinationIdentities explicit recipient identities; empty broadcasts
 * @param attributes custom stream attributes
 * @param streamId optional explicit stream id
 * @param replyToStreamId optional stream id this text replies to
 * @param attachments attached stream ids carried in the stream header
 * @param totalSize optional local total text size (text streams do not carry total_size on the wire)
 * @param compress optional native compression toggle; {@code null} keeps the FFI default
 * @param senderIdentity optional attributed sender identity (defaults to local)
 */
public record StreamTextOptions(
        List<String> destinationIdentities,
        Map<String, String> attributes,
        String streamId,
        String replyToStreamId,
        List<String> attachments,
        Long totalSize,
        Boolean compress,
        String senderIdentity) {

    public StreamTextOptions {
        destinationIdentities = destinationIdentities == null
                ? List.of() : List.copyOf(destinationIdentities);
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
        attachments = attachments == null ? List.of() : List.copyOf(attachments);
    }

    public static StreamTextOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private List<String> destinationIdentities = List.of();
        private Map<String, String> attributes = Map.of();
        private String streamId;
        private String replyToStreamId;
        private List<String> attachments = List.of();
        private Long totalSize;
        private Boolean compress;
        private String senderIdentity;

        private Builder() {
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

        public Builder replyToStreamId(String replyToStreamId) {
            this.replyToStreamId = replyToStreamId;
            return this;
        }

        public Builder attachments(List<String> attachments) {
            this.attachments = attachments == null ? List.of() : List.copyOf(attachments);
            return this;
        }

        public Builder attachedStreamIds(List<String> attachments) {
            return attachments(attachments);
        }

        public Builder totalSize(Long totalSize) {
            this.totalSize = totalSize;
            return this;
        }

        public Builder compress(Boolean compress) {
            this.compress = compress;
            return this;
        }

        public Builder senderIdentity(String senderIdentity) {
            this.senderIdentity = senderIdentity;
            return this;
        }

        public StreamTextOptions build() {
            return new StreamTextOptions(destinationIdentities, attributes, streamId,
                    replyToStreamId, attachments, totalSize, compress, senderIdentity);
        }
    }
}
