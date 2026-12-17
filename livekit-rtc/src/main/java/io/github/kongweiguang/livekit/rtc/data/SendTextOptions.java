/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable options for one-shot {@code LocalParticipant.sendText}.
 *
 * @param destinationIdentities explicit recipient identities; empty broadcasts
 * @param attributes custom stream attributes
 * @param attachments attached stream ids carried in the stream header
 * @param replyToStreamId optional stream id this text replies to
 * @param streamId optional explicit stream id
 * @param compress whether the native layer may compress the stream payload
 * @param senderIdentity optional attributed sender identity (defaults to local)
 */
public record SendTextOptions(
        List<String> destinationIdentities,
        Map<String, String> attributes,
        List<String> attachments,
        String replyToStreamId,
        String streamId,
        boolean compress,
        String senderIdentity) {

    public SendTextOptions {
        destinationIdentities = destinationIdentities == null
                ? List.of() : List.copyOf(destinationIdentities);
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
        attachments = attachments == null ? List.of() : List.copyOf(attachments);
    }

    public static SendTextOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private List<String> destinationIdentities = List.of();
        private Map<String, String> attributes = Map.of();
        private List<String> attachments = List.of();
        private String replyToStreamId;
        private String streamId;
        private boolean compress = true;
        private String senderIdentity;

        private Builder() {
        }

        public Builder destinationIdentities(List<String> destinationIdentities) {
            this.destinationIdentities = destinationIdentities == null
                    ? List.of() : List.copyOf(destinationIdentities);
            return this;
        }

        public Builder destinationIdentities(String... destinationIdentities) {
            return destinationIdentities(destinationIdentities == null
                    ? List.of() : List.of(destinationIdentities));
        }

        public Builder attributes(Map<String, String> attributes) {
            this.attributes = attributes == null
                    ? Map.of()
                    : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
            return this;
        }

        public Builder attachments(List<String> attachments) {
            this.attachments = attachments == null ? List.of() : List.copyOf(attachments);
            return this;
        }

        public Builder attachedStreamIds(List<String> attachments) {
            return attachments(attachments);
        }

        public Builder replyToStreamId(String replyToStreamId) {
            this.replyToStreamId = replyToStreamId;
            return this;
        }

        public Builder replyToId(String replyToStreamId) {
            return replyToStreamId(replyToStreamId);
        }

        public Builder streamId(String streamId) {
            this.streamId = streamId;
            return this;
        }

        public Builder id(String streamId) {
            return streamId(streamId);
        }

        public Builder compress(boolean compress) {
            this.compress = compress;
            return this;
        }

        public Builder senderIdentity(String senderIdentity) {
            this.senderIdentity = senderIdentity;
            return this;
        }

        public SendTextOptions build() {
            return new SendTextOptions(destinationIdentities, attributes, attachments,
                    replyToStreamId, streamId, compress, senderIdentity);
        }
    }
}
