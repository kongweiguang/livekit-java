/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable options for one-shot {@code LocalParticipant.sendFile}.
 *
 * @param mimeType optional MIME type override (defaults to filename guess or octet-stream)
 * @param name optional transmitted file name override (defaults to filename basename)
 * @param destinationIdentities explicit recipient identities; empty broadcasts
 * @param attributes custom stream attributes
 * @param streamId optional explicit stream id
 * @param compress whether the native layer may compress the stream payload
 * @param senderIdentity optional attributed sender identity (defaults to local)
 */
public record SendFileOptions(
        String mimeType,
        String name,
        List<String> destinationIdentities,
        Map<String, String> attributes,
        String streamId,
        boolean compress,
        String senderIdentity) {

    public SendFileOptions {
        destinationIdentities = destinationIdentities == null
                ? List.of() : List.copyOf(destinationIdentities);
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
    }

    public static SendFileOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private String mimeType;
        private String name;
        private List<String> destinationIdentities = List.of();
        private Map<String, String> attributes = Map.of();
        private String streamId;
        private boolean compress = true;
        private String senderIdentity;

        private Builder() {
        }

        public Builder mimeType(String mimeType) {
            this.mimeType = mimeType;
            return this;
        }

        public Builder name(String name) {
            this.name = name;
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

        public Builder compress(boolean compress) {
            this.compress = compress;
            return this;
        }

        public Builder senderIdentity(String senderIdentity) {
            this.senderIdentity = senderIdentity;
            return this;
        }

        public SendFileOptions build() {
            return new SendFileOptions(mimeType, name, destinationIdentities, attributes,
                    streamId, compress, senderIdentity);
        }
    }
}
