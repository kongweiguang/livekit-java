/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.List;
import java.util.Objects;

/**
 * Immutable options controlling how user data is published to the room.
 *
 * @param kind delivery guarantee; defaults to {@link DataPacketKind#RELIABLE}
 * @param destinationIdentities explicit recipient identities, empty for everyone
 * @param topic optional application topic; {@code null} leaves it unset
 */
public record DataPublishOptions(
        DataPacketKind kind,
        List<String> destinationIdentities,
        String topic) {

    public DataPublishOptions {
        kind = kind == null ? DataPacketKind.RELIABLE : kind;
        destinationIdentities = destinationIdentities == null
                ? List.of()
                : List.copyOf(destinationIdentities);
    }

    /** Options equivalent to publishing reliably to everyone without a topic. */
    public DataPublishOptions() {
        this(DataPacketKind.RELIABLE, List.of(), null);
    }

    public static DataPublishOptions defaults() {
        return new DataPublishOptions();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Fluent builder for {@link DataPublishOptions}. */
    public static final class Builder {

        private DataPacketKind kind = DataPacketKind.RELIABLE;
        private List<String> destinationIdentities = List.of();
        private String topic;

        private Builder() {
        }

        public Builder kind(DataPacketKind kind) {
            this.kind = Objects.requireNonNull(kind, "kind");
            return this;
        }

        public Builder destinationIdentities(List<String> destinationIdentities) {
            this.destinationIdentities = destinationIdentities == null
                    ? List.of()
                    : List.copyOf(destinationIdentities);
            return this;
        }

        public Builder destinationIdentities(String... destinationIdentities) {
            return destinationIdentities(destinationIdentities == null
                    ? List.of()
                    : List.of(destinationIdentities));
        }

        public Builder topic(String topic) {
            this.topic = topic;
            return this;
        }

        public DataPublishOptions build() {
            return new DataPublishOptions(kind, destinationIdentities, topic);
        }
    }
}
