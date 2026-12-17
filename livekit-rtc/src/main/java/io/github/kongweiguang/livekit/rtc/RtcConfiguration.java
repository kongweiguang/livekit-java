/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import java.util.List;
import java.util.Objects;

/**
 * Immutable WebRTC configuration for a room connection.
 *
 * <p>Null components are normalized to the SDK defaults
 * ({@link IceTransportType#ALL}, {@link ContinualGatheringPolicy#GATHER_CONTINUALLY},
 * and an empty ICE server list meaning "use the SFU defaults").
 *
 * @param iceTransportType ICE transport policy
 * @param continualGatheringPolicy continual gathering policy
 * @param iceServers custom ICE servers; empty uses the server-provided defaults
 */
public record RtcConfiguration(
        IceTransportType iceTransportType,
        ContinualGatheringPolicy continualGatheringPolicy,
        List<IceServer> iceServers) {

    public RtcConfiguration {
        iceTransportType = iceTransportType != null ? iceTransportType : IceTransportType.ALL;
        continualGatheringPolicy = continualGatheringPolicy != null
                ? continualGatheringPolicy
                : ContinualGatheringPolicy.GATHER_CONTINUALLY;
        iceServers = iceServers == null ? List.of() : List.copyOf(iceServers);
    }

    /** Returns the default configuration produced by the SDK. */
    public static RtcConfiguration defaults() {
        return new RtcConfiguration(
                IceTransportType.ALL,
                ContinualGatheringPolicy.GATHER_CONTINUALLY,
                List.of());
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Fluent builder for {@link RtcConfiguration}. */
    public static final class Builder {

        private IceTransportType iceTransportType = IceTransportType.ALL;
        private ContinualGatheringPolicy continualGatheringPolicy =
                ContinualGatheringPolicy.GATHER_CONTINUALLY;
        private List<IceServer> iceServers = List.of();

        private Builder() {
        }

        public Builder iceTransportType(IceTransportType iceTransportType) {
            this.iceTransportType = Objects.requireNonNull(iceTransportType, "iceTransportType");
            return this;
        }

        public Builder continualGatheringPolicy(ContinualGatheringPolicy continualGatheringPolicy) {
            this.continualGatheringPolicy =
                    Objects.requireNonNull(continualGatheringPolicy, "continualGatheringPolicy");
            return this;
        }

        public Builder iceServers(List<IceServer> iceServers) {
            this.iceServers = iceServers == null ? List.of() : List.copyOf(iceServers);
            return this;
        }

        public Builder addIceServer(IceServer iceServer) {
            Objects.requireNonNull(iceServer, "iceServer");
            java.util.ArrayList<IceServer> copy = new java.util.ArrayList<>(iceServers);
            copy.add(iceServer);
            this.iceServers = List.copyOf(copy);
            return this;
        }

        public RtcConfiguration build() {
            return new RtcConfiguration(iceTransportType, continualGatheringPolicy, iceServers);
        }
    }
}
