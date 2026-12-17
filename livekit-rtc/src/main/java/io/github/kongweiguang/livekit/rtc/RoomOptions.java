/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Immutable options controlling a room connection.
 *
 * <p>Defaults mirror the Python SDK: automatic subscription enabled, dynacast
 * disabled, and every native default (RTC configuration, connect timeout,
 * single peer connection, data stream limits) left unset.
 *
 * <p>This is intentionally a final value class with a fluent builder rather
 * than a record: later phases can add option groups (such as E2EE) through
 * {@link Builder#addExtension(RoomOptionsExtension)} and new builder methods
 * without breaking existing source or binary compatibility.
 */
public final class RoomOptions {

    private static final RoomOptions DEFAULTS = builder().build();

    private final boolean autoSubscribe;
    private final boolean dynacast;
    private final RtcConfiguration rtcConfiguration;
    private final Duration connectTimeout;
    private final Boolean singlePeerConnection;
    private final DataStreamOptions dataStreamOptions;
    private final E2EEOptions encryption;
    private final List<RoomOptionsExtension> extensions;

    private RoomOptions(Builder builder) {
        this.autoSubscribe = builder.autoSubscribe;
        this.dynacast = builder.dynacast;
        this.rtcConfiguration = builder.rtcConfiguration;
        this.connectTimeout = builder.connectTimeout;
        this.singlePeerConnection = builder.singlePeerConnection;
        this.dataStreamOptions = builder.dataStreamOptions;
        this.encryption = builder.encryption;
        this.extensions = List.copyOf(builder.extensions);
    }

    /** Returns the immutable default options instance. */
    public static RoomOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public boolean autoSubscribe() {
        return autoSubscribe;
    }

    public boolean dynacast() {
        return dynacast;
    }

    public RtcConfiguration rtcConfiguration() {
        return rtcConfiguration;
    }

    public Duration connectTimeout() {
        return connectTimeout;
    }

    public Boolean singlePeerConnection() {
        return singlePeerConnection;
    }

    public DataStreamOptions dataStreamOptions() {
        return dataStreamOptions;
    }

    /** End-to-end encryption options, or {@code null} when not configured. */
    public E2EEOptions encryption() {
        return encryption;
    }

    /** Optional opaque option extensions added by later SDK phases. */
    public List<RoomOptionsExtension> extensions() {
        return extensions;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof RoomOptions that)) {
            return false;
        }
        return autoSubscribe == that.autoSubscribe
                && dynacast == that.dynacast
                && Objects.equals(rtcConfiguration, that.rtcConfiguration)
                && Objects.equals(connectTimeout, that.connectTimeout)
                && Objects.equals(singlePeerConnection, that.singlePeerConnection)
                && Objects.equals(dataStreamOptions, that.dataStreamOptions)
                && Objects.equals(encryption, that.encryption)
                && Objects.equals(extensions, that.extensions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                autoSubscribe,
                dynacast,
                rtcConfiguration,
                connectTimeout,
                singlePeerConnection,
                dataStreamOptions,
                encryption,
                extensions);
    }

    @Override
    public String toString() {
        return "RoomOptions{autoSubscribe=" + autoSubscribe
                + ", dynacast=" + dynacast
                + ", rtcConfiguration=" + rtcConfiguration
                + ", connectTimeout=" + connectTimeout
                + ", singlePeerConnection=" + singlePeerConnection
                + ", dataStreamOptions=" + dataStreamOptions
                + ", encryption=" + encryption
                + ", extensions=" + extensions
                + '}';
    }

    /** Fluent builder for {@link RoomOptions}. */
    public static final class Builder {

        private boolean autoSubscribe = true;
        private boolean dynacast = false;
        private RtcConfiguration rtcConfiguration;
        private Duration connectTimeout;
        private Boolean singlePeerConnection;
        private DataStreamOptions dataStreamOptions;
        private E2EEOptions encryption;
        private final List<RoomOptionsExtension> extensions = new ArrayList<>();

        private Builder() {
        }

        public Builder autoSubscribe(boolean autoSubscribe) {
            this.autoSubscribe = autoSubscribe;
            return this;
        }

        public Builder dynacast(boolean dynacast) {
            this.dynacast = dynacast;
            return this;
        }

        public Builder rtcConfiguration(RtcConfiguration rtcConfiguration) {
            this.rtcConfiguration = rtcConfiguration;
            return this;
        }

        /**
         * Sets the per-signal-connection timeout. {@code null} leaves the native
         * FFI default (5 seconds) in place.
         */
        public Builder connectTimeout(Duration connectTimeout) {
            if (connectTimeout != null) {
                if (connectTimeout.isNegative()) {
                    throw new IllegalArgumentException("connectTimeout must be non-negative");
                }
                // Validate range eagerly so serialization cannot fail later with
                // an arithmetic overflow.
                connectTimeout.toMillis();
            }
            this.connectTimeout = connectTimeout;
            return this;
        }

        /**
         * Controls whether a single peer connection is used for publishing and
         * subscribing. {@code null} leaves the native FFI default in place.
         */
        public Builder singlePeerConnection(Boolean singlePeerConnection) {
            this.singlePeerConnection = singlePeerConnection;
            return this;
        }

        public Builder dataStreamOptions(DataStreamOptions dataStreamOptions) {
            this.dataStreamOptions = dataStreamOptions;
            return this;
        }

        /** Configures end-to-end encryption for the room connection. */
        public Builder encryption(E2EEOptions encryption) {
            this.encryption = encryption;
            return this;
        }

        /** Adds an opaque future option extension (E2EE in Phase 5B). */
        public Builder addExtension(RoomOptionsExtension extension) {
            Objects.requireNonNull(extension, "extension");
            this.extensions.add(extension);
            if (extension instanceof E2EEOptions e2ee && this.encryption == null) {
                this.encryption = e2ee;
            }
            return this;
        }

        public RoomOptions build() {
            return new RoomOptions(this);
        }
    }
}
