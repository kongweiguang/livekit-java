/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Immutable options mirroring {@code livekit.proto.TrackPublishOptions}.
 *
 * <p>Defaults correspond to an unset protobuf options message: codecs and
 * backends use their proto default enum values, boolean switches default to
 * {@code false}, and optional encoding blocks are {@code null}. Use
 * {@link #defaults()} for the shared default instance or {@link #builder()} for
 * fluent customization.
 */
public final class TrackPublishOptions {

    private static final TrackPublishOptions DEFAULTS = builder().build();

    private final VideoEncoding videoEncoding;
    private final AudioEncoding audioEncoding;
    private final VideoCodec videoCodec;
    private final boolean dtx;
    private final boolean red;
    private final boolean simulcast;
    private final TrackSource source;
    private final String stream;
    private final boolean preconnectBuffer;
    private final List<FrameMetadataFeature> frameMetadataFeatures;
    private final String scalabilityMode;
    private final VideoEncoderBackend videoEncoder;
    private final DegradationPreference degradationPreference;

    private TrackPublishOptions(Builder builder) {
        this.videoEncoding = builder.videoEncoding;
        this.audioEncoding = builder.audioEncoding;
        this.videoCodec = builder.videoCodec;
        this.dtx = builder.dtx;
        this.red = builder.red;
        this.simulcast = builder.simulcast;
        this.source = builder.source;
        this.stream = builder.stream;
        this.preconnectBuffer = builder.preconnectBuffer;
        this.frameMetadataFeatures = List.copyOf(builder.frameMetadataFeatures);
        this.scalabilityMode = builder.scalabilityMode;
        this.videoEncoder = builder.videoEncoder;
        this.degradationPreference = builder.degradationPreference;
    }

    /** Shared immutable default publish options. */
    public static TrackPublishOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public VideoEncoding videoEncoding() {
        return videoEncoding;
    }

    public AudioEncoding audioEncoding() {
        return audioEncoding;
    }

    public VideoCodec videoCodec() {
        return videoCodec;
    }

    public boolean dtx() {
        return dtx;
    }

    public boolean red() {
        return red;
    }

    public boolean simulcast() {
        return simulcast;
    }

    public TrackSource source() {
        return source;
    }

    public String stream() {
        return stream;
    }

    public boolean preconnectBuffer() {
        return preconnectBuffer;
    }

    public List<FrameMetadataFeature> frameMetadataFeatures() {
        return frameMetadataFeatures;
    }

    public String scalabilityMode() {
        return scalabilityMode;
    }

    public VideoEncoderBackend videoEncoder() {
        return videoEncoder;
    }

    public DegradationPreference degradationPreference() {
        return degradationPreference;
    }

    /** Fluent builder for {@link TrackPublishOptions}. */
    public static final class Builder {

        private VideoEncoding videoEncoding;
        private AudioEncoding audioEncoding;
        private VideoCodec videoCodec = VideoCodec.VP8;
        private boolean dtx;
        private boolean red;
        private boolean simulcast;
        private TrackSource source = TrackSource.UNKNOWN;
        private String stream = "";
        private boolean preconnectBuffer;
        private final List<FrameMetadataFeature> frameMetadataFeatures = new ArrayList<>();
        private String scalabilityMode = "";
        private VideoEncoderBackend videoEncoder = VideoEncoderBackend.AUTO;
        private DegradationPreference degradationPreference = DegradationPreference.BALANCED;

        private Builder() {
        }

        public Builder videoEncoding(VideoEncoding videoEncoding) {
            this.videoEncoding = videoEncoding;
            return this;
        }

        public Builder audioEncoding(AudioEncoding audioEncoding) {
            this.audioEncoding = audioEncoding;
            return this;
        }

        public Builder videoCodec(VideoCodec videoCodec) {
            this.videoCodec = Objects.requireNonNull(videoCodec, "videoCodec");
            return this;
        }

        public Builder dtx(boolean dtx) {
            this.dtx = dtx;
            return this;
        }

        public Builder red(boolean red) {
            this.red = red;
            return this;
        }

        public Builder simulcast(boolean simulcast) {
            this.simulcast = simulcast;
            return this;
        }

        public Builder source(TrackSource source) {
            this.source = Objects.requireNonNull(source, "source");
            return this;
        }

        public Builder stream(String stream) {
            this.stream = stream == null ? "" : stream;
            return this;
        }

        public Builder preconnectBuffer(boolean preconnectBuffer) {
            this.preconnectBuffer = preconnectBuffer;
            return this;
        }

        public Builder frameMetadataFeatures(List<FrameMetadataFeature> features) {
            Objects.requireNonNull(features, "features");
            this.frameMetadataFeatures.clear();
            this.frameMetadataFeatures.addAll(features);
            return this;
        }

        public Builder addFrameMetadataFeature(FrameMetadataFeature feature) {
            this.frameMetadataFeatures.add(Objects.requireNonNull(feature, "feature"));
            return this;
        }

        public Builder scalabilityMode(String scalabilityMode) {
            this.scalabilityMode = scalabilityMode == null ? "" : scalabilityMode;
            return this;
        }

        public Builder videoEncoder(VideoEncoderBackend videoEncoder) {
            this.videoEncoder = Objects.requireNonNull(videoEncoder, "videoEncoder");
            return this;
        }

        public Builder degradationPreference(DegradationPreference degradationPreference) {
            this.degradationPreference =
                    Objects.requireNonNull(degradationPreference, "degradationPreference");
            return this;
        }

        public TrackPublishOptions build() {
            return new TrackPublishOptions(this);
        }
    }
}
