/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import org.junit.jupiter.api.Test;

/** Regression guard for optional-field presence in publish option serialization. */
class DomainProtoMappingTest {

    @Test
    void defaultPublishOptionsKeepUnspecifiedOptionalStringsAbsent() {
        io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions proto =
                DomainProtoMapping.toProto(TrackPublishOptions.defaults());
        assertThat(proto.hasStream()).isFalse();
        assertThat(proto.hasScalabilityMode()).isFalse();
        assertThat(proto.getScalabilityMode()).isEmpty();
        assertThat(proto.getVideoCodec())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP8);
    }

    @Test
    void explicitStreamAndScalabilityModeAreSerialized() {
        io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions proto =
                DomainProtoMapping.toProto(TrackPublishOptions.builder()
                        .videoCodec(VideoCodec.VP9)
                        .stream("stream-1")
                        .scalabilityMode("L3T3_KEY")
                        .build());
        assertThat(proto.hasStream()).isTrue();
        assertThat(proto.getStream()).isEqualTo("stream-1");
        assertThat(proto.hasScalabilityMode()).isTrue();
        assertThat(proto.getScalabilityMode()).isEqualTo("L3T3_KEY");
        assertThat(proto.getVideoCodec())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP9);
    }
}
