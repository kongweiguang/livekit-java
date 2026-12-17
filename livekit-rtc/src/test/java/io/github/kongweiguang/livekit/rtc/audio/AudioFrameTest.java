/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AudioFrameTest {

    @Test
    void createProducesZeroedFrameWithExpectedGeometry() {
        AudioFrame frame = AudioFrame.create(48_000, 2, 480);
        assertThat(frame.sampleRate()).isEqualTo(48_000);
        assertThat(frame.numChannels()).isEqualTo(2);
        assertThat(frame.samplesPerChannel()).isEqualTo(480);
        assertThat(frame.pcm16()).hasSize(960).containsOnly((short) 0);
        assertThat(frame.durationSeconds()).isEqualTo(0.01, org.assertj.core.data.Offset.offset(1e-9));
        assertThat(frame.duration()).isEqualTo(Duration.ofMillis(10));
        assertThat(frame.userData()).isEmpty();
    }

    @Test
    void pcm16ShortAndByteRoundTripLittleEndian() {
        short[] original = {-32768, -1, 0, 1, 32767, -1234};
        AudioFrame frame = AudioFrame.fromPcm16(original, 48_000, 2);
        assertThat(frame.samplesPerChannel()).isEqualTo(3);

        short[] copy = frame.pcm16();
        assertThat(copy).containsExactly(original);
        copy[0] = 123;
        assertThat(frame.pcm16()[0]).isEqualTo((short) -32768);

        byte[] bytes = frame.pcmBytes();
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        assertThat(buffer.getShort(0)).isEqualTo((short) -32768);
        assertThat(buffer.getShort(2)).isEqualTo((short) -1);
        assertThat(buffer.getShort(4)).isEqualTo((short) 0);
        assertThat(buffer.getShort(6)).isEqualTo((short) 1);
        assertThat(buffer.getShort(8)).isEqualTo((short) 32767);
        assertThat(buffer.getShort(10)).isEqualTo((short) -1234);

        AudioFrame decoded = AudioFrame.fromPcm16(bytes, 48_000, 2, 3);
        assertThat(decoded.pcm16()).containsExactly(original);
        AudioFrame derived = AudioFrame.fromPcm16(bytes, 48_000, 2);
        assertThat(derived.pcm16()).containsExactly(original);
    }

    @Test
    void fromPcm16IgnoresTrailingBytesAndRejectsTooShortInput() {
        byte[] bytes = {1, 0, 2, 0, 99, 99};
        AudioFrame frame = AudioFrame.fromPcm16(bytes, 48_000, 1, 2);
        assertThat(frame.pcm16()).containsExactly((short) 1, (short) 2);

        assertThatThrownBy(() -> AudioFrame.fromPcm16(new byte[] {1, 0}, 48_000, 2, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("smaller than required");
    }

    @Test
    void invalidGeometryAndSampleLengthsAreRejected() {
        assertThatThrownBy(() -> AudioFrame.create(0, 1, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AudioFrame.create(48_000, 0, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AudioFrame.create(48_000, 1, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AudioFrame.fromPcm16(new short[] {1, 2, 3}, 48_000, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not divisible");
        assertThatThrownBy(() -> AudioFrame.fromPcm16(new byte[] {1, 0, 2}, 48_000, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not divisible by 2");
        assertThatThrownBy(() -> AudioFrame.fromPcm16(new short[0], 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void combineConcatenatesMatchingMonoAndStereoFramesAndValidatesMetadata() {
        AudioFrame mono1 = AudioFrame.fromPcm16(new short[] {1, 2}, 48_000, 1);
        AudioFrame mono2 = AudioFrame.fromPcm16(new short[] {3}, 48_000, 1);
        AudioFrame monoCombined = AudioFrame.combine(List.of(mono1, mono2));
        assertThat(monoCombined.sampleRate()).isEqualTo(48_000);
        assertThat(monoCombined.numChannels()).isEqualTo(1);
        assertThat(monoCombined.samplesPerChannel()).isEqualTo(3);
        assertThat(monoCombined.pcm16()).containsExactly((short) 1, (short) 2, (short) 3);

        AudioFrame stereo1 = AudioFrame.fromPcm16(new short[] {1, 2, 3, 4}, 48_000, 2);
        AudioFrame stereo2 = AudioFrame.fromPcm16(new short[] {5, 6}, 48_000, 2);
        AudioFrame stereoCombined = AudioFrame.combine(List.of(stereo1, stereo2));
        assertThat(stereoCombined.samplesPerChannel()).isEqualTo(3);
        assertThat(stereoCombined.pcm16())
                .containsExactly((short) 1, (short) 2, (short) 3, (short) 4, (short) 5, (short) 6);

        assertThatThrownBy(() -> AudioFrame.combine(List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");
        AudioFrame otherRate = AudioFrame.fromPcm16(new short[] {1}, 44_100, 1);
        AudioFrame otherChannels = AudioFrame.fromPcm16(new short[] {1, 2}, 48_000, 2);
        assertThatThrownBy(() -> AudioFrame.combine(List.of(mono1, otherRate)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Sample rate mismatch");
        assertThatThrownBy(() -> AudioFrame.combine(List.of(mono1, otherChannels)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Channel count mismatch");
    }

    @Test
    void toWavBytesProducesValidRiffHeaderAndPayload(@TempDir Path tempDir) throws Exception {
        short[] samples = {100, -100, 200, -200};
        AudioFrame frame = AudioFrame.fromPcm16(samples, 48_000, 2);
        byte[] wav = frame.toWavBytes();

        assertThat(wav).hasSize(44 + samples.length * 2);
        assertThat(new String(wav, 0, 4, StandardCharsets.US_ASCII)).isEqualTo("RIFF");
        assertThat(new String(wav, 8, 4, StandardCharsets.US_ASCII)).isEqualTo("WAVE");
        assertThat(new String(wav, 12, 4, StandardCharsets.US_ASCII)).isEqualTo("fmt ");
        assertThat(new String(wav, 36, 4, StandardCharsets.US_ASCII)).isEqualTo("data");

        ByteBuffer buffer = ByteBuffer.wrap(wav).order(ByteOrder.LITTLE_ENDIAN);
        assertThat(buffer.getInt(4)).isEqualTo(36 + samples.length * 2);
        assertThat(buffer.getInt(16)).isEqualTo(16);
        assertThat(buffer.getShort(20)).isEqualTo((short) 1);
        assertThat(buffer.getShort(22)).isEqualTo((short) 2);
        assertThat(buffer.getInt(24)).isEqualTo(48_000);
        assertThat(buffer.getInt(28)).isEqualTo(48_000 * 2 * 2);
        assertThat(buffer.getShort(32)).isEqualTo((short) 4);
        assertThat(buffer.getShort(34)).isEqualTo((short) 16);
        assertThat(buffer.getInt(40)).isEqualTo(samples.length * 2);
        assertThat(java.util.Arrays.copyOfRange(wav, 44, wav.length))
                .isEqualTo(frame.pcmBytes());

        Path path = tempDir.resolve("frame.wav");
        frame.writeWav(path);
        assertThat(Files.readAllBytes(path)).isEqualTo(wav);
    }

    @Test
    void userDataIsImmutableCopyAndWithUserDataReturnsNewFrame() {
        AudioFrame frame = AudioFrame.create(48_000, 1, 4)
                .withUserData(Map.of("source", "test", "frame", 3));
        assertThat(frame.userData()).containsEntry("source", "test").containsEntry("frame", 3);
        assertThatThrownBy(() -> frame.userData().put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
        short[] mutated = frame.pcm16();
        mutated[0] = 123;
        assertThat(frame.pcm16()[0]).isZero();
        AudioFrame copy = frame.withUserData(Map.of("only", true));
        assertThat(copy.userData()).containsOnlyKeys("only");
        assertThat(frame.userData()).containsKey("source");
    }
}
