/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable frame of interleaved signed 16-bit little-endian PCM audio.
 *
 * <p>Sample data is stored as Java {@code short} values in interleaved channel
 * order (left, right, left, right, ...). All accessors return defensive copies
 * or immutable views, so a frame can safely be handed between the media
 * callback lane and application threads.
 */
public final class AudioFrame {

    private final short[] samples;
    private final int sampleRate;
    private final int numChannels;
    private final int samplesPerChannel;
    private final Map<String, Object> userData;

    private AudioFrame(
            short[] samples,
            int sampleRate,
            int numChannels,
            int samplesPerChannel,
            Map<String, Object> userData) {
        this.samples = samples;
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.samplesPerChannel = samplesPerChannel;
        this.userData = userData == null || userData.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(userData));
    }

    /**
     * Creates a zero-filled frame with the requested geometry.
     *
     * @param sampleRate sample rate in Hz, must be positive
     * @param numChannels channel count (1 for mono, 2 for stereo), must be positive
     * @param samplesPerChannel samples per channel, must be non-negative
     */
    public static AudioFrame create(int sampleRate, int numChannels, int samplesPerChannel) {
        validateGeometry(sampleRate, numChannels, samplesPerChannel);
        long totalSamples = (long) numChannels * samplesPerChannel;
        checkSampleCount(totalSamples);
        return new AudioFrame(
                new short[(int) totalSamples], sampleRate, numChannels, samplesPerChannel, null);
    }

    /**
     * Creates a frame from interleaved int16 samples. The number of samples per
     * channel is derived from the array length and channel count.
     */
    public static AudioFrame fromPcm16(short[] samples, int sampleRate, int numChannels) {
        Objects.requireNonNull(samples, "samples");
        if (numChannels <= 0) {
            throw new IllegalArgumentException("numChannels must be positive: " + numChannels);
        }
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive: " + sampleRate);
        }
        if (samples.length % numChannels != 0) {
            throw new IllegalArgumentException(
                    "samples length " + samples.length
                            + " is not divisible by numChannels " + numChannels);
        }
        return new AudioFrame(
                samples.clone(), sampleRate, numChannels, samples.length / numChannels, null);
    }

    /**
     * Creates a frame from interleaved little-endian PCM16 bytes.
     *
     * <p>The byte array must contain at least
     * {@code numChannels * samplesPerChannel * 2} bytes; trailing bytes past
     * that size are ignored, matching the Python SDK contract.
     */
    public static AudioFrame fromPcm16(
            byte[] pcmLittleEndian, int sampleRate, int numChannels, int samplesPerChannel) {
        Objects.requireNonNull(pcmLittleEndian, "pcmLittleEndian");
        validateGeometry(sampleRate, numChannels, samplesPerChannel);
        long totalSamplesLong = (long) numChannels * samplesPerChannel;
        long requiredBytes = totalSamplesLong * 2L;
        if (requiredBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Audio frame payload is too large: " + requiredBytes);
        }
        if (pcmLittleEndian.length < requiredBytes) {
            throw new IllegalArgumentException(
                    "PCM byte length " + pcmLittleEndian.length + " is smaller than required "
                            + requiredBytes + " bytes for " + numChannels + " channels x "
                            + samplesPerChannel + " samples");
        }
        int totalSamples = (int) totalSamplesLong;
        short[] decoded = new short[totalSamples];
        for (int i = 0; i < totalSamples; i++) {
            int offset = i * 2;
            int low = pcmLittleEndian[offset] & 0xFF;
            int high = pcmLittleEndian[offset + 1] << 8;
            decoded[i] = (short) (low | high);
        }
        return new AudioFrame(decoded, sampleRate, numChannels, samplesPerChannel, null);
    }

    /**
     * Creates a frame from interleaved little-endian PCM16 bytes, deriving
     * {@code samplesPerChannel} from the byte length.
     */
    public static AudioFrame fromPcm16(byte[] pcmLittleEndian, int sampleRate, int numChannels) {
        Objects.requireNonNull(pcmLittleEndian, "pcmLittleEndian");
        if (numChannels <= 0) {
            throw new IllegalArgumentException("numChannels must be positive: " + numChannels);
        }
        if (pcmLittleEndian.length % (2 * numChannels) != 0) {
            throw new IllegalArgumentException(
                    "PCM byte length " + pcmLittleEndian.length
                            + " is not divisible by 2 * numChannels " + (2 * numChannels));
        }
        int samplesPerChannel = pcmLittleEndian.length / (2 * numChannels);
        return fromPcm16(pcmLittleEndian, sampleRate, numChannels, samplesPerChannel);
    }

    /**
     * Concatenates frames with matching sample rate and channel count.
     *
     * @throws IllegalArgumentException if the list is empty or metadata differs
     */
    public static AudioFrame combine(List<AudioFrame> frames) {
        Objects.requireNonNull(frames, "frames");
        if (frames.isEmpty()) {
            throw new IllegalArgumentException("frames must not be empty");
        }
        AudioFrame first = Objects.requireNonNull(frames.get(0), "frames[0]");
        int expectedRate = first.sampleRate;
        int expectedChannels = first.numChannels;
        long totalSamplesLong = 0;
        for (AudioFrame frame : frames) {
            Objects.requireNonNull(frame, "frame");
            if (frame.sampleRate != expectedRate) {
                throw new IllegalArgumentException(
                        "Sample rate mismatch: expected " + expectedRate + ", got "
                                + frame.sampleRate);
            }
            if (frame.numChannels != expectedChannels) {
                throw new IllegalArgumentException(
                        "Channel count mismatch: expected " + expectedChannels + ", got "
                                + frame.numChannels);
            }
            totalSamplesLong += frame.samples.length;
            checkSampleCount(totalSamplesLong);
        }
        if (totalSamplesLong / expectedChannels > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Combined audio frame is too large");
        }
        short[] combined = new short[(int) totalSamplesLong];
        int offset = 0;
        for (AudioFrame frame : frames) {
            System.arraycopy(frame.samples, 0, combined, offset, frame.samples.length);
            offset += frame.samples.length;
        }
        int samplesPerChannel = combined.length / expectedChannels;
        return new AudioFrame(
                combined, expectedRate, expectedChannels, samplesPerChannel, null);
    }

    public int sampleRate() {
        return sampleRate;
    }

    public int numChannels() {
        return numChannels;
    }

    public int samplesPerChannel() {
        return samplesPerChannel;
    }

    /** Frame duration in seconds ({@code samplesPerChannel / sampleRate}). */
    public double durationSeconds() {
        return samplesPerChannel / (double) sampleRate;
    }

    /** Frame duration as a {@link Duration}. */
    public Duration duration() {
        long seconds = samplesPerChannel / sampleRate;
        long remainderSamples = samplesPerChannel % sampleRate;
        long nanos = (remainderSamples * 1_000_000_000L) / sampleRate;
        return Duration.ofSeconds(seconds, nanos);
    }

    /** Defensive copy of the interleaved int16 samples. */
    public short[] pcm16() {
        return samples.clone();
    }

    /** Defensive copy of the interleaved little-endian PCM16 bytes. */
    public byte[] pcmBytes() {
        byte[] bytes = new byte[samples.length * 2];
        for (int i = 0; i < samples.length; i++) {
            short sample = samples[i];
            bytes[i * 2] = (byte) (sample & 0xFF);
            bytes[i * 2 + 1] = (byte) ((sample >> 8) & 0xFF);
        }
        return bytes;
    }

    /** Immutable user metadata map associated with this frame. */
    public Map<String, Object> userData() {
        return userData;
    }

    /** Returns a copy carrying the supplied user metadata map. */
    public AudioFrame withUserData(Map<String, Object> userData) {
        return new AudioFrame(
                samples.clone(), sampleRate, numChannels, samplesPerChannel,
                userData == null ? null : new LinkedHashMap<>(userData));
    }

    /**
     * Encodes this frame as a canonical 44-byte-header RIFF/WAVE PCM16 file.
     */
    public byte[] toWavBytes() {
        byte[] pcm = pcmBytes();
        long dataSizeLong = pcm.length;
        long riffSizeLong = 36L + dataSizeLong;
        if (dataSizeLong > 0xFFFF_FFFFL - 36L) {
            throw new IllegalArgumentException("Audio data is too large for WAV: " + dataSizeLong);
        }
        int dataSize = pcm.length;
        int riffSize = (int) riffSizeLong;
        byte[] wav = new byte[44 + dataSize];
        writeAscii(wav, 0, "RIFF");
        writeIntLe(wav, 4, riffSize);
        writeAscii(wav, 8, "WAVE");
        writeAscii(wav, 12, "fmt ");
        writeIntLe(wav, 16, 16);
        writeShortLe(wav, 20, (short) 1);
        writeShortLe(wav, 22, (short) numChannels);
        writeIntLe(wav, 24, sampleRate);
        writeIntLe(wav, 28, sampleRate * numChannels * 2);
        writeShortLe(wav, 32, (short) (numChannels * 2));
        writeShortLe(wav, 34, (short) 16);
        writeAscii(wav, 36, "data");
        writeIntLe(wav, 40, dataSize);
        System.arraycopy(pcm, 0, wav, 44, dataSize);
        return wav;
    }

    /** Writes this frame to {@code path} in canonical WAV format. */
    public void writeWav(Path path) throws IOException {
        Objects.requireNonNull(path, "path");
        Files.write(path, toWavBytes());
    }

    private static void validateGeometry(
            int sampleRate, int numChannels, int samplesPerChannel) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive: " + sampleRate);
        }
        if (numChannels <= 0) {
            throw new IllegalArgumentException(
                    "numChannels must be positive: " + numChannels);
        }
        if (samplesPerChannel < 0) {
            throw new IllegalArgumentException(
                    "samplesPerChannel must be non-negative: " + samplesPerChannel);
        }
    }

    private static void checkSampleCount(long totalSamples) {
        if (totalSamples > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Audio frame is too large: " + totalSamples);
        }
    }

    private static void writeAscii(byte[] target, int offset, String text) {
        for (int i = 0; i < text.length(); i++) {
            target[offset + i] = (byte) text.charAt(i);
        }
    }

    private static void writeIntLe(byte[] target, int offset, int value) {
        target[offset] = (byte) (value & 0xFF);
        target[offset + 1] = (byte) ((value >> 8) & 0xFF);
        target[offset + 2] = (byte) ((value >> 16) & 0xFF);
        target[offset + 3] = (byte) ((value >> 24) & 0xFF);
    }

    private static void writeShortLe(byte[] target, int offset, short value) {
        target[offset] = (byte) (value & 0xFF);
        target[offset + 1] = (byte) ((value >> 8) & 0xFF);
    }

    @Override
    public String toString() {
        return "AudioFrame{sampleRate=" + sampleRate
                + ", numChannels=" + numChannels
                + ", samplesPerChannel=" + samplesPerChannel
                + ", durationSeconds=" + String.format("%.3f", durationSeconds())
                + '}';
    }
}
