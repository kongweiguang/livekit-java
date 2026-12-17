/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Real native {@code livekit_ffi.dll} integration test exercising the audio
 * source buffer-lifetime contract under forced GC and the SoX resampler.
 *
 * <p>No LiveKit server is required. Runs under Failsafe in an isolated forked
 * JVM with the real native library configured.
 */
@Timeout(90)
class AudioNativeIT {

    @AfterAll
    static void tearDownRuntime() {
        LiveKitRtc.shutdown();
    }

    @Test
    void realAudioSourceCaptureStressSurvivesForcedGcAndLateCancelledCallbacks() throws Exception {
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured; skipping audio native IT");

        AudioSource source = new AudioSource(48_000, 1, 2_000);
        try {
            int frameSamples = 480; // 10 ms at 48 kHz
            short[] pcm = new short[frameSamples];
            for (int i = 0; i < frameSamples; i++) {
                pcm[i] = (short) Math.round(
                        0.25 * Math.sin(2.0 * Math.PI * 440.0 * i / 48_000.0) * Short.MAX_VALUE);
            }
            for (int batch = 0; batch < 5; batch++) {
                CompletableFuture<Void> lastCompleted = null;
                for (int i = 0; i < 10; i++) {
                    AudioFrame frame = AudioFrame.fromPcm16(pcm, 48_000, 1);
                    CompletableFuture<Void> captured = source.captureFrame(frame);
                    if (i % 5 == 4) {
                        // Cancel some futures while native may still read the buffer.
                        captured.cancel(true);
                    } else {
                        lastCompleted = captured;
                    }
                    if (i % 3 == 0) {
                        System.gc();
                    }
                }
                assertThat(lastCompleted).isNotNull();
                lastCompleted.get(10, TimeUnit.SECONDS);
                source.waitForPlayout().get(5, TimeUnit.SECONDS);
                System.gc();
            }
        } finally {
            source.close();
            System.gc();
        }
    }

    @Test
    void realAudioResamplerResamples48kTo16kWithStrongSignal() {
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured; skipping audio native IT");

        AudioResampler resampler = new AudioResampler(
                48_000, 16_000, 1, AudioResamplerQuality.HIGH);
        try {
            List<AudioFrame> output = new ArrayList<>();
            int totalSamples = 4_800; // 100 ms at 48 kHz
            int chunkSamples = 480;
            for (int offset = 0; offset < totalSamples; offset += chunkSamples) {
                int count = Math.min(chunkSamples, totalSamples - offset);
                short[] pcm = new short[count];
                for (int i = 0; i < count; i++) {
                    double t = (offset + i) / 48_000.0;
                    pcm[i] = (short) Math.round(
                            0.5 * Math.sin(2.0 * Math.PI * 440.0 * t) * Short.MAX_VALUE);
                }
                output.addAll(resampler.push(AudioFrame.fromPcm16(pcm, 48_000, 1)));
            }
            output.addAll(resampler.flush());

            assertThat(output).isNotEmpty();
            List<Short> samples = new ArrayList<>();
            for (AudioFrame frame : output) {
                assertThat(frame.sampleRate()).isEqualTo(16_000);
                assertThat(frame.numChannels()).isEqualTo(1);
                for (short sample : frame.pcm16()) {
                    samples.add(sample);
                }
            }
            assertThat(samples.size()).isBetween(1_400, 1_800);
            long energy = 0;
            int peak = 0;
            int zeroCrossings = 0;
            short previous = 0;
            boolean hasPrevious = false;
            for (short sample : samples) {
                energy += (long) sample * sample;
                peak = Math.max(peak, Math.abs((int) sample));
                if (hasPrevious && ((previous < 0 && sample >= 0)
                        || (previous >= 0 && sample < 0))) {
                    zeroCrossings++;
                }
                previous = sample;
                hasPrevious = true;
            }
            assertThat(peak).as("resampled peak amplitude").isGreaterThan(3_000);
            assertThat(energy).as("resampled signal energy").isPositive();
            double durationSeconds = samples.size() / 16_000.0;
            double estimatedFrequency = zeroCrossings / 2.0 / durationSeconds;
            assertThat(estimatedFrequency)
                    .as("resampled dominant frequency should stay near 440 Hz")
                    .isBetween(350.0, 530.0);
        } finally {
            resampler.close();
        }
        System.gc();
    }

    private static boolean nativeLibraryAvailable() {
        String configured = System.getProperty("livekit.ffi.path");
        if (configured != null && !configured.isBlank()) {
            // Explicit -Dlivekit.ffi.path must run unconditionally so a bad path fails loudly.
            return true;
        }
        String env = System.getenv("LIVEKIT_LIB_PATH");
        if (env != null && !env.isBlank()) {
            return true;
        }
        String os = System.getProperty("os.name", "").toLowerCase();
        String arch = System.getProperty("os.arch", "").toLowerCase();
        String classifier;
        String library;
        if (os.contains("win")) {
            classifier = arch.contains("aarch64") ? "windows-aarch64" : "windows-x86_64";
            library = "livekit_ffi.dll";
        } else if (os.contains("mac") || os.contains("darwin")) {
            classifier = arch.contains("aarch64") || arch.contains("arm64")
                    ? "macos-arm64" : "macos-x86_64";
            library = "liblivekit_ffi.dylib";
        } else {
            classifier = arch.contains("aarch64") || arch.contains("arm64")
                    ? "linux-aarch64" : "linux-x86_64";
            library = "liblivekit_ffi.so";
        }
        return AudioNativeIT.class.getClassLoader()
                .getResource("META-INF/livekit-ffi/" + classifier + "/" + library) != null;
    }
}
