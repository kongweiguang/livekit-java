/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Real native {@code livekit_ffi.dll} integration test for the WebRTC audio
 * processing module: processes real 10 ms 48 kHz PCM frames through forward
 * and reverse streams, adjusts stream delay, and releases the native handle
 * cleanly.
 */
@Timeout(90)
class ApmNativeIT {

    @AfterAll
    static void tearDownRuntime() {
        LiveKitRtc.shutdown();
    }

    @Test
    void realApmProcessesPcmFramesInPlaceAndClosesCleanly() {
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured; skipping APM native IT");

        int sampleRate = 48_000;
        int channels = 1;
        int samplesPerChannel = 480; // exactly 10 ms at 48 kHz
        short[] pcm = new short[samplesPerChannel];
        for (int i = 0; i < samplesPerChannel; i++) {
            double t = i / (double) sampleRate;
            pcm[i] = (short) Math.round(
                    0.35 * Math.sin(2.0 * Math.PI * 440.0 * t) * Short.MAX_VALUE);
        }
        AudioFrame frame = AudioFrame.fromPcm16(pcm, sampleRate, channels);

        AudioProcessingModule module = new AudioProcessingModule(
                true, true, true, true);
        try {
            module.setStreamDelayMs(10);
            for (int i = 0; i < 50; i++) {
                AudioFrame reverse = module.processReverseStream(frame);
                assertThat(reverse.sampleRate()).isEqualTo(sampleRate);
                assertThat(reverse.numChannels()).isEqualTo(channels);
                assertThat(reverse.samplesPerChannel()).isEqualTo(samplesPerChannel);
                AudioFrame processed = module.processStream(frame);
                assertThat(processed.sampleRate()).isEqualTo(sampleRate);
                assertThat(processed.numChannels()).isEqualTo(channels);
                assertThat(processed.samplesPerChannel()).isEqualTo(samplesPerChannel);
                assertThat(processed.pcmBytes()).hasSize(samplesPerChannel * 2);
            }
            // Frames with no reverse stream input must also work.
            AudioProcessingModule simple = new AudioProcessingModule();
            try {
                AudioFrame silent = AudioFrame.create(48_000, 1, 480);
                AudioFrame out = simple.processStream(silent);
                assertThat(out.samplesPerChannel()).isEqualTo(480);
                assertThat(simple.processReverseStream(silent).samplesPerChannel())
                        .isEqualTo(480);
            } finally {
                simple.close();
            }
        } finally {
            module.close();
            module.close();
        }
        System.gc();
    }

    private static boolean nativeLibraryAvailable() {
        String configured = System.getProperty("livekit.ffi.path");
        if (configured != null && !configured.isBlank()) {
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
        return ApmNativeIT.class.getClassLoader()
                .getResource("META-INF/livekit-ffi/" + classifier + "/" + library) != null;
    }
}
