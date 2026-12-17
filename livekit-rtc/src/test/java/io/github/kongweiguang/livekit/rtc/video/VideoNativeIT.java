/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Real native {@code livekit_ffi.dll} integration test exercising the video
 * converter (RGBA -> I420 -> RGBA with even and odd dimensions) and a sustained
 * {@link VideoSource} capture loop under forced GC.
 *
 * <p>No LiveKit server is required. Runs under Failsafe in an isolated forked
 * JVM with the real native library configured.
 */
@Timeout(120)
class VideoNativeIT {

    @AfterAll
    static void tearDownRuntime() {
        LiveKitRtc.shutdown();
    }

    @Test
    void realNativeConverterRoundTripsKnownSolidColorsForEvenAndOddDimensions() {
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured; skipping video native IT");

        int[][] dimensions = {
                {64, 48},
                {65, 49}
        };
        int[][] colors = {
                {0, 255, 0, 255},
                {0, 0, 255, 255},
                {210, 60, 30, 255}
        };
        for (int[] dimension : dimensions) {
            int width = dimension[0];
            int height = dimension[1];
            for (int[] color : colors) {
                byte[] rgba = solidRgba(width, height, color);
                VideoFrame source = new VideoFrame(width, height, VideoBufferType.RGBA, rgba);

                VideoFrame i420 = source.convert(VideoBufferType.I420);
                assertThat(i420.type()).isEqualTo(VideoBufferType.I420);
                assertThat(i420.width()).isEqualTo(width);
                assertThat(i420.height()).isEqualTo(height);
                assertThat(i420.data()).hasSize(VideoFrame.expectedSize(
                        width, height, VideoBufferType.I420));

                VideoFrame roundTrip = i420.convert(VideoBufferType.RGBA);
                assertThat(roundTrip.type()).isEqualTo(VideoBufferType.RGBA);
                assertThat(roundTrip.width()).isEqualTo(width);
                assertThat(roundTrip.height()).isEqualTo(height);
                assertThat(roundTrip.data()).hasSize(width * height * 4);

                double[] average = averageRgba(roundTrip.data());
                assertThat(average[0])
                        .as("red average for %dx%d color %s", width, height,
                                Arrays.toString(color))
                        .isCloseTo(color[0], org.assertj.core.data.Offset.offset(24.0));
                assertThat(average[1])
                        .as("green average for %dx%d color %s", width, height,
                                Arrays.toString(color))
                        .isCloseTo(color[1], org.assertj.core.data.Offset.offset(24.0));
                assertThat(average[2])
                        .as("blue average for %dx%d color %s", width, height,
                                Arrays.toString(color))
                        .isCloseTo(color[2], org.assertj.core.data.Offset.offset(24.0));
                assertThat(average[3])
                        .as("alpha average for %dx%d", width, height)
                        .isEqualTo(255.0);
            }
        }
    }

    @Test
    void realVideoSourceSustainedCaptureSurvivesForcedGc() {
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured; skipping video native IT");

        int width = 160;
        int height = 120;
        VideoSource source = new VideoSource(width, height);
        try {
            byte[] rgbaBytes = solidRgba(width, height, new int[] {20, 180, 220, 255});
            VideoFrame rgbaFrame = new VideoFrame(width, height, VideoBufferType.RGBA, rgbaBytes);
            VideoFrame i420Frame = rgbaFrame.convert(VideoBufferType.I420);

            for (int batch = 0; batch < 5; batch++) {
                for (int i = 0; i < 12; i++) {
                    VideoFrame frame = (i % 2 == 0) ? rgbaFrame : i420Frame;
                    source.captureFrame(
                            frame,
                            (batch * 12L + i) * 33_333L,
                            VideoRotation.ROTATION_0);
                    if (i % 3 == 0) {
                        System.gc();
                    }
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(3));
                }
                System.gc();
            }
        } finally {
            source.close();
            source.close();
            System.gc();
        }
    }

    private static byte[] solidRgba(int width, int height, int[] color) {
        byte[] data = new byte[width * height * 4];
        for (int i = 0; i < data.length; i += 4) {
            data[i] = (byte) color[0];
            data[i + 1] = (byte) color[1];
            data[i + 2] = (byte) color[2];
            data[i + 3] = (byte) color[3];
        }
        return data;
    }

    private static double[] averageRgba(byte[] rgba) {
        long r = 0;
        long g = 0;
        long b = 0;
        long a = 0;
        long pixels = rgba.length / 4;
        for (int i = 0; i < rgba.length; i += 4) {
            r += rgba[i] & 0xFF;
            g += rgba[i + 1] & 0xFF;
            b += rgba[i + 2] & 0xFF;
            a += rgba[i + 3] & 0xFF;
        }
        return new double[] {
                r / (double) pixels,
                g / (double) pixels,
                b / (double) pixels,
                a / (double) pixels
        };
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
        return VideoNativeIT.class.getClassLoader()
                .getResource("META-INF/livekit-ffi/" + classifier + "/" + library) != null;
    }
}
