/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import io.github.kongweiguang.livekit.rtc.video.VideoBufferType;
import io.github.kongweiguang.livekit.rtc.video.VideoFrame;
import io.github.kongweiguang.livekit.rtc.video.VideoFrameEvent;
import io.github.kongweiguang.livekit.rtc.video.VideoRotation;
import io.github.kongweiguang.livekit.rtc.video.VideoSource;
import io.github.kongweiguang.livekit.rtc.video.VideoStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Live two-client WSL {@code livekit-server --dev} video end-to-end test:
 * publisher streams vivid solid-green RGBA frames through {@link VideoSource}
 * + {@link LocalVideoTrack}; subscriber receives decoded RGBA frames through
 * {@link VideoStream} and verifies dimensions/aspect ratio and dominant green
 * channel averages, proving encode -> SFU -> decode pixel integrity.
 */
@Timeout(120)
class VideoLiveServerIT {

    private static final int WIDTH = 320;
    private static final int HEIGHT = 240;

    @Test
    void twoClientsStreamSolidColorVideoOverLiveKitServer() throws Exception {
        String url = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(url != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        String roomName = "livekit-java-video-e2e-" + UUID.randomUUID();
        String publisherToken = token(apiKey, apiSecret, roomName, "publisher", "Publisher");
        String subscriberToken = token(apiKey, apiSecret, roomName, "subscriber", "Subscriber");

        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        AtomicReference<Throwable> panic = new AtomicReference<>();
        Thread.UncaughtExceptionHandler previousHandler =
                Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((thread, error) ->
                uncaught.compareAndSet(null, error));

        Room publisher = new Room();
        Room subscriber = new Room();
        VideoSource source = null;
        VideoStream stream = null;
        LocalVideoTrack localTrack = null;
        try {
            LiveKitRtc.setPanicHandler(error -> panic.compareAndSet(null, error));

            AtomicReference<VideoStream> streamRef = new AtomicReference<>();
            AtomicReference<Throwable> streamOpenError = new AtomicReference<>();
            CountDownLatch subscribedStreamReady = new CountDownLatch(1);
            subscriber.addListener(new RoomListener() {
                @Override
                public void onTrackSubscribed(
                        Room room,
                        RemoteTrack track,
                        RemoteTrackPublication publication,
                        RemoteParticipant participant) {
                    if (track instanceof RemoteVideoTrack videoTrack) {
                        try {
                            VideoStream opened = VideoStream.fromTrack(
                                    videoTrack,
                                    VideoStream.Options.builder()
                                            .format(VideoBufferType.RGBA)
                                            .build());
                            streamRef.set(opened);
                        } catch (Throwable t) {
                            streamOpenError.set(t);
                        } finally {
                            subscribedStreamReady.countDown();
                        }
                    }
                }
            });

            subscriber.connect(url, subscriberToken).get(20, TimeUnit.SECONDS);
            publisher.connect(url, publisherToken).get(20, TimeUnit.SECONDS);

            source = new VideoSource(WIDTH, HEIGHT);
            localTrack = LocalVideoTrack.createVideoTrack("solid-green", source);
            LocalTrackPublication publication = publisher.localParticipant()
                    .publishTrack(localTrack, TrackPublishOptions.builder()
                            .source(TrackSource.CAMERA)
                            .videoCodec(VideoCodec.VP8)
                            .simulcast(false)
                            .build())
                    .get(20, TimeUnit.SECONDS);
            assertThat(subscribedStreamReady.await(20, TimeUnit.SECONDS)).isTrue();
            if (streamOpenError.get() != null) {
                throw new AssertionError("Subscriber failed to open video stream",
                        streamOpenError.get());
            }
            stream = Objects.requireNonNull(streamRef.get(), "subscriber video stream");
            publication.waitForSubscription().get(20, TimeUnit.SECONDS);

            VideoSource publisherSource = source;
            byte[] greenRgba = solidRgba(WIDTH, HEIGHT, 0, 255, 0, 255);
            VideoFrame greenFrame =
                    new VideoFrame(WIDTH, HEIGHT, VideoBufferType.RGBA, greenRgba);
            AtomicBoolean stopPublishing = new AtomicBoolean();
            AtomicReference<Throwable> publishError = new AtomicReference<>();
            Thread publisherThread = new Thread(() -> {
                try {
                    long startNanos = System.nanoTime();
                    long frameIndex = 0L;
                    long intervalNanos = 33_333_333L; // ~30 fps
                    long maxDuration = TimeUnit.SECONDS.toNanos(20);
                    while (!stopPublishing.get()) {
                        long elapsed = System.nanoTime() - startNanos;
                        if (elapsed > maxDuration) {
                            break;
                        }
                        long timestampUs = Math.max(1L, elapsed / 1_000L);
                        publisherSource.captureFrame(
                                greenFrame, timestampUs, VideoRotation.ROTATION_0);
                        frameIndex++;
                        long target = startNanos + frameIndex * intervalNanos;
                        long waitNanos = target - System.nanoTime();
                        if (waitNanos > 0) {
                            LockSupport.parkNanos(waitNanos);
                        }
                    }
                } catch (Throwable t) {
                    publishError.set(t);
                }
            }, "e2e-video-publisher");
            publisherThread.setDaemon(true);
            publisherThread.start();

            VideoStream subscriberStream = stream;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
            int framesReceived = 0;
            boolean accepted = false;
            int acceptedWidth = 0;
            int acceptedHeight = 0;
            double[] acceptedAverage = null;
            int lastWidth = 0;
            int lastHeight = 0;
            double[] lastAverage = null;
            try {
                while (System.nanoTime() < deadline && !accepted) {
                    Optional<VideoFrameEvent> event =
                            subscriberStream.pollFrame(Duration.ofMillis(200));
                    if (event.isEmpty()) {
                        continue;
                    }
                    VideoFrame frame = event.get().frame();
                    framesReceived++;
                    lastWidth = frame.width();
                    lastHeight = frame.height();
                    lastAverage = averageRgba(frame.data());
                    if (lastWidth <= 0 || lastHeight <= 0) {
                        continue;
                    }
                    double aspect = lastWidth / (double) lastHeight;
                    if (aspect < 1.2 || aspect > 1.45) {
                        continue;
                    }
                    if (lastAverage[1] > 140.0
                            && lastAverage[1] > lastAverage[0] * 1.5
                            && lastAverage[1] > lastAverage[2] * 1.5) {
                        accepted = true;
                        acceptedWidth = lastWidth;
                        acceptedHeight = lastHeight;
                        acceptedAverage = lastAverage;
                    }
                }
            } finally {
                stopPublishing.set(true);
                publisherThread.join(10_000);
            }
            assertThat(publisherThread.isAlive()).isFalse();
            if (publishError.get() != null) {
                throw new AssertionError("Publisher streaming failed", publishError.get());
            }
            assertThat(accepted)
                    .as("decoded green RGBA video frame; received=%d last=%dx%d average=%s",
                            framesReceived, lastWidth, lastHeight, averageString(lastAverage))
                    .isTrue();
            assertThat(framesReceived).isGreaterThan(0);
            assertThat(acceptedWidth).isPositive();
            assertThat(acceptedHeight).isPositive();
            double acceptedAspect = acceptedWidth / (double) acceptedHeight;
            assertThat(acceptedAspect).isBetween(1.2, 1.45);
            assertThat(acceptedAverage).isNotNull();
            assertThat(acceptedAverage[1]).isGreaterThan(140.0);
            assertThat(acceptedAverage[1]).isGreaterThan(acceptedAverage[0] * 1.5);
            assertThat(acceptedAverage[1]).isGreaterThan(acceptedAverage[2] * 1.5);

            stream.close();
            stream = null;
            source.close();
            source = null;
            DomainInternals.closeTrackHandle(localTrack);
            localTrack = null;

            publisher.disconnect().get(20, TimeUnit.SECONDS);
            subscriber.disconnect().get(20, TimeUnit.SECONDS);
            awaitCondition("publisher disconnected", () -> !publisher.isConnected());
            awaitCondition("subscriber disconnected", () -> !subscriber.isConnected());
        } finally {
            if (localTrack != null) {
                try {
                    DomainInternals.closeTrackHandle(localTrack);
                } catch (Throwable ignored) {
                    // Best effort cleanup.
                }
            }
            if (source != null) {
                try {
                    source.close();
                } catch (Throwable ignored) {
                    // Best effort cleanup.
                }
            }
            if (stream != null) {
                try {
                    stream.close();
                } catch (Throwable ignored) {
                    // Best effort cleanup.
                }
            }
            closeQuietly(publisher);
            closeQuietly(subscriber);
            LiveKitRtc.setPanicHandler(null);
            LiveKitRtc.shutdown();
            Thread.setDefaultUncaughtExceptionHandler(previousHandler);
        }
        assertThat(uncaught.get()).as("uncaught exceptions in live video E2E").isNull();
        assertThat(panic.get()).as("native panic in live video E2E").isNull();
    }

    private static byte[] solidRgba(int width, int height, int r, int g, int b, int a) {
        byte[] data = new byte[width * height * 4];
        for (int i = 0; i < data.length; i += 4) {
            data[i] = (byte) r;
            data[i + 1] = (byte) g;
            data[i + 2] = (byte) b;
            data[i + 3] = (byte) a;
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
        if (pixels == 0) {
            return new double[] {0, 0, 0, 0};
        }
        return new double[] {
                r / (double) pixels,
                g / (double) pixels,
                b / (double) pixels,
                a / (double) pixels
        };
    }

    private static String averageString(double[] average) {
        if (average == null) {
            return "none";
        }
        return String.format("R=%.1f G=%.1f B=%.1f A=%.1f",
                average[0], average[1], average[2], average[3]);
    }

    private static void closeQuietly(Room room) {
        if (room == null) {
            return;
        }
        try {
            room.close();
        } catch (Throwable ignored) {
            // Best effort cleanup.
        }
    }

    private static void awaitCondition(String description, BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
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
        return VideoLiveServerIT.class.getClassLoader()
                .getResource("META-INF/livekit-ffi/" + classifier + "/" + library) != null;
    }

    private static String propertyOrDefault(String key, String fallback) {
        String value = System.getProperty(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return null;
    }

    private static String token(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name) {
        Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
        String header = encoder.encodeToString(
                "{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        long now = Instant.now().getEpochSecond();
        String payloadJson = "{"
                + "\"iss\":\"" + jsonEscape(apiKey) + "\","
                + "\"sub\":\"" + jsonEscape(identity) + "\","
                + "\"name\":\"" + jsonEscape(name) + "\","
                + "\"nbf\":" + (now - 5) + ","
                + "\"exp\":" + (now + 3600) + ","
                + "\"video\":{"
                + "\"room\":\"" + jsonEscape(roomName) + "\","
                + "\"roomJoin\":true,"
                + "\"canPublish\":true,"
                + "\"canSubscribe\":true,"
                + "\"canPublishData\":true,"
                + "\"canUpdateOwnMetadata\":true"
                + "}}";
        String payload = encoder.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        String signingInput = header + "." + payload;
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(
                    apiSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] signature = mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
            return signingInput + "." + encoder.encodeToString(signature);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to sign LiveKit test token", e);
        }
    }

    private static String jsonEscape(String value) {
        return Objects.requireNonNull(value, "value")
                .replace("\\", "\\\\")
                .replace("\"", "\\\"");
    }
}
