/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Live two-client WSL {@code livekit-server --dev} audio end-to-end test:
 * publisher streams 1.5 s of 440 Hz PCM through {@link AudioSource} +
 * {@link LocalAudioTrack}; subscriber receives through {@link AudioStream},
 * writes a temp WAV and verifies format, energy and dominant frequency.
 */
@Timeout(120)
class AudioLiveServerIT {

    private static final int SAMPLE_RATE = 48_000;
    private static final int NUM_CHANNELS = 1;
    private static final double TONE_HZ = 440.0;

    @Test
    void twoClientsStream440HzSineOverLiveKitServer() throws Exception {
        String url = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(url != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        String roomName = "livekit-java-audio-e2e-" + UUID.randomUUID();
        String publisherToken = token(apiKey, apiSecret, roomName, "publisher", "Publisher");
        String subscriberToken = token(apiKey, apiSecret, roomName, "subscriber", "Subscriber");

        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        Thread.UncaughtExceptionHandler previousHandler =
                Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((thread, error) ->
                uncaught.compareAndSet(null, error));

        Room publisher = new Room();
        Room subscriber = new Room();
        AudioSource source = null;
        AudioStream stream = null;
        try {
            AtomicReference<AudioStream> streamRef = new AtomicReference<>();
            CountDownLatch subscribedStreamReady = new CountDownLatch(1);
            subscriber.addListener(new RoomListener() {
                @Override
                public void onTrackSubscribed(
                        Room room,
                        RemoteTrack track,
                        RemoteTrackPublication publication,
                        RemoteParticipant participant) {
                    if (track instanceof RemoteAudioTrack audioTrack) {
                        AudioStream opened = AudioStream.fromTrack(
                                audioTrack,
                                AudioStream.Options.builder()
                                        .sampleRate(SAMPLE_RATE)
                                        .numChannels(NUM_CHANNELS)
                                        .capacity(0)
                                        .build());
                        streamRef.set(opened);
                        subscribedStreamReady.countDown();
                    }
                }
            });

            subscriber.connect(url, subscriberToken).get(20, TimeUnit.SECONDS);
            publisher.connect(url, publisherToken).get(20, TimeUnit.SECONDS);

            source = new AudioSource(SAMPLE_RATE, NUM_CHANNELS, 2_000);
            LocalAudioTrack localTrack =
                    LocalAudioTrack.createAudioTrack("sine-440", source);
            LocalTrackPublication publication = publisher.localParticipant()
                    .publishTrack(localTrack)
                    .get(20, TimeUnit.SECONDS);
            assertThat(subscribedStreamReady.await(20, TimeUnit.SECONDS)).isTrue();
            stream = Objects.requireNonNull(streamRef.get(), "subscriber audio stream");
            publication.waitForSubscription().get(20, TimeUnit.SECONDS);

            AudioSource publisherSource = source;
            AtomicReference<Throwable> publishError = new AtomicReference<>();
            Thread publisherThread = new Thread(() -> {
                try {
                    publishSine(publisherSource, 1.5);
                } catch (Throwable t) {
                    publishError.set(t);
                }
            }, "e2e-audio-publisher");

            List<AudioFrame> received = new ArrayList<>();
            long collectStart = System.nanoTime();
            publisherThread.start();
            long collectDeadline = collectStart + TimeUnit.MILLISECONDS.toNanos(2_600);
            while (System.nanoTime() < collectDeadline) {
                Optional<AudioFrameEvent> event =
                        stream.pollFrame(Duration.ofMillis(100));
                if (event.isPresent()) {
                    received.add(event.get().frame());
                }
                if (!publisherThread.isAlive() && received.size() > 0
                        && System.nanoTime() > collectStart
                                + TimeUnit.MILLISECONDS.toNanos(1_900)) {
                    break;
                }
            }
            publisherThread.join(10_000);
            assertThat(publisherThread.isAlive()).isFalse();
            if (publishError.get() != null) {
                throw new AssertionError("Publisher streaming failed", publishError.get());
            }
            assertThat(received).as("received remote audio frames").isNotEmpty();

            AudioFrame combined = AudioFrame.combine(received);
            assertThat(combined.sampleRate()).isEqualTo(SAMPLE_RATE);
            assertThat(combined.numChannels()).isEqualTo(NUM_CHANNELS);
            byte[] wavBytes = combined.toWavBytes();
            Path wavFile = Files.createTempFile("livekit-audio-e2e-", ".wav");
            wavFile.toFile().deleteOnExit();
            Files.write(wavFile, wavBytes);
            assertThat(Files.size(wavFile)).isEqualTo(wavBytes.length);

            verifyWavHeader(wavBytes, combined);
            verifyTone(combined);

            publisher.disconnect().get(20, TimeUnit.SECONDS);
            subscriber.disconnect().get(20, TimeUnit.SECONDS);
            awaitCondition("publisher disconnected", () -> !publisher.isConnected());
            awaitCondition("subscriber disconnected", () -> !subscriber.isConnected());
        } finally {
            if (stream != null) {
                try {
                    stream.close();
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
            closeQuietly(publisher);
            closeQuietly(subscriber);
            LiveKitRtc.shutdown();
            Thread.setDefaultUncaughtExceptionHandler(previousHandler);
        }
        assertThat(uncaught.get()).as("uncaught exceptions in live audio E2E").isNull();
    }

    private static void publishSine(AudioSource source, double durationSeconds)
            throws Exception {
        int frameSamples = SAMPLE_RATE / 50; // 20 ms
        long totalFrames = Math.round(durationSeconds * 50.0);
        long startNanos = System.nanoTime();
        long sampleIndex = 0;
        for (long frameIndex = 0; frameIndex < totalFrames; frameIndex++) {
            short[] pcm = new short[frameSamples];
            for (int i = 0; i < frameSamples; i++) {
                double t = (sampleIndex + i) / (double) SAMPLE_RATE;
                double value = 0.3 * Math.sin(2.0 * Math.PI * TONE_HZ * t);
                pcm[i] = (short) Math.round(value * Short.MAX_VALUE);
            }
            sampleIndex += frameSamples;
            source.captureFrame(AudioFrame.fromPcm16(pcm, SAMPLE_RATE, NUM_CHANNELS))
                    .get(5, TimeUnit.SECONDS);
            long targetNanos = startNanos + (frameIndex + 1) * 20_000_000L;
            long waitNanos = targetNanos - System.nanoTime();
            if (waitNanos > 0) {
                LockSupport.parkNanos(waitNanos);
            }
        }
        source.waitForPlayout().get(5, TimeUnit.SECONDS);
    }

    private static void verifyWavHeader(byte[] wav, AudioFrame frame) {
        byte[] pcm = frame.pcmBytes();
        assertThat(wav).hasSize(44 + pcm.length);
        assertThat(new String(wav, 0, 4, StandardCharsets.US_ASCII)).isEqualTo("RIFF");
        assertThat(new String(wav, 8, 4, StandardCharsets.US_ASCII)).isEqualTo("WAVE");
        assertThat(new String(wav, 12, 4, StandardCharsets.US_ASCII)).isEqualTo("fmt ");
        assertThat(new String(wav, 36, 4, StandardCharsets.US_ASCII)).isEqualTo("data");
        ByteBuffer buffer = ByteBuffer.wrap(wav).order(ByteOrder.LITTLE_ENDIAN);
        assertThat(buffer.getInt(4)).isEqualTo(36 + pcm.length);
        assertThat(buffer.getInt(16)).isEqualTo(16);
        assertThat(buffer.getShort(20)).isEqualTo((short) 1);
        assertThat(buffer.getShort(22)).isEqualTo((short) NUM_CHANNELS);
        assertThat(buffer.getInt(24)).isEqualTo(SAMPLE_RATE);
        assertThat(buffer.getInt(28)).isEqualTo(SAMPLE_RATE * NUM_CHANNELS * 2);
        assertThat(buffer.getShort(32)).isEqualTo((short) (NUM_CHANNELS * 2));
        assertThat(buffer.getShort(34)).isEqualTo((short) 16);
        assertThat(buffer.getInt(40)).isEqualTo(pcm.length);
    }

    private static void verifyTone(AudioFrame frame) {
        short[] samples = frame.pcm16();
        int start = 0;
        while (start < samples.length && Math.abs((int) samples[start]) < 200) {
            start++;
        }
        assertThat(start).as("non-silent audio present").isLessThan(samples.length);
        // Skip codec warm-up/gain ramp region but keep plenty of signal.
        int warmup = Math.min(2_400, Math.max(0, (samples.length - start) / 4));
        start += warmup;
        int length = samples.length - start;
        assertThat(length).isGreaterThan(SAMPLE_RATE / 4);

        long energy = 0;
        int peak = 0;
        int zeroCrossings = 0;
        short previous = samples[start];
        for (int i = 0; i < length; i++) {
            short sample = samples[start + i];
            energy += (long) sample * sample;
            peak = Math.max(peak, Math.abs((int) sample));
            if (i > 0 && ((previous < 0 && sample >= 0) || (previous >= 0 && sample < 0))) {
                zeroCrossings++;
            }
            previous = sample;
        }
        double rms = Math.sqrt(energy / (double) length);
        assertThat(rms).as("received audio RMS").isGreaterThan(1_000.0);
        assertThat(peak).as("received audio peak").isGreaterThan(2_500);

        double durationSeconds = length / (double) SAMPLE_RATE;
        double estimatedFrequency = zeroCrossings / 2.0 / durationSeconds;
        assertThat(estimatedFrequency)
                .as("zero-crossing frequency estimate")
                .isBetween(350.0, 530.0);

        double tonePower = goertzelPower(samples, start, length, TONE_HZ);
        double offToneMax = Math.max(
                Math.max(goertzelPower(samples, start, length, 220.0),
                        goertzelPower(samples, start, length, 660.0)),
                Math.max(goertzelPower(samples, start, length, 880.0),
                        goertzelPower(samples, start, length, 1_500.0)));
        assertThat(tonePower)
                .as("440 Hz DFT energy dominates off-tone frequencies")
                .isGreaterThan(offToneMax * 3.0);
    }

    private static double goertzelPower(short[] samples, int offset, int length, double frequency) {
        double re = 0.0;
        double im = 0.0;
        for (int i = 0; i < length; i++) {
            double window = 0.5 - 0.5 * Math.cos(2.0 * Math.PI * i / Math.max(1, length - 1));
            double angle = 2.0 * Math.PI * frequency * i / SAMPLE_RATE;
            double value = samples[offset + i] * window;
            re += value * Math.cos(angle);
            im -= value * Math.sin(angle);
        }
        return re * re + im * im;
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
        return AudioLiveServerIT.class.getClassLoader()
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
