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
import io.github.kongweiguang.livekit.rtc.data.DataTrackFrame;
import io.github.kongweiguang.livekit.rtc.data.DataTrackStream;
import io.github.kongweiguang.livekit.rtc.data.LocalDataTrack;
import io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProviderOptions;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.stats.RtcStats;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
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
 * Live two-client WSL {@code livekit-server --dev} end-to-end verification for
 * Phase 5B: mutual E2EE audio with shared-key/ratchet/key-index provider
 * operations, DataTrack publish/subscribe roundtrip, and real RTC statistics.
 */
@Timeout(120)
class AdvancedFeaturesLiveServerIT {

    private static final int SAMPLE_RATE = 48_000;
    private static final int NUM_CHANNELS = 1;
    private static final double TONE_HZ = 440.0;

    @Test
    void e2eeAudioDataTrackAndRtcStatsOverLiveKitServer() throws Exception {
        String url = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(url != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        String roomName = "livekit-java-phase5b-e2e-" + UUID.randomUUID();
        String publisherToken = token(apiKey, apiSecret, roomName, "publisher", "Publisher");
        String subscriberToken = token(apiKey, apiSecret, roomName, "subscriber", "Subscriber");

        byte[] sharedKey = "0123456789abcdef0123456789abcdef"
                .getBytes(StandardCharsets.US_ASCII);
        KeyProviderOptions providerOptions =
                KeyProviderOptions.builder().sharedKey(sharedKey).build();
        RoomOptions e2eeOptions = RoomOptions.builder()
                .encryption(new E2EEOptions(
                        io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType.GCM,
                        providerOptions))
                .build();

        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        Thread.UncaughtExceptionHandler previousHandler =
                Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((thread, error) ->
                uncaught.compareAndSet(null, error));

        Room publisher = new Room();
        Room subscriber = new Room();
        AudioSource source = null;
        AudioStream audioStream = null;
        LocalDataTrack localDataTrack = null;
        DataTrackStream dataStream = null;
        try {
            List<EncryptionState> e2eeStates = new CopyOnWriteArrayList<>();
            subscriber.addListener(new RoomListener() {
                @Override
                public void onE2eeStateChanged(
                        Room room, io.github.kongweiguang.livekit.rtc.participant.Participant p,
                        EncryptionState state) {
                    e2eeStates.add(state);
                }
            });

            CountDownLatch publisherConnected = new CountDownLatch(1);
            CountDownLatch subscriberConnected = new CountDownLatch(1);
            publisher.addListener(new RoomListener() {
                @Override
                public void onConnected(Room room) {
                    publisherConnected.countDown();
                }
            });
            subscriber.addListener(new RoomListener() {
                @Override
                public void onConnected(Room room) {
                    subscriberConnected.countDown();
                }
            });

            subscriber.connect(url, subscriberToken, e2eeOptions).get(20, TimeUnit.SECONDS);
            publisher.connect(url, publisherToken, e2eeOptions).get(20, TimeUnit.SECONDS);
            assertThat(subscriberConnected.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(publisherConnected.await(20, TimeUnit.SECONDS)).isTrue();
            awaitCondition("publisher sees subscriber",
                    () -> publisher.remoteParticipants().containsKey("subscriber"));
            awaitCondition("subscriber sees publisher",
                    () -> subscriber.remoteParticipants().containsKey("publisher"));

            // ----------------------------------------------------------
            // 1. E2EE manager active + key provider operations
            // ----------------------------------------------------------
            assertThat(publisher.e2eeManager().isEnabled()).isTrue();
            assertThat(subscriber.e2eeManager().isEnabled()).isTrue();
            var publisherKeys = publisher.e2eeManager().keyProvider();
            var subscriberKeys = subscriber.e2eeManager().keyProvider();
            assertThat(publisherKeys).isNotNull();
            assertThat(subscriberKeys).isNotNull();
            assertThat(publisherKeys.exportSharedKey(0)).isEqualTo(sharedKey);
            assertThat(subscriberKeys.exportSharedKey(0)).isEqualTo(sharedKey);

            byte[] updatedKey = "fedcba9876543210fedcba9876543210"
                    .getBytes(StandardCharsets.US_ASCII);
            publisherKeys.setSharedKey(updatedKey, 0);
            subscriberKeys.setSharedKey(updatedKey, 0);
            assertThat(publisherKeys.exportSharedKey(0)).isEqualTo(updatedKey);
            assertThat(subscriberKeys.exportSharedKey(0)).isEqualTo(updatedKey);

            byte[] ratcheted = publisherKeys.ratchetSharedKey(0);
            assertThat(ratcheted).isNotEmpty();
            assertThat(publisherKeys.exportSharedKey(0)).isEqualTo(ratcheted);
            subscriberKeys.setSharedKey(ratcheted, 0);
            assertThat(subscriberKeys.exportSharedKey(0)).isEqualTo(ratcheted);

            // ----------------------------------------------------------
            // 2. DataTrack publish/subscribe roundtrip
            // ----------------------------------------------------------
            AtomicReference<RemoteDataTrack> remoteDataTrack = new AtomicReference<>();
            CountDownLatch dataTrackPublished = new CountDownLatch(1);
            CountDownLatch dataTrackUnpublished = new CountDownLatch(1);
            AtomicReference<String> unpublishedSid = new AtomicReference<>();
            subscriber.addListener(new RoomListener() {
                @Override
                public void onDataTrackPublished(Room room, RemoteDataTrack track) {
                    remoteDataTrack.compareAndSet(null, track);
                    dataTrackPublished.countDown();
                }

                @Override
                public void onDataTrackUnpublished(Room room, String sid) {
                    unpublishedSid.set(sid);
                    dataTrackUnpublished.countDown();
                }
            });
            localDataTrack = publisher.localParticipant()
                    .publishDataTrack("e2e-data-track")
                    .get(20, TimeUnit.SECONDS);
            assertThat(localDataTrack.info().name()).isEqualTo("e2e-data-track");
            assertThat(localDataTrack.info().sid()).isNotBlank();
            assertThat(dataTrackPublished.await(20, TimeUnit.SECONDS)).isTrue();
            RemoteDataTrack remoteTrack = Objects.requireNonNull(remoteDataTrack.get());
            assertThat(remoteTrack.publisherIdentity()).isEqualTo("publisher");
            assertThat(remoteTrack.info().name()).isEqualTo("e2e-data-track");
            assertThat(remoteTrack.info().sid()).isEqualTo(localDataTrack.info().sid());
            dataStream = remoteTrack.subscribe();
            byte[] payload = "phase5b-data-track-frame".getBytes(StandardCharsets.UTF_8);
            Optional<DataTrackFrame> receivedFrame = Optional.empty();
            long dataDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < dataDeadline && receivedFrame.isEmpty()) {
                if (localDataTrack.isPublished()) {
                    localDataTrack.tryPush(new DataTrackFrame(payload, 42L));
                }
                receivedFrame = dataStream.pollFrame(Duration.ofMillis(200));
            }
            assertThat(receivedFrame).as("received data track frame").isPresent();
            assertThat(receivedFrame.get().payload()).isEqualTo(payload);
            assertThat(receivedFrame.get().userTimestamp()).isEqualTo(42L);
            dataStream.close();
            dataStream = null;
            localDataTrack.unpublish();
            assertThat(dataTrackUnpublished.await(20, TimeUnit.SECONDS)).isTrue();
            assertThat(unpublishedSid.get()).isEqualTo(localDataTrack.info().sid());
            localDataTrack.close();
            localDataTrack = null;

            // ----------------------------------------------------------
            // 3. E2EE audio publish/subscribe with real frames
            // ----------------------------------------------------------
            AtomicReference<AudioStream> streamRef = new AtomicReference<>();
            AtomicReference<RemoteAudioTrack> remoteAudioRef = new AtomicReference<>();
            CountDownLatch subscribedStreamReady = new CountDownLatch(1);
            subscriber.addListener(new RoomListener() {
                @Override
                public void onTrackSubscribed(
                        Room room,
                        RemoteTrack track,
                        RemoteTrackPublication publication,
                        RemoteParticipant participant) {
                    if (track instanceof RemoteAudioTrack audioTrack) {
                        remoteAudioRef.set(audioTrack);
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

            source = new AudioSource(SAMPLE_RATE, NUM_CHANNELS, 2_000);
            LocalAudioTrack localTrack =
                    LocalAudioTrack.createAudioTrack("e2ee-sine", source);
            LocalTrackPublication publication = publisher.localParticipant()
                    .publishTrack(localTrack)
                    .get(20, TimeUnit.SECONDS);
            assertThat(subscribedStreamReady.await(20, TimeUnit.SECONDS)).isTrue();
            audioStream = Objects.requireNonNull(streamRef.get());
            publication.waitForSubscription().get(20, TimeUnit.SECONDS);

            // Frame cryptors should be created for the published/subscribed track.
            awaitCondition("native frame cryptors present", () ->
                    !publisher.e2eeManager().frameCryptors().isEmpty());

            AudioSource publisherSource = source;
            AtomicReference<Throwable> publishError = new AtomicReference<>();
            Thread publisherThread = new Thread(() -> {
                try {
                    publishSine(publisherSource, 1.5);
                } catch (Throwable t) {
                    publishError.set(t);
                }
            }, "e2e-e2ee-audio-publisher");

            List<AudioFrame> received = new ArrayList<>();
            long collectStart = System.nanoTime();
            publisherThread.start();
            long collectDeadline = collectStart + TimeUnit.MILLISECONDS.toNanos(2_600);
            while (System.nanoTime() < collectDeadline) {
                Optional<AudioFrameEvent> event =
                        audioStream.pollFrame(Duration.ofMillis(100));
                if (event.isPresent()) {
                    received.add(event.get().frame());
                }
                if (!publisherThread.isAlive() && !received.isEmpty()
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
            assertThat(received).as("decrypted remote audio frames").isNotEmpty();
            AudioFrame combined = AudioFrame.combine(received);
            assertThat(combined.sampleRate()).isEqualTo(SAMPLE_RATE);
            assertThat(combined.numChannels()).isEqualTo(NUM_CHANNELS);
            verifyTone(combined);
            assertThat(e2eeStates)
                    .doesNotContain(EncryptionState.ENCRYPTION_FAILED,
                            EncryptionState.DECRYPTION_FAILED,
                            EncryptionState.INTERNAL_ERROR);

            // ----------------------------------------------------------
            // 4. Real RTC stats from Room and Track
            // ----------------------------------------------------------
            RtcStatsReport publisherReport = awaitReport(() -> publisher.getRtcStats());
            assertThat(publisherReport.publisherStats().size()
                    + publisherReport.subscriberStats().size())
                    .as("publisher room rtc stats")
                    .isPositive();
            RtcStatsReport subscriberReport = awaitReport(() -> subscriber.getRtcStats());
            assertThat(subscriberReport.publisherStats().size()
                    + subscriberReport.subscriberStats().size())
                    .as("subscriber room rtc stats")
                    .isPositive();

            List<RtcStats> localTrackStats = awaitTrackStats(localTrack::getStats);
            assertThat(localTrackStats).as("local track rtc stats").isNotEmpty();
            RemoteAudioTrack remoteAudio = Objects.requireNonNull(remoteAudioRef.get());
            List<RtcStats> remoteTrackStats = awaitTrackStats(remoteAudio::getStats);
            assertThat(remoteTrackStats).as("remote track rtc stats").isNotEmpty();

            publisher.disconnect().get(20, TimeUnit.SECONDS);
            subscriber.disconnect().get(20, TimeUnit.SECONDS);
            awaitCondition("publisher disconnected", () -> !publisher.isConnected());
            awaitCondition("subscriber disconnected", () -> !subscriber.isConnected());
        } finally {
            if (dataStream != null) {
                closeQuietly(dataStream);
            }
            if (localDataTrack != null) {
                closeQuietly(localDataTrack);
            }
            if (audioStream != null) {
                closeQuietly(audioStream);
            }
            if (source != null) {
                closeQuietly(source);
            }
            closeQuietly(publisher);
            closeQuietly(subscriber);
            LiveKitRtc.shutdown();
            Thread.setDefaultUncaughtExceptionHandler(previousHandler);
        }
        assertThat(uncaught.get()).as("uncaught exceptions in live E2E").isNull();
    }

    private static RtcStatsReport awaitReport(
            java.util.function.Supplier<CompletableFuture<RtcStatsReport>> supplier)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        RtcStatsReport last = null;
        while (System.nanoTime() < deadline) {
            last = supplier.get().get(10, TimeUnit.SECONDS);
            if (last != null && (!last.publisherStats().isEmpty()
                    || !last.subscriberStats().isEmpty())) {
                return last;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(150));
        }
        return last;
    }

    private static List<RtcStats> awaitTrackStats(
            java.util.function.Supplier<CompletableFuture<List<RtcStats>>> supplier)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        List<RtcStats> last = List.of();
        while (System.nanoTime() < deadline) {
            last = supplier.get().get(10, TimeUnit.SECONDS);
            if (last != null && !last.isEmpty()) {
                return last;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(150));
        }
        return last == null ? List.of() : last;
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

    private static void verifyTone(AudioFrame frame) {
        short[] samples = frame.pcm16();
        int start = 0;
        while (start < samples.length && Math.abs((int) samples[start]) < 200) {
            start++;
        }
        assertThat(start).as("non-silent audio present").isLessThan(samples.length);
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
                .as("decrypted dominant frequency should stay near 440 Hz")
                .isBetween(350.0, 530.0);
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Best effort cleanup.
        }
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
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
        String resource = "META-INF/livekit-ffi/" + classifier + "/" + library;
        return AdvancedFeaturesLiveServerIT.class.getClassLoader().getResource(resource) != null;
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
