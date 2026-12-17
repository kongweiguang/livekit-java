/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Release-level soak, reconnect stress and native resource accounting E2E test
 * against a live WSL {@code livekit-server --dev}.
 *
 * <p>Two real {@link Room} clients stream 48 kHz mono PCM audio, RGBA video
 * and periodic reliable data packets in both directions continuously. Unlike
 * earlier versions, media and data publishers keep streaming while
 * {@code SIGNAL_RECONNECT} is forced, and post-reconnect delivery is verified
 * after reconnection. The soak duration is configurable with
 * {@code -Dlivekit.soak.seconds=...} (default 5 seconds; extended runs such as
 * {@code -Dlivekit.soak.seconds=30} work unchanged). After teardown the test
 * audits process-wide runtime diagnostics for zero live native handles and zero
 * pending async operations.
 */
@Timeout(240)
class SoakAndReconnectLiveServerIT {

    private static final int SAMPLE_RATE = 48_000;
    private static final int NUM_CHANNELS = 1;
    private static final int VIDEO_WIDTH = 160;
    private static final int VIDEO_HEIGHT = 120;
    private static final double DEFAULT_SOAK_SECONDS = 5.0;

    @Test
    void soakReconnectAndNativeResourceAccounting() throws Exception {
        String url = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(url != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        long soakNanos = soakDurationNanos();
        String roomName = "livekit-java-soak-e2e-" + UUID.randomUUID();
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
        AudioSource audioSource = null;
        VideoSource videoSource = null;
        LocalAudioTrack localAudioTrack = null;
        LocalVideoTrack localVideoTrack = null;
        AudioStream audioStream = null;
        VideoStream videoStream = null;
        try {
            LiveKitRtc.setPanicHandler(error -> panic.compareAndSet(null, error));

            AtomicReference<AudioStream> audioStreamRef = new AtomicReference<>();
            AtomicReference<VideoStream> videoStreamRef = new AtomicReference<>();
            AtomicReference<Throwable> listenerError = new AtomicReference<>();
            CountDownLatch subscriberStreamsReady = new CountDownLatch(2);
            BlockingQueue<DataPacket> subscriberPackets = new LinkedBlockingQueue<>();
            BlockingQueue<DataPacket> publisherPackets = new LinkedBlockingQueue<>();
            BlockingQueue<DataPacket> postReconnectPackets = new LinkedBlockingQueue<>();
            AtomicInteger subscriberSoakPackets = new AtomicInteger();
            AtomicInteger publisherSoakPackets = new AtomicInteger();

            subscriber.addListener(new RoomListener() {
                @Override
                public void onTrackSubscribed(
                        Room room,
                        RemoteTrack track,
                        RemoteTrackPublication publication,
                        RemoteParticipant participant) {
                    try {
                        if (track instanceof RemoteAudioTrack audioTrack) {
                            if (audioStreamRef.compareAndSet(null, AudioStream.fromTrack(
                                    audioTrack,
                                    AudioStream.Options.builder()
                                            .sampleRate(SAMPLE_RATE)
                                            .numChannels(NUM_CHANNELS)
                                            .build()))) {
                                subscriberStreamsReady.countDown();
                            }
                        } else if (track instanceof RemoteVideoTrack videoTrack) {
                            if (videoStreamRef.compareAndSet(null, VideoStream.fromTrack(
                                    videoTrack,
                                    VideoStream.Options.builder()
                                            .format(VideoBufferType.RGBA)
                                            .build()))) {
                                subscriberStreamsReady.countDown();
                            }
                        }
                    } catch (Throwable t) {
                        listenerError.compareAndSet(null, t);
                        subscriberStreamsReady.countDown();
                    }
                }

                @Override
                public void onDataReceived(Room room, DataPacket packet) {
                    if ("post-reconnect".equals(packet.topic())) {
                        postReconnectPackets.add(packet);
                    } else {
                        if ("soak-data".equals(packet.topic())) {
                            subscriberSoakPackets.incrementAndGet();
                        }
                        subscriberPackets.add(packet);
                    }
                }
            });

            CountDownLatch reconnecting = new CountDownLatch(1);
            CountDownLatch reconnected = new CountDownLatch(1);
            List<ConnectionState> connectionStates = new CopyOnWriteArrayList<>();
            publisher.addListener(new RoomListener() {
                @Override
                public void onDataReceived(Room room, DataPacket packet) {
                    if ("soak-data".equals(packet.topic())) {
                        publisherSoakPackets.incrementAndGet();
                    }
                    publisherPackets.add(packet);
                }

                @Override
                public void onReconnecting(Room room) {
                    reconnecting.countDown();
                }

                @Override
                public void onReconnected(Room room) {
                    reconnected.countDown();
                }

                @Override
                public void onConnectionStateChanged(Room room, ConnectionState state) {
                    connectionStates.add(state);
                }
            });

            subscriber.connect(url, subscriberToken).get(20, TimeUnit.SECONDS);
            publisher.connect(url, publisherToken).get(20, TimeUnit.SECONDS);
            awaitCondition("publisher sees subscriber",
                    () -> publisher.remoteParticipants().containsKey("subscriber"));
            awaitCondition("subscriber sees publisher",
                    () -> subscriber.remoteParticipants().containsKey("publisher"));

            audioSource = new AudioSource(SAMPLE_RATE, NUM_CHANNELS, 2_000);
            localAudioTrack = LocalAudioTrack.createAudioTrack("soak-audio", audioSource);
            LocalTrackPublication audioPublication = publisher.localParticipant()
                    .publishTrack(localAudioTrack)
                    .get(20, TimeUnit.SECONDS);

            videoSource = new VideoSource(VIDEO_WIDTH, VIDEO_HEIGHT);
            localVideoTrack = LocalVideoTrack.createVideoTrack("soak-video", videoSource);
            LocalTrackPublication videoPublication = publisher.localParticipant()
                    .publishTrack(
                            localVideoTrack,
                            TrackPublishOptions.builder()
                                    .source(TrackSource.CAMERA)
                                    .videoCodec(VideoCodec.VP8)
                                    .simulcast(false)
                                    .build())
                    .get(20, TimeUnit.SECONDS);

            assertThat(subscriberStreamsReady.await(20, TimeUnit.SECONDS)).isTrue();
            if (listenerError.get() != null) {
                throw new AssertionError(
                        "Subscriber failed to open media streams", listenerError.get());
            }
            audioStream = Objects.requireNonNull(audioStreamRef.get(), "subscriber audio stream");
            videoStream = Objects.requireNonNull(videoStreamRef.get(), "subscriber video stream");
            audioPublication.waitForSubscription().get(20, TimeUnit.SECONDS);
            videoPublication.waitForSubscription().get(20, TimeUnit.SECONDS);

            // ----------------------------------------------------------
            // 1. Active media + data soak across SIGNAL_RECONNECT
            // ----------------------------------------------------------
            AtomicInteger audioFramesReceived = new AtomicInteger();
            AtomicInteger videoFramesReceived = new AtomicInteger();
            AtomicLong lastAudioFrameNanos = new AtomicLong();
            AtomicLong lastVideoFrameNanos = new AtomicLong();
            AtomicReference<Throwable> collectorError = new AtomicReference<>();
            AtomicBoolean stopCollecting = new AtomicBoolean();
            AtomicBoolean stopPublishing = new AtomicBoolean();
            AtomicBoolean reconnectWindow = new AtomicBoolean();
            AtomicInteger transientDataRetries = new AtomicInteger();

            AudioStream subscriberAudio = audioStream;
            VideoStream subscriberVideo = videoStream;
            Thread audioCollector = new Thread(() -> {
                try {
                    while (!stopCollecting.get()) {
                        Optional<AudioFrameEvent> event =
                                subscriberAudio.pollFrame(Duration.ofMillis(100));
                        if (subscriberAudio.isEnded() && !stopCollecting.get()) {
                            throw new AssertionError("Audio stream ended before soak stop");
                        }
                        if (event.isPresent()) {
                            AudioFrame frame = event.get().frame();
                            if (frame.sampleRate() != SAMPLE_RATE
                                    || frame.numChannels() != NUM_CHANNELS
                                    || frame.samplesPerChannel() <= 0) {
                                throw new AssertionError("Unexpected audio frame geometry: "
                                        + frame.sampleRate() + "Hz/" + frame.numChannels()
                                        + "ch/" + frame.samplesPerChannel() + " samples");
                            }
                            audioFramesReceived.incrementAndGet();
                            lastAudioFrameNanos.set(System.nanoTime());
                        }
                    }
                } catch (Throwable t) {
                    collectorError.compareAndSet(null, t);
                }
            }, "soak-audio-collector");

            Thread videoCollector = new Thread(() -> {
                try {
                    while (!stopCollecting.get()) {
                        Optional<VideoFrameEvent> event =
                                subscriberVideo.pollFrame(Duration.ofMillis(100));
                        if (subscriberVideo.isEnded() && !stopCollecting.get()) {
                            throw new AssertionError("Video stream ended before soak stop");
                        }
                        if (event.isPresent()) {
                            VideoFrame frame = event.get().frame();
                            if (frame.width() <= 0 || frame.height() <= 0
                                    || frame.data().length == 0) {
                                throw new AssertionError("Unexpected video frame geometry: "
                                        + frame.width() + "x" + frame.height());
                            }
                            videoFramesReceived.incrementAndGet();
                            lastVideoFrameNanos.set(System.nanoTime());
                        }
                    }
                } catch (Throwable t) {
                    collectorError.compareAndSet(null, t);
                }
            }, "soak-video-collector");

            AtomicReference<Throwable> senderError = new AtomicReference<>();
            byte[] greenRgba = solidRgba(VIDEO_WIDTH, VIDEO_HEIGHT, 0, 255, 0, 255);
            VideoFrame greenFrame =
                    new VideoFrame(VIDEO_WIDTH, VIDEO_HEIGHT, VideoBufferType.RGBA, greenRgba);
            AudioSource publisherAudioSource = audioSource;
            VideoSource publisherVideoSource = videoSource;

            Thread audioPublisher = new Thread(() -> {
                try {
                    publishSineContinuous(
                            publisherAudioSource, stopPublishing, senderError);
                } catch (Throwable t) {
                    senderError.compareAndSet(null, t);
                }
            }, "soak-audio-publisher");

            Thread videoPublisher = new Thread(() -> {
                try {
                    long frameIndex = 0L;
                    long intervalNanos = 100_000_000L; // 10 fps
                    while (!stopPublishing.get()) {
                        long elapsed = Math.max(0L, (frameIndex * intervalNanos) / 1_000L);
                        publisherVideoSource.captureFrame(
                                greenFrame,
                                Math.max(1L, elapsed),
                                VideoRotation.ROTATION_0);
                        frameIndex++;
                        sleepUntil(System.nanoTime() + intervalNanos);
                    }
                } catch (Throwable t) {
                    senderError.compareAndSet(null, t);
                }
            }, "soak-video-publisher");

            Thread publisherDataThread = dataPublishThread(
                    publisher, "subscriber", "pub", "soak-data",
                    stopPublishing, reconnectWindow, transientDataRetries, senderError);
            Thread subscriberDataThread = dataPublishThread(
                    subscriber, "publisher", "sub", "soak-data",
                    stopPublishing, reconnectWindow, transientDataRetries, senderError);

            long soakStartNanos = System.nanoTime();
            audioCollector.start();
            videoCollector.start();
            audioPublisher.start();
            videoPublisher.start();
            publisherDataThread.start();
            subscriberDataThread.start();

            long preReconnectNanos = Math.min(
                    TimeUnit.SECONDS.toNanos(1),
                    Math.max(TimeUnit.MILLISECONDS.toNanos(200), soakNanos / 4));
            sleepUntil(soakStartNanos + preReconnectNanos);
            System.gc();
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            System.gc();

            // Trigger reconnect while every publisher/collector is still active.
            reconnectWindow.set(true);
            publisher.simulateScenario(SimulateScenarioKind.SIGNAL_RECONNECT);
            assertThat(reconnecting.await(30, TimeUnit.SECONDS))
                    .as("publisher onReconnecting event")
                    .isTrue();
            assertThat(reconnected.await(30, TimeUnit.SECONDS))
                    .as("publisher onReconnected event")
                    .isTrue();
            awaitCondition("publisher reconnected", publisher::isConnected);
            awaitCondition("publisher state CONNECTED after reconnect",
                    () -> publisher.connectionState() == ConnectionState.CONNECTED);
            long reconnectCompletedNanos = System.nanoTime();
            assertThat(connectionStates)
                    .as("connection state transitions around reconnect")
                    .contains(ConnectionState.RECONNECTING, ConnectionState.CONNECTED);

            int audioAtReconnect = audioFramesReceived.get();
            int videoAtReconnect = videoFramesReceived.get();
            int subscriberSoakAtReconnect = subscriberSoakPackets.get();
            int publisherSoakAtReconnect = publisherSoakPackets.get();

            byte[] postReconnectPayload =
                    "post-reconnect-packet".getBytes(StandardCharsets.UTF_8);
            publisher.localParticipant()
                    .publishData(
                            postReconnectPayload,
                            DataPublishOptions.builder()
                                    .kind(DataPacketKind.RELIABLE)
                                    .destinationIdentities(List.of("subscriber"))
                                    .topic("post-reconnect")
                                    .build())
                    .get(20, TimeUnit.SECONDS);

            // Absorb callbacks still in flight from the reconnect transition,
            // then treat later failures as real errors.
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(500));
            reconnectWindow.set(false);

            long endNanos = Math.max(
                    soakStartNanos + soakNanos,
                    reconnectCompletedNanos + TimeUnit.MILLISECONDS.toNanos(1_000));
            sleepUntil(endNanos);
            System.gc();

            stopPublishing.set(true);
            audioPublisher.join(15_000);
            videoPublisher.join(15_000);
            publisherDataThread.join(15_000);
            subscriberDataThread.join(15_000);
            assertThat(audioPublisher.isAlive()).isFalse();
            assertThat(videoPublisher.isAlive()).isFalse();
            assertThat(publisherDataThread.isAlive()).isFalse();
            assertThat(subscriberDataThread.isAlive()).isFalse();
            if (senderError.get() != null) {
                throw new AssertionError("Soak sender failed", senderError.get());
            }

            lockSupportPark(300);
            stopCollecting.set(true);
            audioCollector.join(10_000);
            videoCollector.join(10_000);
            assertThat(audioCollector.isAlive()).isFalse();
            assertThat(videoCollector.isAlive()).isFalse();
            if (collectorError.get() != null) {
                throw new AssertionError("Soak collector failed", collectorError.get());
            }

            List<DataPacket> subscriberData = drainPackets(subscriberPackets);
            List<DataPacket> publisherData = drainPackets(publisherPackets);
            int audioFrames = audioFramesReceived.get();
            int videoFrames = videoFramesReceived.get();
            assertThat(audioFrames).as("received audio frames during soak").isGreaterThan(20);
            assertThat(videoFrames).as("received video frames during soak").isGreaterThan(5);
            assertThat(subscriberData).as("publisher->subscriber reliable data packets")
                    .hasSizeGreaterThan(5)
                    .allSatisfy(packet -> {
                        assertThat(packet.kind()).isEqualTo(DataPacketKind.RELIABLE);
                        assertThat(packet.topic()).isEqualTo("soak-data");
                        assertThat(packet.data()).isNotEmpty();
                    });
            assertThat(publisherData).as("subscriber->publisher reliable data packets")
                    .hasSizeGreaterThan(5)
                    .allSatisfy(packet -> {
                        assertThat(packet.kind()).isEqualTo(DataPacketKind.RELIABLE);
                        assertThat(packet.topic()).isEqualTo("soak-data");
                        assertThat(packet.data()).isNotEmpty();
                    });

            // Continuous delivery AFTER reconnect for every active media kind.
            assertThat(lastAudioFrameNanos.get())
                    .as("audio received continuously after reconnect")
                    .isGreaterThan(reconnectCompletedNanos);
            assertThat(lastVideoFrameNanos.get())
                    .as("video received continuously after reconnect")
                    .isGreaterThan(reconnectCompletedNanos);
            assertThat(audioFrames).as("audio frames after reconnect")
                    .isGreaterThan(audioAtReconnect);
            assertThat(videoFrames).as("video frames after reconnect")
                    .isGreaterThan(videoAtReconnect);
            assertThat(subscriberSoakPackets.get()).as("publisher->subscriber data after reconnect")
                    .isGreaterThan(subscriberSoakAtReconnect);
            assertThat(publisherSoakPackets.get()).as("subscriber->publisher data after reconnect")
                    .isGreaterThan(publisherSoakAtReconnect);

            DataPacket postReconnectPacket = awaitPacket(
                    postReconnectPackets, "post-reconnect", postReconnectPayload, 20_000);
            assertThat(postReconnectPacket).as("post-reconnect data packet delivered").isNotNull();
            assertThat(postReconnectPacket.kind()).isEqualTo(DataPacketKind.RELIABLE);
            assertThat(postReconnectPacket.participant()).isNotNull();
            assertThat(postReconnectPacket.participant().identity()).isEqualTo("publisher");

            // ----------------------------------------------------------
            // 2. Teardown + explicit native handle / pending operation accounting
            // ----------------------------------------------------------
            audioStream.close();
            audioStream = null;
            videoStream.close();
            videoStream = null;
            audioSource.close();
            audioSource = null;
            videoSource.close();
            videoSource = null;
            DomainInternals.closeTrackHandle(localAudioTrack);
            localAudioTrack = null;
            DomainInternals.closeTrackHandle(localVideoTrack);
            localVideoTrack = null;

            publisher.disconnect().get(20, TimeUnit.SECONDS);
            subscriber.disconnect().get(20, TimeUnit.SECONDS);
            awaitCondition("publisher disconnected", () -> !publisher.isConnected());
            awaitCondition("subscriber disconnected", () -> !subscriber.isConnected());
            publisher.close();
            subscriber.close();

            int liveHandleCount = -1;
            int pendingOperationCount = -1;
            long auditDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < auditDeadline) {
                liveHandleCount = LiveKitRtc.liveNativeHandleCount();
                pendingOperationCount = LiveKitRtc.pendingNativeOperationCount();
                if (liveHandleCount == 0 && pendingOperationCount == 0) {
                    break;
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
            }
            assertThat(liveHandleCount)
                    .as("live native handles after closing rooms, streams and sources")
                    .isZero();
            assertThat(pendingOperationCount)
                    .as("pending async FFI operations after closing rooms")
                    .isZero();
        } finally {
            if (audioStream != null) {
                closeQuietly(audioStream);
            }
            if (videoStream != null) {
                closeQuietly(videoStream);
            }
            if (audioSource != null) {
                closeQuietly(audioSource);
            }
            if (videoSource != null) {
                closeQuietly(videoSource);
            }
            if (localAudioTrack != null) {
                try {
                    DomainInternals.closeTrackHandle(localAudioTrack);
                } catch (Throwable ignored) {
                    // Best effort cleanup.
                }
            }
            if (localVideoTrack != null) {
                try {
                    DomainInternals.closeTrackHandle(localVideoTrack);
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
        assertThat(uncaught.get()).as("uncaught exceptions during soak/reconnect E2E").isNull();
        assertThat(panic.get()).as("native panic during soak/reconnect E2E").isNull();
    }

    private static long soakDurationNanos() {
        String configured = System.getProperty("livekit.soak.seconds");
        double seconds = DEFAULT_SOAK_SECONDS;
        if (configured != null && !configured.isBlank()) {
            try {
                seconds = Double.parseDouble(configured.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(
                        "Invalid -Dlivekit.soak.seconds value: " + configured, e);
            }
        }
        if (!Double.isFinite(seconds) || seconds <= 0.0) {
            throw new IllegalArgumentException(
                    "livekit.soak.seconds must be positive and finite: " + configured);
        }
        return Math.round(seconds * 1_000_000_000.0);
    }

    private static Thread dataPublishThread(
            Room room,
            String destinationIdentity,
            String prefix,
            String topic,
            AtomicBoolean stop,
            AtomicBoolean reconnectWindow,
            AtomicInteger transientRetries,
            AtomicReference<Throwable> error) {
        Thread thread = new Thread(() -> {
            try {
                int sequence = 0;
                while (!stop.get()) {
                    byte[] payload = (prefix + "-" + sequence).getBytes(StandardCharsets.UTF_8);
                    try {
                        room.localParticipant()
                                .publishData(
                                        payload,
                                        DataPublishOptions.builder()
                                                .kind(DataPacketKind.RELIABLE)
                                                .destinationIdentities(List.of(destinationIdentity))
                                                .topic(topic)
                                                .build())
                                .get(10, TimeUnit.SECONDS);
                        sequence++;
                    } catch (Throwable publishFailure) {
                        if (stop.get()) {
                            break;
                        }
                        if (reconnectWindow.get()) {
                            // Reconnect can reject in-flight data briefly; retry
                            // the same sequence while leaving the socket active.
                            transientRetries.incrementAndGet();
                            sleepUntil(System.nanoTime()
                                    + TimeUnit.MILLISECONDS.toNanos(50));
                            continue;
                        }
                        throw publishFailure;
                    }
                    sleepUntil(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100));
                }
            } catch (Throwable t) {
                error.compareAndSet(null, t);
            }
        }, "soak-data-" + prefix);
        return thread;
    }

    private static void publishSineContinuous(
            AudioSource source,
            AtomicBoolean stop,
            AtomicReference<Throwable> error) throws Exception {
        int frameSamples = SAMPLE_RATE / 50; // 20 ms
        long sampleIndex = 0;
        long nextFrameNanos = System.nanoTime();
        while (!stop.get()) {
            short[] pcm = new short[frameSamples];
            for (int i = 0; i < frameSamples; i++) {
                double t = (sampleIndex + i) / (double) SAMPLE_RATE;
                double value = 0.3 * Math.sin(2.0 * Math.PI * 440.0 * t);
                pcm[i] = (short) Math.round(value * Short.MAX_VALUE);
            }
            sampleIndex += frameSamples;
            source.captureFrame(AudioFrame.fromPcm16(pcm, SAMPLE_RATE, NUM_CHANNELS))
                    .get(5, TimeUnit.SECONDS);
            nextFrameNanos += 20_000_000L;
            if (nextFrameNanos < System.nanoTime() - 200_000_000L) {
                nextFrameNanos = System.nanoTime();
            }
            sleepUntil(nextFrameNanos);
        }
        try {
            source.waitForPlayout().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (!stop.get()) {
                error.compareAndSet(null, e);
            }
        }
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

    private static List<DataPacket> drainPackets(BlockingQueue<DataPacket> queue) {
        List<DataPacket> packets = new ArrayList<>();
        queue.drainTo(packets);
        return packets;
    }

    private static DataPacket awaitPacket(
            BlockingQueue<DataPacket> queue,
            String topic,
            byte[] payload,
            long timeoutMillis) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadline) {
            long remainingMillis = Math.max(
                    1L, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
            DataPacket packet = queue.poll(Math.min(200L, remainingMillis), TimeUnit.MILLISECONDS);
            if (packet == null) {
                continue;
            }
            if (topic.equals(packet.topic()) && Arrays.equals(payload, packet.data())) {
                return packet;
            }
        }
        return null;
    }

    private static void lockSupportPark(long millis) {
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(millis));
    }

    private static void sleepUntil(long targetNanos) {
        long waitNanos = targetNanos - System.nanoTime();
        if (waitNanos > 0) {
            LockSupport.parkNanos(waitNanos);
        }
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
        return SoakAndReconnectLiveServerIT.class.getClassLoader().getResource(resource) != null;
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
