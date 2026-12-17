/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * End-to-end realtime audio demo.
 *
 * <p>Connects to a LiveKit room, publishes a local audio track fed by an
 * {@link AudioSource} playing a 440 Hz sine wave, subscribes to remote audio
 * tracks through {@link AudioStream}, and writes the received PCM to a WAV
 * file.
 *
 * <p>Configuration comes from CLI flags or environment variables
 * {@code LIVEKIT_URL}, {@code LIVEKIT_API_KEY} and {@code LIVEKIT_API_SECRET}.
 * Run two instances in the same room (different {@code --identity}) to hear /
 * record the other endpoint's 440 Hz tone.
 */
public final class AudioEchoDemo {

    private static final Logger LOGGER = LoggerFactory.getLogger(AudioEchoDemo.class);
    private static final int SAMPLE_RATE = 48_000;
    private static final int NUM_CHANNELS = 1;
    private static final double TONE_HZ = 440.0;
    private static final double AMPLITUDE = 0.3;
    private static final int FRAME_SAMPLES = SAMPLE_RATE / 50; // 20 ms

    private AudioEchoDemo() {
    }

    public static void main(String[] args) throws Exception {
        DemoOptions options;
        try {
            options = DemoOptions.parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            printUsage();
            System.exit(2);
            return;
        }
        if (options.help()) {
            printUsage();
            return;
        }
        if (options.url() == null || options.apiKey() == null || options.apiSecret() == null) {
            System.err.println(
                    "Missing connection settings: set LIVEKIT_URL/LIVEKIT_API_KEY/"
                            + "LIVEKIT_API_SECRET or pass --url/--api-key/--api-secret");
            printUsage();
            System.exit(2);
            return;
        }

        String token = DevAccessToken.generate(
                options.apiKey(), options.apiSecret(), options.room(), options.identity());
        Room room = new Room();
        AudioSource source = new AudioSource(SAMPLE_RATE, NUM_CHANNELS);
        List<AudioFrame> receivedFrames = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicBoolean capturingRemote = new AtomicBoolean();
        AtomicReference<AudioStream> remoteStream = new AtomicReference<>();
        AtomicReference<Thread> collectorThread = new AtomicReference<>();

        room.addListener(new io.github.kongweiguang.livekit.rtc.RoomListener() {
            @Override
            public void onTrackSubscribed(
                    Room r,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant participant) {
                if (!(track instanceof RemoteAudioTrack audioTrack)) {
                    return;
                }
                if (!capturingRemote.compareAndSet(false, true)) {
                    return;
                }
                AudioStream stream = AudioStream.fromTrack(
                        audioTrack,
                        AudioStream.Options.builder()
                                .sampleRate(SAMPLE_RATE)
                                .numChannels(NUM_CHANNELS)
                                .build());
                remoteStream.set(stream);
                Thread thread = new Thread(() -> collectRemote(stream, receivedFrames, running),
                        "audio-echo-collector");
                thread.setDaemon(true);
                collectorThread.set(thread);
                thread.start();
                LOGGER.info("Subscribed to remote audio track {} from {}",
                        publication.sid(), participant.identity());
            }
        });

        try {
            room.connect(options.url(), token).get(15, TimeUnit.SECONDS);
            LocalAudioTrack localTrack =
                    LocalAudioTrack.createAudioTrack("sine-440", source);
            room.localParticipant()
                    .publishTrack(localTrack)
                    .get(15, TimeUnit.SECONDS);
            LOGGER.info("Connected as {} in room {}, publishing 440 Hz sine",
                    options.identity(), options.room());

            Thread publisher = new Thread(
                    () -> publishTone(source, options.durationSeconds(), running),
                    "audio-echo-publisher");
            publisher.setDaemon(true);
            publisher.start();

            long deadline = System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos((long) (options.durationSeconds() * 1000.0));
            while (System.nanoTime() < deadline) {
                long remaining = deadline - System.nanoTime();
                if (remaining > 0) {
                    LockSupport.parkNanos(Math.min(remaining,
                            TimeUnit.MILLISECONDS.toNanos(50)));
                }
            }
            running.set(false);
            AudioStream stream = remoteStream.get();
            if (stream != null) {
                stream.close();
            }
            Thread collector = collectorThread.get();
            if (collector != null) {
                collector.join(3_000);
            }
            publisher.join(3_000);

            if (receivedFrames.isEmpty()) {
                LOGGER.warn("No remote audio frames were received; no WAV written");
            } else {
                AudioFrame combined;
                synchronized (receivedFrames) {
                    combined = AudioFrame.combine(receivedFrames);
                }
                Path output = Path.of(options.output());
                combined.writeWav(output);
                LOGGER.info("Wrote {} received frame(s) ({} s) to {}",
                        receivedFrames.size(),
                        String.format("%.3f", combined.durationSeconds()),
                        output.toAbsolutePath());
            }
        } finally {
            running.set(false);
            AudioStream stream = remoteStream.get();
            if (stream != null) {
                try {
                    stream.close();
                } catch (Throwable ignored) {
                    // Best effort cleanup.
                }
            }
            source.close();
            room.close();
            LiveKitRtc.shutdown();
        }
    }

    private static void publishTone(AudioSource source, double durationSeconds, AtomicBoolean running) {
        long totalFrames = Math.max(1, (long) Math.ceil(
                durationSeconds * SAMPLE_RATE / (double) FRAME_SAMPLES));
        long startNanos = System.nanoTime();
        long sampleIndex = 0;
        for (long frameIndex = 0; frameIndex < totalFrames && running.get(); frameIndex++) {
            short[] samples = new short[FRAME_SAMPLES];
            for (int i = 0; i < FRAME_SAMPLES; i++) {
                double t = (sampleIndex + i) / (double) SAMPLE_RATE;
                double value = AMPLITUDE * Math.sin(2.0 * Math.PI * TONE_HZ * t);
                samples[i] = (short) Math.round(value * Short.MAX_VALUE);
            }
            sampleIndex += FRAME_SAMPLES;
            AudioFrame frame = AudioFrame.fromPcm16(samples, SAMPLE_RATE, NUM_CHANNELS);
            try {
                CompletableFuture<Void> captured = source.captureFrame(frame);
                captured.get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                LOGGER.warn("Failed to capture audio frame", e);
                break;
            }
            long nextFrameNanos = startNanos + (frameIndex + 1) * 20_000_000L;
            long waitNanos = nextFrameNanos - System.nanoTime();
            if (waitNanos > 0) {
                LockSupport.parkNanos(waitNanos);
            }
        }
        try {
            source.waitForPlayout().get(2, TimeUnit.SECONDS);
        } catch (Exception e) {
            LOGGER.debug("Playout wait ended: {}", e.getMessage());
        }
    }

    private static void collectRemote(
            AudioStream stream, List<AudioFrame> receivedFrames, AtomicBoolean running) {
        try {
            while (running.get() && !stream.isEnded()) {
                Optional<AudioFrameEvent> event = stream.pollFrame(java.time.Duration.ofMillis(100));
                event.ifPresent(e -> receivedFrames.add(e.frame()));
            }
        } catch (Exception e) {
            if (running.get()) {
                LOGGER.warn("Remote audio collection stopped: {}", e.getMessage());
            }
        } finally {
            try {
                stream.close();
            } catch (Throwable ignored) {
                // Best effort cleanup.
            }
        }
    }

    private static void printUsage() {
        System.out.println("""
                Usage: AudioEchoDemo [options]

                Options:
                  --url <ws-url>            LiveKit URL (or LIVEKIT_URL)
                  --api-key <key>           API key (or LIVEKIT_API_KEY)
                  --api-secret <secret>     API secret (or LIVEKIT_API_SECRET)
                  --room <name>             Room name (default: audio-echo-demo)
                  --identity <name>         Participant identity (default: random)
                  --duration <seconds>      Run duration (default: 5)
                  --output <path>           WAV output path (default: audio-echo-<identity>.wav)
                  --help                    Show this help
                """);
    }

    private record DemoOptions(
            String url,
            String apiKey,
            String apiSecret,
            String room,
            String identity,
            double durationSeconds,
            String output,
            boolean help) {

        private static DemoOptions parse(String[] args) {
            String url = env("LIVEKIT_URL");
            String apiKey = env("LIVEKIT_API_KEY");
            String apiSecret = env("LIVEKIT_API_SECRET");
            String room = "audio-echo-demo";
            String identity = "audio-demo-" + UUID.randomUUID().toString().substring(0, 8);
            double duration = 5.0;
            String output = null;
            boolean help = false;
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--help", "-h" -> help = true;
                    case "--url" -> url = nextValue(args, ++i, arg);
                    case "--api-key" -> apiKey = nextValue(args, ++i, arg);
                    case "--api-secret" -> apiSecret = nextValue(args, ++i, arg);
                    case "--room" -> room = nextValue(args, ++i, arg);
                    case "--identity" -> identity = nextValue(args, ++i, arg);
                    case "--duration" -> duration = Double.parseDouble(nextValue(args, ++i, arg));
                    case "--output" -> output = nextValue(args, ++i, arg);
                    default -> throw new IllegalArgumentException("Unknown argument: " + arg);
                }
            }
            if (output == null || output.isBlank()) {
                output = "audio-echo-" + identity + ".wav";
            }
            if (!(duration > 0) || !Double.isFinite(duration)) {
                throw new IllegalArgumentException("duration must be a positive number");
            }
            return new DemoOptions(
                    url, apiKey, apiSecret,
                    Objects.requireNonNullElse(room, "audio-echo-demo"),
                    Objects.requireNonNullElse(identity, "audio-demo"),
                    duration, output, help);
        }

        private static String nextValue(String[] args, int index, String flag) {
            if (index >= args.length) {
                throw new IllegalArgumentException("Missing value for " + flag);
            }
            return args[index];
        }

        private static String env(String name) {
            String value = System.getenv(name);
            return value == null || value.isBlank() ? null : value;
        }
    }
}
