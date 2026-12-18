/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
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
import java.time.Duration;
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
 *
 * <p>Two-process / self-loop invocation examples:
 * <pre>{@code
 * # Terminal 1 (self-loop room with two participants in one room):
 * java -cp <classpath> io.github.kongweiguang.livekit.rtc.examples.AudioEchoDemo \
 *   --room echo-demo --identity alice --duration 10 --output alice.wav
 * # Terminal 2:
 * java -cp <classpath> io.github.kongweiguang.livekit.rtc.examples.AudioEchoDemo \
 *   --room echo-demo --identity bob --duration 10 --output bob.wav
 * }</pre>
 */
public final class AudioEchoDemo {

    private static final Logger LOGGER = LoggerFactory.getLogger(AudioEchoDemo.class);
    private static final int SAMPLE_RATE = 48_000;
    private static final int NUM_CHANNELS = 1;
    private static final double TONE_HZ = 440.0;
    private static final double AMPLITUDE = 0.3;
    private static final int FRAME_SAMPLES = SAMPLE_RATE / 50; // 20 ms
    private static final long FRAME_NANOS = 20_000_000L;
    /** At the requested 20 ms frame size this bounds recording to 60 seconds. */
    static final int MAX_RECORDED_FRAMES = 3_000;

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
        AudioSource source;
        try {
            source = new AudioSource(SAMPLE_RATE, NUM_CHANNELS);
        } catch (RuntimeException | Error e) {
            room.close();
            LiveKitRtc.shutdown();
            throw e;
        }

        List<AudioFrame> receivedFrames = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicBoolean recordingCapLogged = new AtomicBoolean();
        AtomicReference<RemoteCapture> activeCapture = new AtomicReference<>();
        Object captureLock = new Object();
        AtomicReference<Thread> publisherThread = new AtomicReference<>();
        AtomicReference<Throwable> workerFailure = new AtomicReference<>();

        room.addListener(new RoomListener() {
            @Override
            public void onTrackSubscribed(
                    Room r,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant participant) {
                if (track instanceof RemoteAudioTrack audioTrack && running.get()) {
                    startCapture(audioTrack, publication, participant, activeCapture, captureLock,
                            receivedFrames, running, recordingCapLogged, workerFailure);
                }
            }

            @Override
            public void onTrackUnsubscribed(
                    Room r,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant participant) {
                stopCapture(track, activeCapture, captureLock);
            }

            @Override
            public void onDisconnected(Room r, DisconnectReason reason) {
                synchronized (captureLock) {
                    if (running.compareAndSet(true, false)) {
                        LOGGER.info("Disconnected from room: {}", reason);
                    }
                }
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
                    () -> publishTone(source, options.durationSeconds(), running, workerFailure),
                    "audio-echo-publisher");
            publisher.setDaemon(true);
            publisherThread.set(publisher);
            publisher.start();

            long durationNanos = TimeUnit.MILLISECONDS.toNanos(
                    (long) (options.durationSeconds() * 1000.0));
            long deadline = System.nanoTime() + durationNanos;
            while (running.get() && System.nanoTime() < deadline) {
                throwIfWorkerFailed(workerFailure);
                long remaining = deadline - System.nanoTime();
                if (remaining > 0) {
                    LockSupport.parkNanos(Math.min(remaining,
                            TimeUnit.MILLISECONDS.toNanos(50)));
                }
            }
            throwIfWorkerFailed(workerFailure);
        } finally {
            // Cancellation closes the stream to wake pollFrame and interrupts
            // pacing/capture waits; a shared deadline bounds all cleanup joins.
            RemoteCapture capture;
            synchronized (captureLock) {
                running.set(false);
                capture = activeCapture.getAndSet(null);
            }
            if (capture != null) {
                capture.cancel();
            }
            Thread publisher = publisherThread.get();
            if (publisher != null) {
                publisher.interrupt();
            }
            long cleanupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            try {
                if (capture != null) {
                    joinUntil(capture.thread, cleanupDeadline);
                }
                joinUntil(publisher, cleanupDeadline);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            room.close();
            source.close();
            LiveKitRtc.shutdown();
        }

        throwIfWorkerFailed(workerFailure);
        if (receivedFrames.isEmpty()) {
            LOGGER.warn("No remote audio frames were received; no WAV written");
            return;
        }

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

    /** Replaces the old owner before starting the new stream; stale workers cannot clear it. */
    private static void startCapture(
            RemoteAudioTrack track,
            RemoteTrackPublication publication,
            RemoteParticipant participant,
            AtomicReference<RemoteCapture> activeCapture,
            Object captureLock,
            List<AudioFrame> receivedFrames,
            AtomicBoolean running,
            AtomicBoolean recordingCapLogged,
            AtomicReference<Throwable> workerFailure) {
        AudioStream stream;
        try {
            stream = AudioStream.fromTrack(track, AudioStream.Options.builder()
                    .sampleRate(SAMPLE_RATE)
                    .numChannels(NUM_CHANNELS)
                    .frameSizeMs(20)
                    .capacity(100)
                    .build());
        } catch (Throwable t) {
            if (running.get()) {
                workerFailure.compareAndSet(null, t);
                LOGGER.warn("Failed to open remote audio stream", t);
            }
            return;
        }

        RemoteCapture capture = new RemoteCapture(track, stream);
        synchronized (captureLock) {
            // Recheck under the same lock used by shutdown so no stream can be
            // installed after the final owner has already been drained.
            if (!running.get()) {
                stream.close();
                return;
            }
            RemoteCapture previous = activeCapture.getAndSet(capture);
            if (previous != null) {
                previous.cancel();
            }
            Thread thread = new Thread(
                    () -> collectRemote(capture, activeCapture, receivedFrames,
                            running, recordingCapLogged, workerFailure),
                    "audio-echo-collector-" + publication.sid());
            thread.setDaemon(true);
            capture.thread = thread;
            thread.start();
        }
        LOGGER.info("Subscribed to remote audio track {} from {}",
                publication.sid(), participant.identity());
    }

    /** Uses object identity so an old unsubscribe cannot release a replacement track. */
    private static void stopCapture(
            RemoteTrack track,
            AtomicReference<RemoteCapture> activeCapture,
            Object captureLock) {
        synchronized (captureLock) {
            RemoteCapture current = activeCapture.get();
            if (current != null && current.track == track
                    && activeCapture.compareAndSet(current, null)) {
                current.cancel();
            }
        }
    }

    private static void collectRemote(
            RemoteCapture capture,
            AtomicReference<RemoteCapture> activeCapture,
            List<AudioFrame> receivedFrames,
            AtomicBoolean running,
            AtomicBoolean recordingCapLogged,
            AtomicReference<Throwable> workerFailure) {
        try {
            while (running.get() && !capture.cancelled && activeCapture.get() == capture) {
                // Poll first: EOS/failure can be marked while tail frames remain queued.
                Optional<AudioFrameEvent> event = capture.stream.pollFrame(Duration.ofMillis(100));
                if (event.isPresent()) {
                    if (activeCapture.get() != capture) {
                        break;
                    }
                    recordFrame(event.get().frame(), receivedFrames, recordingCapLogged);
                } else if (capture.stream.isEnded()) {
                    break;
                }
            }
        } catch (Throwable t) {
            if (running.get() && !capture.cancelled && activeCapture.get() == capture) {
                workerFailure.compareAndSet(null, t);
                LOGGER.warn("Remote audio collection stopped", t);
            }
        } finally {
            capture.stream.close();
            activeCapture.compareAndSet(capture, null);
        }
    }

    /** Continues draining after the cap, but retains at most 60 seconds of PCM. */
    static void recordFrame(
            AudioFrame frame,
            List<AudioFrame> receivedFrames,
            AtomicBoolean recordingCapLogged) {
        synchronized (receivedFrames) {
            if (receivedFrames.size() < MAX_RECORDED_FRAMES) {
                receivedFrames.add(frame);
                return;
            }
        }
        if (recordingCapLogged.compareAndSet(false, true)) {
            LOGGER.warn("Recording cap reached ({} frames); dropping newer frames",
                    MAX_RECORDED_FRAMES);
        }
    }

    private static void publishTone(
            AudioSource source,
            double durationSeconds,
            AtomicBoolean running,
            AtomicReference<Throwable> workerFailure) {
        try {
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
                CompletableFuture<Void> captured = source.captureFrame(frame);
                captured.get(5, TimeUnit.SECONDS);
                long nextFrameNanos = startNanos + (frameIndex + 1) * FRAME_NANOS;
                long waitNanos = nextFrameNanos - System.nanoTime();
                if (waitNanos > 0) {
                    LockSupport.parkNanos(waitNanos);
                }
            }
            if (running.get()) {
                source.waitForPlayout().get(2, TimeUnit.SECONDS);
            }
        } catch (Throwable t) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (running.get()) {
                workerFailure.compareAndSet(null, t);
                LOGGER.warn("Audio publisher failed", t);
            }
        }
    }

    /** Failures are checked every 50 ms instead of being discovered at the run deadline. */
    private static void throwIfWorkerFailed(AtomicReference<Throwable> workerFailure) {
        Throwable failure = workerFailure.get();
        if (failure != null) {
            throw new IllegalStateException("Audio echo worker failed", failure);
        }
    }

    private static void joinUntil(Thread thread, long deadlineNanos) throws InterruptedException {
        long remaining = deadlineNanos - System.nanoTime();
        if (thread != null && thread != Thread.currentThread() && remaining > 0L) {
            thread.join(Duration.ofNanos(remaining));
            if (thread.isAlive()) {
                LOGGER.warn("Worker {} did not stop before the cleanup deadline", thread.getName());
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

                Two-process / self-loop example:
                  Terminal 1: AudioEchoDemo --room echo-demo --identity alice --duration 10 --output alice.wav
                  Terminal 2: AudioEchoDemo --room echo-demo --identity bob --duration 10 --output bob.wav
                """);
    }

    private static final class RemoteCapture {
        private final RemoteAudioTrack track;
        private final AudioStream stream;
        private volatile boolean cancelled;
        private volatile Thread thread;

        private RemoteCapture(RemoteAudioTrack track, AudioStream stream) {
            this.track = track;
            this.stream = stream;
        }

        /** Close wakes a blocked poll; interruption also releases pacing/join waits. */
        private void cancel() {
            cancelled = true;
            stream.close();
            Thread current = thread;
            if (current != null) {
                current.interrupt();
            }
        }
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
