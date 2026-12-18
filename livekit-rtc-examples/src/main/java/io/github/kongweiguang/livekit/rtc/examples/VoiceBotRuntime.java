/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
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
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Native room, bounded media workers, and lifecycle for {@link VoiceBotDemo}. */
final class VoiceBotRuntime implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(VoiceBotRuntime.class);
    private final VoiceBotDemo.DemoOptions options;
    private final VoiceBotDemo.TurnProcessor processor;
    private final Room room;
    private final AudioSource source;
    private final Object trackLock = new Object();
    private final Object turnLock = new Object();
    private final Object lifecycleLock = new Object();
    private final Set<TrackWorker> workers = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicLong completedTurns = new AtomicLong();
    private final CompletableFuture<Void> terminated = new CompletableFuture<>();

    private volatile VoiceBotDemo.BotState state = VoiceBotDemo.BotState.IDLE;
    private volatile String activeSpeaker = "";
    private volatile TrackWorker activeWorker;
    private volatile boolean closed;
    /** Strong reference keeps the source-backed track reachable while run() blocks. */
    private LocalAudioTrack localTrack;

    VoiceBotRuntime(VoiceBotDemo.DemoOptions options, VoiceBotDemo.TurnProcessor processor) {
        this.options = Objects.requireNonNull(options, "options");
        this.processor = Objects.requireNonNull(processor, "processor");
        Room createdRoom = new Room();
        AudioSource createdSource;
        try {
            createdSource = new AudioSource(VoiceBotDemo.SAMPLE_RATE, 1);
        } catch (Throwable t) {
            createdRoom.close();
            throw t;
        }
        this.room = createdRoom;
        this.source = createdSource;
    }

    /** Connects once, then blocks until disconnect, failure, or Ctrl+C. */
    void run() throws Exception {
        room.addListener(new RoomListener() {
            @Override
            public void onTrackSubscribed(
                    Room r,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant participant) {
                if (track instanceof RemoteAudioTrack audioTrack) {
                    replaceTrack(audioTrack, publication, participant);
                }
            }

            @Override
            public void onTrackUnsubscribed(
                    Room r,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant participant) {
                removeTrack(track);
            }

            @Override
            public void onParticipantDisconnected(Room r, RemoteParticipant participant) {
                removeParticipant(participant.identity());
            }

            @Override
            public void onDisconnected(Room r, DisconnectReason reason) {
                synchronized (trackLock) {
                    if (!closed) {
                        running.set(false);
                        state = VoiceBotDemo.BotState.CLOSED;
                        activeSpeaker = "";
                        activeWorker = null;
                        terminated.complete(null);
                    }
                }
                if (!closed) {
                    System.out.println("Disconnected: " + reason);
                }
            }
        });

        room.connect(options.url(), options.token()).get(15, TimeUnit.SECONDS);
        System.out.println("Connected as " + options.identity() + " in room " + options.room());
        room.localParticipant()
                .registerRpcMethodSync(VoiceBotDemo.STATUS_RPC, data -> statusJson());
        localTrack = LocalAudioTrack.createAudioTrack("voice-bot", source);
        room.localParticipant().publishTrack(localTrack).get(15, TimeUnit.SECONDS);
        System.out.println("Track published; listening for speech");
        System.out.println("Events: " + VoiceBotDemo.EVENT_TOPIC
                + " | RPC: " + VoiceBotDemo.STATUS_RPC);
        terminated.get();
    }

    /** Replaces ownership by track identity so stale events cannot close a new stream. */
    private void replaceTrack(
            RemoteAudioTrack track,
            RemoteTrackPublication publication,
            RemoteParticipant participant) {
        if (!running.get() || closed) {
            return;
        }
        AudioStream stream;
        try {
            stream = AudioStream.fromTrack(track, AudioStream.Options.builder()
                    .sampleRate(VoiceBotDemo.SAMPLE_RATE)
                    .numChannels(1)
                    .frameSizeMs(20)
                    .capacity(64)
                    .build());
        } catch (Throwable t) {
            fail(null, t);
            return;
        }

        TrackWorker replacement = new TrackWorker(
                track, participant.identity(), stream,
                new SpeechTurnDetector(VoiceBotDemo.RMS_THRESHOLD));
        TrackWorker previous;
        synchronized (trackLock) {
            if (!running.get() || closed) {
                stream.close();
                return;
            }
            previous = activeWorker;
            activeWorker = replacement;
            activeSpeaker = "";
            state = VoiceBotDemo.BotState.IDLE;
            workers.add(replacement);
        }
        if (previous != null) {
            previous.cancel();
        }
        if (!replacement.start()) {
            workers.remove(replacement);
            replacement.cancel();
            return;
        }
        if (running.get() && !closed) {
            System.out.println("Listening to " + participant.identity()
                    + " (track " + publication.sid() + ")");
        }
    }

    /** Only the current track object may release its own ownership. */
    private void removeTrack(RemoteTrack track) {
        TrackWorker removed = null;
        boolean announce = false;
        synchronized (trackLock) {
            if (activeWorker != null && activeWorker.track == track) {
                removed = activeWorker;
                activeWorker = null;
                announce = running.get() && !closed;
                if (announce) {
                    activeSpeaker = "";
                    state = VoiceBotDemo.BotState.IDLE;
                }
            }
        }
        if (removed != null) {
            removed.cancel();
            if (announce) {
                System.out.println("Remote audio unsubscribed; ready for a replacement track");
            }
        }
    }

    private void removeParticipant(String identity) {
        TrackWorker removed = null;
        synchronized (trackLock) {
            if (activeWorker != null && activeWorker.speaker.equals(identity)) {
                removed = activeWorker;
                activeWorker = null;
                if (running.get() && !closed) {
                    activeSpeaker = "";
                    state = VoiceBotDemo.BotState.IDLE;
                }
            }
        }
        if (removed != null) {
            removed.cancel();
        }
    }

    private boolean isActive(TrackWorker worker) {
        synchronized (trackLock) {
            return running.get() && !closed && activeWorker == worker && !worker.cancelled;
        }
    }

    private void changeState(TrackWorker worker, VoiceBotDemo.BotState newState, String speaker) {
        synchronized (trackLock) {
            if (activeWorker == worker && running.get() && !closed) {
                state = newState;
                activeSpeaker = speaker;
            }
        }
    }

    private void retire(TrackWorker worker) {
        boolean announce = false;
        synchronized (trackLock) {
            if (activeWorker == worker) {
                activeWorker = null;
                announce = running.get() && !closed;
                if (announce) {
                    activeSpeaker = "";
                    state = VoiceBotDemo.BotState.IDLE;
                }
            }
        }
        if (announce) {
            System.out.println("Audio track ended; waiting for a replacement track");
        }
    }

    /** Sends events best-effort while allowing media/processor failures to stop fast. */
    private void handleTurn(TrackWorker worker, SpeechTurnDetector.SpeechTurn detected)
            throws Exception {
        VoiceBotDemo.Turn turn = new VoiceBotDemo.Turn(
                worker.speaker, detected.audio(), detected.speechDuration());
        synchronized (turnLock) {
            if (!isActive(worker)) {
                return;
            }
            String event = VoiceBotDemo.eventText(turn);
            System.out.println(event);
            try {
                room.localParticipant().sendText(event, VoiceBotDemo.EVENT_TOPIC)
                        .get(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                LOGGER.warn("Failed to publish bot event", e);
            }

            if (!isActive(worker)) {
                return;
            }
            VoiceBotDemo.TurnResponse response = processor.process(turn);
            Objects.requireNonNull(response, "processor response");
            if (!isActive(worker)) {
                return;
            }
            if (response.audio().samplesPerChannel() > 0) {
                changeState(worker, VoiceBotDemo.BotState.SPEAKING, worker.speaker);
                worker.frames.clear();
                System.out.println(String.format(Locale.ROOT, "Playing response (%.2fs)",
                        response.audio().durationSeconds()));
                VoiceBotPlayback.play(source, response.audio(),
                        () -> isActive(worker), worker.frames::clear);
            }
            if (!isActive(worker)) {
                return;
            }
            completedTurns.incrementAndGet();
            worker.detector.reset();
            worker.frames.clear();
            changeState(worker, VoiceBotDemo.BotState.IDLE, "");
            System.out.println("Ready for the next turn");
        }
    }

    /** Atomically rejects stale-worker failures after a track replacement wins. */
    private void fail(TrackWorker worker, Throwable error) {
        synchronized (trackLock) {
            if (closed || !running.get()
                    || (worker != null && (activeWorker != worker || worker.cancelled))) {
                return;
            }
            running.set(false);
            terminated.completeExceptionally(error);
        }
    }

    private String statusJson() {
        synchronized (trackLock) {
            return VoiceBotDemo.statusJson(state, activeSpeaker, completedTurns.get());
        }
    }

    /** Closes streams and workers before room/source and process-wide native shutdown. */
    @Override
    public void close() {
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            synchronized (trackLock) {
                closed = true;
                running.set(false);
                state = VoiceBotDemo.BotState.CLOSED;
                activeSpeaker = "";
                activeWorker = null;
            }
            for (TrackWorker worker : workers) {
                worker.cancel();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            try {
                for (TrackWorker worker : workers) {
                    worker.awaitStopped(deadline);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            room.close();
            source.close();
            terminated.complete(null);
        }
    }

    private final class TrackWorker {
        private final RemoteAudioTrack track;
        private final String speaker;
        private final AudioStream stream;
        private final SpeechTurnDetector detector;
        private final ArrayBlockingQueue<AudioFrame> frames = new ArrayBlockingQueue<>(64);
        private final AtomicBoolean dropLogged = new AtomicBoolean();
        private final AtomicInteger liveThreads = new AtomicInteger(2);

        private volatile boolean cancelled;
        private volatile boolean captureEnded;
        private volatile Thread captureThread;
        private volatile Thread processThread;

        private TrackWorker(
                RemoteAudioTrack track,
                String speaker,
                AudioStream stream,
                SpeechTurnDetector detector) {
            this.track = track;
            this.speaker = speaker;
            this.stream = stream;
            this.detector = detector;
        }

        /** Starts a bounded capture lane and a sequential turn/playback lane. */
        private boolean start() {
            if (!isActive(this)) {
                return false;
            }
            processThread = Thread.ofVirtual()
                    .name("voice-bot-turn-" + speaker)
                    .unstarted(this::runProcess);
            captureThread = Thread.ofVirtual()
                    .name("voice-bot-capture-" + speaker)
                    .unstarted(this::runCapture);
            try {
                processThread.start();
                captureThread.start();
                return true;
            } catch (Throwable t) {
                fail(this, t);
                cancel();
                return false;
            }
        }

        /** Polls before checking EOS so queued tail frames and terminal errors survive. */
        private void runCapture() {
            try {
                while (isActive(this)) {
                    Optional<AudioFrameEvent> event = stream.pollFrame(Duration.ofMillis(100));
                    if (event.isPresent()) {
                        if (state == VoiceBotDemo.BotState.SPEAKING) {
                            continue;
                        }
                        if (!frames.offer(event.get().frame(), 100, TimeUnit.MILLISECONDS)
                                && options.verbose() && dropLogged.compareAndSet(false, true)) {
                            System.out.println("Verbose: processor busy; dropping incoming audio");
                        }
                    } else if (stream.isEnded()) {
                        break;
                    }
                }
            } catch (Throwable t) {
                if (isActive(this) && !cancelled) {
                    fail(this, t);
                }
            } finally {
                captureEnded = true;
                stream.close();
                threadExited(this);
            }
        }

        /** Serializes detection, processing, and playback while capture remains bounded. */
        private void runProcess() {
            try {
                while (isActive(this)) {
                    AudioFrame frame = frames.poll(100, TimeUnit.MILLISECONDS);
                    if (frame == null) {
                        if (captureEnded && frames.isEmpty()) {
                            break;
                        }
                        continue;
                    }
                    if (state == VoiceBotDemo.BotState.SPEAKING) {
                        continue;
                    }
                    SpeechTurnDetector.Detection detection = detector.accept(frame);
                    if (detection.speechStarted()) {
                        changeState(this, VoiceBotDemo.BotState.LISTENING, speaker);
                        System.out.println("Speech started from " + speaker);
                    }
                    if (detection.completedTurn().isPresent()) {
                        handleTurn(this, detection.completedTurn().get());
                    }
                }
            } catch (Throwable t) {
                if (isActive(this) && !cancelled) {
                    fail(this, t);
                }
            } finally {
                captureEnded = true;
                stream.close();
                frames.clear();
                Thread capture = captureThread;
                if (capture != null && capture != Thread.currentThread()) {
                    capture.interrupt();
                }
                retire(this);
                threadExited(this);
            }
        }

        /** Cancellation is idempotent and safe before either virtual thread starts. */
        private void cancel() {
            cancelled = true;
            captureEnded = true;
            stream.close();
            frames.clear();
            interrupt(captureThread);
            interrupt(processThread);
        }

        private void awaitStopped(long deadlineNanos) throws InterruptedException {
            joinUntil(captureThread, deadlineNanos);
            joinUntil(processThread, deadlineNanos);
        }

        private void threadExited(TrackWorker worker) {
            // Count actual lane exits rather than isAlive(), which remains true
            // for the current thread inside its own finally block.
            if (liveThreads.decrementAndGet() == 0) {
                workers.remove(worker);
            }
        }
    }

    private static void interrupt(Thread thread) {
        if (thread != null && thread != Thread.currentThread()) {
            thread.interrupt();
        }
    }

    private static void joinUntil(Thread thread, long deadlineNanos) throws InterruptedException {
        long remaining = deadlineNanos - System.nanoTime();
        if (thread != null && thread != Thread.currentThread() && remaining > 0L) {
            thread.join(Duration.ofNanos(remaining));
        }
    }
}

