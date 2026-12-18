/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.audio.AudioInternals;
import io.github.kongweiguang.livekit.rtc.internal.audio.MiniJson;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamFromParticipantRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioStreamRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioFrameBuffer;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.MediaStreamQueue;
import io.github.kongweiguang.livekit.rtc.internal.runtime.SerialExecutor;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.track.Track;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Realtime audio stream receiving decoded PCM frames from a track or from a
 * participant's audio source.
 *
 * <p>Supports both pull consumption ({@link #nextFrame()},
 * {@link #nextFrame(Duration)}, {@link #pollFrame(Duration)},
 * {@link Iterable}) and push callbacks ({@link #onFrame(Consumer)}). Native
 * frame buffers are copied to immutable {@link AudioFrame} instances and their
 * native handles are dropped immediately before enqueueing, so bounded queue
 * overflow only discards copied Java frames and never leaks native handles.
 * EOS and terminal runtime failures are preserved outside queue capacity.
 */
public final class AudioStream implements AutoCloseable, Iterable<AudioFrameEvent> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AudioStream.class);

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final MediaStreamQueue<AudioFrameEvent> queue;
    private final AutoCloseable registration;
    private final Track track;
    private final CopyOnWriteArrayList<Consumer<AudioFrameEvent>> frameListeners =
            new CopyOnWriteArrayList<>();
    private final Object pushModeLock = new Object();
    private final AtomicBoolean pullUsed = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile AutoCloseable roomResourceRegistration;
    private final FrameProcessor<AudioFrame> frameProcessor;
    private final boolean autoCloseFrameProcessor;
    private final AtomicBoolean processorClosed = new AtomicBoolean();
    private final AtomicBoolean processorContextCleared = new AtomicBoolean();
    private final SerialExecutor fallbackProcessorLane;
    private volatile AutoCloseable processorContextRegistration;

    private AudioStream(
            FfiRuntime runtime,
            FfiHandle handle,
            AutoCloseable registration,
            MediaStreamQueue<AudioFrameEvent> queue,
            Track track,
            FrameProcessor<AudioFrame> frameProcessor,
            boolean autoCloseFrameProcessor) {
        this.runtime = runtime;
        this.handle = handle;
        this.registration = registration;
        this.queue = queue;
        this.track = track;
        this.frameProcessor = frameProcessor;
        this.autoCloseFrameProcessor = autoCloseFrameProcessor;
        this.fallbackProcessorLane =
                (track == null && frameProcessor != null) ? runtime.newSerialExecutor() : null;
        queue.setPushListener(this::notifyFrameListeners);
    }

    /** Creates a stream from a track using default options. */
    public static AudioStream fromTrack(Track track) {
        return fromTrack(track, Options.defaults());
    }

    /** Creates a stream from a track with explicit options. */
    public static AudioStream fromTrack(Track track, Options options) {
        Objects.requireNonNull(track, "track");
        Options effective = options == null ? Options.defaults() : options;
        FfiRuntime runtime = AudioInternals.trackRuntime(track);
        FrameProcessor<AudioFrame> processor = effective.frameProcessor();
        boolean autoClose = effective.resolveAutoCloseFrameProcessor(false);
        StreamState state = new StreamState(runtime, effective.capacity(), processor);
        FfiRuntime.OpenedMediaStream opened = AudioInternals.withTrackHandle(
                track,
                trackHandle -> runtime.openMediaStream(
                        newTrackRequest(trackHandle, effective),
                        newStreamHandleExtractor(),
                        state::handleEvent,
                        state::handleTerminalFailure,
                        effective.capacity()));
        AudioStream stream = adopt(runtime, opened, state.queue(), track, processor, autoClose);
        if (!AudioInternals.registerTrackStream(track, stream)) {
            stream.close();
            return stream;
        }
        stream.registerRoomResource(DomainInternals.trackAttachedRoom(track));
        if (processor != null) {
            stream.bindProcessorToTrack(track);
        }
        return stream;
    }

    /** Creates a participant-source audio stream using default options. */
    public static AudioStream fromParticipant(Participant participant, TrackSource source) {
        return fromParticipant(participant, source, Options.defaults());
    }

    /** Creates a participant-source audio stream with explicit options. */
    public static AudioStream fromParticipant(
            Participant participant, TrackSource source, Options options) {
        Objects.requireNonNull(participant, "participant");
        TrackSource effectiveSource = source == null ? TrackSource.UNKNOWN : source;
        Options effective = options == null ? Options.defaults() : options;
        FfiRuntime runtime = AudioInternals.participantRuntime(participant);
        FrameProcessor<AudioFrame> processor = effective.frameProcessor();
        boolean autoClose = effective.resolveAutoCloseFrameProcessor(true);
        StreamState state = new StreamState(runtime, effective.capacity(), processor);
        FfiRuntime.OpenedMediaStream opened = AudioInternals.withParticipantHandle(
                participant,
                participantHandle -> runtime.openMediaStream(
                        newParticipantRequest(participantHandle, effectiveSource, effective),
                        response -> response.getAudioStreamFromParticipant()
                                .getStream().getHandle().getId(),
                        state::handleEvent,
                        state::handleTerminalFailure,
                        effective.capacity()));
        AudioStream stream = adopt(runtime, opened, state.queue(), null, processor, autoClose);
        stream.registerRoomResource(AudioInternals.participantRoom(participant));
        return stream;
    }

    private static AudioStream adopt(
            FfiRuntime runtime,
            FfiRuntime.OpenedMediaStream opened,
            MediaStreamQueue<AudioFrameEvent> queue,
            Track track,
            FrameProcessor<AudioFrame> processor,
            boolean autoCloseFrameProcessor) {
        FfiHandle adopted;
        try {
            adopted = runtime.adoptHandle(opened.handleId());
        } catch (RuntimeException | Error e) {
            closeQuietly(opened.registration());
            runtime.dropHandle(opened.handleId());
            throw e;
        }
        try {
            return new AudioStream(runtime, adopted, opened.registration(), queue, track,
                    processor, autoCloseFrameProcessor);
        } catch (RuntimeException | Error e) {
            closeQuietly(opened.registration());
            adopted.close();
            throw e;
        }
    }

    private static FfiRequest newTrackRequest(long trackHandle, Options options) {
        NewAudioStreamRequest.Builder builder = NewAudioStreamRequest.newBuilder()
                .setTrackHandle(trackHandle)
                .setType(AudioStreamType.AUDIO_STREAM_NATIVE)
                .setSampleRate(options.sampleRate())
                .setNumChannels(options.numChannels())
                .setQueueSizeFrames(options.capacity());
        if (options.frameSizeMs() != null) {
            builder.setFrameSizeMs(options.frameSizeMs());
        }
        NoiseCancellationOptions nc = options.noiseCancellation();
        if (nc != null) {
            builder.setAudioFilterModuleId(nc.moduleId());
            builder.setAudioFilterOptions(MiniJson.stringify(nc.options()));
        }
        return FfiRequest.newBuilder()
                .setNewAudioStream(builder.buildPartial())
                .buildPartial();
    }

    private static FfiRequest newParticipantRequest(
            long participantHandle, TrackSource source, Options options) {
        AudioStreamFromParticipantRequest.Builder builder =
                AudioStreamFromParticipantRequest.newBuilder()
                        .setParticipantHandle(participantHandle)
                        .setType(AudioStreamType.AUDIO_STREAM_NATIVE)
                        .setTrackSource(toProto(source))
                        .setSampleRate(options.sampleRate())
                        .setNumChannels(options.numChannels())
                        .setQueueSizeFrames(options.capacity());
        if (options.frameSizeMs() != null) {
            builder.setFrameSizeMs(options.frameSizeMs());
        }
        NoiseCancellationOptions nc = options.noiseCancellation();
        if (nc != null) {
            builder.setAudioFilterModuleId(nc.moduleId());
            builder.setAudioFilterOptions(MiniJson.stringify(nc.options()));
        }
        return FfiRequest.newBuilder()
                .setAudioStreamFromParticipant(builder.buildPartial())
                .buildPartial();
    }

    private static Function<FfiResponse, Long> newStreamHandleExtractor() {
        return response -> response.getNewAudioStream().getStream().getHandle().getId();
    }

    private void registerRoomResource(Room room) {
        if (room == null || closed.get()) {
            return;
        }
        try {
            AutoCloseable registrationHandle =
                    RoomInternals.stateAccess(room).registerResource(this);
            this.roomResourceRegistration = registrationHandle;
            if (closed.get()) {
                closeQuietly(roomResourceRegistration);
            }
        } catch (RuntimeException e) {
            // Room may not be connected / session already closed; the stream
            // still works independently.
            LOGGER.debug("AudioStream not registered with room resource registry: {}",
                    e.getMessage());
        }
    }

    // ------------------------------------------------------------------
    // Pull API
    // ------------------------------------------------------------------

    /** Blocks until the next frame arrives or the stream ends. */
    public Optional<AudioFrameEvent> nextFrame() {
        markPullUsed();
        try {
            return Optional.ofNullable(queue.take());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveKitException("Interrupted while waiting for audio frame", e);
        }
    }

    /**
     * Waits up to {@code timeout} for the next frame. Returns an empty optional
     * on timeout or EOS; inspect {@link #isEnded()} to distinguish.
     */
    public Optional<AudioFrameEvent> nextFrame(Duration timeout) {
        return pollFrame(timeout);
    }

    /**
     * Waits up to {@code timeout} for the next frame. Returns an empty optional
     * on timeout or EOS; inspect {@link #isEnded()} to distinguish.
     */
    public Optional<AudioFrameEvent> pollFrame(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        markPullUsed();
        try {
            return Optional.ofNullable(queue.poll(timeout));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveKitException("Interrupted while waiting for audio frame", e);
        }
    }

    /**
     * True once EOS, terminal failure, or local close has been signaled.
     *
     * <p><b>Invariant:</b> this method reports terminal <i>signaling</i>, not
     * drain completion. Buffered frames offered before EOS/failure remain
     * queued and must still be consumed via {@link #pollFrame(Duration)} /
     * {@link #nextFrame()} — those methods always drain buffered frames before
     * returning empty (clean EOS) or throwing (terminal failure). A correct
     * drain loop therefore polls until empty and only then checks
     * {@code isEnded()}, e.g.:
     *
     * <pre>{@code
     * while (true) {
     *     Optional<AudioFrameEvent> event = stream.pollFrame(timeout);
     *     if (event.isPresent()) { process(event.get()); continue; }
     *     if (stream.isEnded()) break; // queue empty + terminal = fully drained
     *     // otherwise: timeout, keep polling
     * }
     * }</pre>
     */
    public boolean isEnded() {
        return closed.get() || queue.isEos() || queue.isFailed();
    }

    @Override
    public Iterator<AudioFrameEvent> iterator() {
        return new Iterator<>() {
            private AudioFrameEvent next;
            private boolean prepared;
            private boolean finished;

            @Override
            public boolean hasNext() {
                prepare();
                return !finished;
            }

            @Override
            public AudioFrameEvent next() {
                prepare();
                if (finished) {
                    throw new NoSuchElementException("AudioStream has ended");
                }
                prepared = false;
                AudioFrameEvent current = next;
                next = null;
                return current;
            }

            private void prepare() {
                if (prepared || finished) {
                    return;
                }
                Optional<AudioFrameEvent> item = nextFrame();
                if (item.isPresent()) {
                    next = item.get();
                    prepared = true;
                } else {
                    finished = true;
                }
            }
        };
    }

    // ------------------------------------------------------------------
    // Push API
    // ------------------------------------------------------------------

    /**
     * Registers a frame listener invoked on the stream's serial application
     * lane (never on the native control thread). Callbacks stop on EOS or close.
     */
    public void onFrame(Consumer<AudioFrameEvent> listener) {
        Objects.requireNonNull(listener, "listener");
        if (isEnded()) {
            return;
        }
        synchronized (pushModeLock) {
            frameListeners.add(listener);
            if (!pullUsed.get()) {
                // Push-only consumers must not accumulate frames in the pull
                // ring; native handles are released before queue.offer anyway.
                queue.setRetainItems(false);
            }
        }
    }

    private void markPullUsed() {
        synchronized (pushModeLock) {
            if (pullUsed.compareAndSet(false, true)) {
                queue.setRetainItems(true);
            }
        }
    }

    private void notifyFrameListeners(AudioFrameEvent event) {
        if (closed.get() || queue.isFailed()) {
            return;
        }
        for (Consumer<AudioFrameEvent> listener : frameListeners) {
            try {
                listener.accept(event);
            } catch (Throwable t) {
                LOGGER.warn("AudioStream frame listener failed", t);
            }
        }
    }

    // ------------------------------------------------------------------
    // Lifecycle
    // ------------------------------------------------------------------

    /**
     * Idempotently unregisters the stream, marks EOS and closes its handle.
     * User {@link FrameProcessor#close()} runs on the ordered processor-context
     * lane after pending clear hooks. Ordinary callers wait for it to preserve
     * synchronous try-with-resources behavior, while state/control/runtime-lane
     * callers return immediately so a processor blocking on room futures cannot
     * deadlock the lane that is closing the stream.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        queue.complete();
        AutoCloseable contextToken = processorContextRegistration;
        processorContextRegistration = null;
        closeQuietly(contextToken);
        closeQuietly(registration);
        if (track != null) {
            AudioInternals.unregisterTrackStream(track, this);
        }
        closeQuietly(roomResourceRegistration);
        handle.close();
        if (frameProcessor != null && autoCloseFrameProcessor) {
            scheduleProcessorClose();
        }
    }

    private void scheduleProcessorClose() {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Runnable closeTask = () -> {
            try {
                if (processorClosed.compareAndSet(false, true)) {
                    if (track != null) {
                        clearProcessorContext();
                    }
                    closeProcessor();
                }
            } finally {
                done.complete(null);
            }
        };
        if (track != null) {
            try {
                AudioInternals.executeTrackProcessorTask(track, closeTask);
            } catch (Throwable t) {
                LOGGER.warn("Failed to enqueue processor close on track lane; closing inline", t);
                closeTask.run();
            }
        } else if (fallbackProcessorLane != null) {
            fallbackProcessorLane.execute(closeTask);
        } else {
            runtime.runOnApplicationExecutor(closeTask);
        }
        if (!runtime.isOnRuntimeLane() && !runtime.isOnControlThread()) {
            try {
                done.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException e) {
                LOGGER.warn("Processor close task failed", e.getCause());
            }
        }
    }

    private void clearProcessorContext() {
        FrameProcessor<AudioFrame> processor = frameProcessor;
        if (processor == null || !processorContextCleared.compareAndSet(false, true)) {
            return;
        }
        try {
            processor.onStreamInfoCleared();
        } catch (Throwable t) {
            LOGGER.warn("FrameProcessor onStreamInfoCleared failed", t);
        }
        try {
            processor.onCredentialsCleared();
        } catch (Throwable t) {
            LOGGER.warn("FrameProcessor onCredentialsCleared failed", t);
        }
    }

    private void closeProcessor() {
        try {
            frameProcessor.close();
        } catch (Throwable t) {
            LOGGER.warn("FrameProcessor close failed", t);
        }
    }

    /**
     * Subscribes the processor to track room-context and credential changes so
     * stream metadata and token refreshes propagate cleanly.
     */
    private void bindProcessorToTrack(Track attachedTrack) {
        try {
            AutoCloseable registration = DomainInternals.addTrackRoomContextListener(
                    attachedTrack,
                    new Track.RoomContextListener() {
                        @Override
                        public void onRoomContextChanged(Room room) {
                            // Processor callbacks use the immutable snapshot hooks below.
                        }

                        @Override
                        public void onCredentialsUpdated(String token, String url) {
                            // Processor callbacks use the immutable snapshot hooks below.
                        }

                        @Override
                        public void onProcessorContextUpdated(
                                Track.ProcessorContextSnapshot snapshot) {
                            FrameProcessor<AudioFrame> processor = frameProcessor;
                            if (processor == null || processorClosed.get()
                                    || processorContextCleared.get()) {
                                return;
                            }
                            try {
                                processor.onStreamInfoUpdated(
                                        snapshot.roomName(),
                                        snapshot.participantIdentity(),
                                        snapshot.publicationSid());
                            } catch (Throwable t) {
                                LOGGER.warn("FrameProcessor onStreamInfoUpdated failed", t);
                            }
                        }

                        @Override
                        public void onProcessorCredentialsUpdated(
                                Track.ProcessorContextSnapshot snapshot) {
                            FrameProcessor<AudioFrame> processor = frameProcessor;
                            if (processor == null || processorClosed.get()
                                    || processorContextCleared.get()) {
                                return;
                            }
                            try {
                                processor.onCredentialsUpdated(snapshot.token(), snapshot.url());
                            } catch (Throwable t) {
                                LOGGER.warn("FrameProcessor onCredentialsUpdated failed", t);
                            }
                        }

                        @Override
                        public void onProcessorContextCleared(long generation) {
                            clearProcessorContext();
                        }
                    });
            installProcessorContextToken(registration);
        } catch (RuntimeException e) {
            LOGGER.warn("Failed to bind FrameProcessor to track context", e);
        }
    }

    /**
     * Installs the processor-context registration token and immediately
     * rechecks the closed flag so a concurrent {@link #close()} can never leave
     * an active listener registration behind.
     */
    void installProcessorContextToken(AutoCloseable registration) {
        this.processorContextRegistration = registration;
        if (closed.get()) {
            this.processorContextRegistration = null;
            closeQuietly(registration);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close audio stream resource", t);
        }
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource toProto(
            TrackSource source) {
        return switch (source) {
            case UNKNOWN ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_UNKNOWN;
            case CAMERA ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_CAMERA;
            case MICROPHONE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_MICROPHONE;
            case SCREENSHARE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_SCREENSHARE;
            case SCREENSHARE_AUDIO ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource
                            .SOURCE_SCREENSHARE_AUDIO;
        };
    }

    // ------------------------------------------------------------------
    // Options
    // ------------------------------------------------------------------

    /** Immutable options for opening an {@link AudioStream}. */
    public static final class Options {

        /** Default finite Java pull-queue and native sink bound. */
        public static final int DEFAULT_CAPACITY = 100;

        private static final Options DEFAULTS = builder().build();

        private final int sampleRate;
        private final int numChannels;
        private final int capacity;
        private final Integer frameSizeMs;
        private final NoiseCancellationOptions noiseCancellation;
        private final FrameProcessor<AudioFrame> frameProcessor;
        private final Boolean autoCloseFrameProcessor;

        private Options(Builder builder) {
            if (builder.sampleRate <= 0) {
                throw new IllegalArgumentException(
                        "sampleRate must be positive: " + builder.sampleRate);
            }
            if (builder.numChannels <= 0) {
                throw new IllegalArgumentException(
                        "numChannels must be positive: " + builder.numChannels);
            }
            if (builder.capacity < 0) {
                throw new IllegalArgumentException(
                        "capacity must be positive: " + builder.capacity);
            }
            if (builder.frameSizeMs != null && builder.frameSizeMs <= 0) {
                throw new IllegalArgumentException(
                        "frameSizeMs must be positive: " + builder.frameSizeMs);
            }
            this.sampleRate = builder.sampleRate;
            this.numChannels = builder.numChannels;
            // Zero is treated as the finite default rather than unbounded.
            this.capacity = builder.capacity == 0 ? DEFAULT_CAPACITY : builder.capacity;
            this.frameSizeMs = builder.frameSizeMs;
            this.noiseCancellation = builder.noiseCancellation;
            this.frameProcessor = builder.frameProcessor;
            this.autoCloseFrameProcessor = builder.autoCloseFrameProcessor;
        }

        public static Options defaults() {
            return DEFAULTS;
        }

        public static Builder builder() {
            return new Builder();
        }

        public int sampleRate() {
            return sampleRate;
        }

        public int numChannels() {
            return numChannels;
        }

        /** Finite Java queue and native sink bound (always positive). */
        public int capacity() {
            return capacity;
        }

        public Integer frameSizeMs() {
            return frameSizeMs;
        }

        public NoiseCancellationOptions noiseCancellation() {
            return noiseCancellation;
        }

        /** Optional frame processor applied to decoded frames. */
        public FrameProcessor<AudioFrame> frameProcessor() {
            return frameProcessor;
        }

        /**
         * Whether closing the stream closes its {@link #frameProcessor()}.
         * Defaults to {@code true} unless overridden (the {@code fromTrack}
         * factory applies its Python-compatible {@code false} default when
         * this value was left unspecified).
         */
        public boolean autoCloseFrameProcessor() {
            return autoCloseFrameProcessor == null || autoCloseFrameProcessor;
        }

        boolean resolveAutoCloseFrameProcessor(boolean factoryDefault) {
            return autoCloseFrameProcessor != null ? autoCloseFrameProcessor : factoryDefault;
        }

        public static final class Builder {

            private int sampleRate = 48_000;
            private int numChannels = 1;
            private int capacity = DEFAULT_CAPACITY;
            private Integer frameSizeMs;
            private NoiseCancellationOptions noiseCancellation;
            private FrameProcessor<AudioFrame> frameProcessor;
            private Boolean autoCloseFrameProcessor;

            private Builder() {
            }

            public Builder sampleRate(int sampleRate) {
                this.sampleRate = sampleRate;
                return this;
            }

            public Builder numChannels(int numChannels) {
                this.numChannels = numChannels;
                return this;
            }

            public Builder capacity(int capacity) {
                this.capacity = capacity;
                return this;
            }

            public Builder frameSizeMs(Integer frameSizeMs) {
                this.frameSizeMs = frameSizeMs;
                return this;
            }

            public Builder frameSizeMs(int frameSizeMs) {
                this.frameSizeMs = frameSizeMs;
                return this;
            }

            public Builder noiseCancellation(NoiseCancellationOptions noiseCancellation) {
                this.noiseCancellation = noiseCancellation;
                return this;
            }

            /** Attaches a frame processor applied to every decoded frame. */
            public Builder frameProcessor(FrameProcessor<AudioFrame> frameProcessor) {
                this.frameProcessor = frameProcessor;
                return this;
            }

            /** Overrides whether stream close also closes the frame processor. */
            public Builder autoCloseFrameProcessor(boolean autoCloseFrameProcessor) {
                this.autoCloseFrameProcessor = autoCloseFrameProcessor;
                return this;
            }

            public Options build() {
                return new Options(this);
            }
        }
    }

    // ------------------------------------------------------------------
    // Internal stream event decoding
    // ------------------------------------------------------------------

    private static final class StreamState {

        private final FfiRuntime runtime;
        private final MediaStreamQueue<AudioFrameEvent> queue;
        private final FrameProcessor<AudioFrame> processor;

        private StreamState(
                FfiRuntime runtime, int capacity, FrameProcessor<AudioFrame> processor) {
            this.runtime = runtime;
            this.queue = new MediaStreamQueue<>(capacity);
            this.processor = processor;
        }

        private MediaStreamQueue<AudioFrameEvent> queue() {
            return queue;
        }

        private void handleEvent(FfiEvent event) {
            if (event == null || !event.hasAudioStreamEvent()) {
                return;
            }
            AudioStreamEvent audioEvent = event.getAudioStreamEvent();
            if (audioEvent.getMessageCase() == AudioStreamEvent.MessageCase.FRAME_RECEIVED) {
                handleFrame(audioEvent.getFrameReceived());
            } else if (audioEvent.getMessageCase() == AudioStreamEvent.MessageCase.EOS) {
                queue.complete();
            }
        }

        private void handleFrame(AudioFrameReceived received) {
            OwnedAudioFrameBuffer owned = received.getFrame();
            long handleId = owned.getHandle().getId();
            AudioFrame decoded = null;
            try {
                if (queue.isTerminal()) {
                    return;
                }
                AudioFrameBufferInfo info = owned.getInfo();
                int channels = info.getNumChannels();
                int sampleRate = info.getSampleRate();
                int samplesPerChannel = info.getSamplesPerChannel();
                long totalSamples = (long) channels * samplesPerChannel;
                long requiredBytes = totalSamples * 2L;
                if (channels <= 0 || sampleRate <= 0 || samplesPerChannel < 0
                        || requiredBytes > Integer.MAX_VALUE) {
                    LOGGER.warn(
                            "Dropping malformed audio frame: rate={} channels={} samples={}",
                            sampleRate, channels, samplesPerChannel);
                    return;
                }
                byte[] pcm = runtime.readMemory(info.getDataPtr(), (int) requiredBytes);
                decoded = AudioFrame.fromPcm16(pcm, sampleRate, channels, samplesPerChannel);
            } catch (Throwable t) {
                LOGGER.warn("Failed to decode native audio frame; dropping it", t);
            } finally {
                if (handleId != 0L) {
                    runtime.dropHandle(handleId);
                }
            }
            if (decoded != null) {
                if (processor != null && processor.isEnabled()) {
                    try {
                        AudioFrame processed = processor.process(decoded);
                        if (processed != null) {
                            decoded = processed;
                        }
                    } catch (Throwable t) {
                        LOGGER.warn(
                                "Frame processing failed, passing through original frame", t);
                    }
                }
                queue.offer(new AudioFrameEvent(decoded));
            }
        }

        private void handleTerminalFailure(Throwable error) {
            queue.fail(error);
        }
    }
}
