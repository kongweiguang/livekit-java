/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoStreamRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamFromParticipantRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamType;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.MediaStreamQueue;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoFrameCodec;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoInternals;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.track.Track;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Realtime video stream receiving decoded frames from a track or a
 * participant's video source.
 *
 * <p>Mirrors {@code AudioStream}: native frame buffers are copied into
 * immutable packed {@link VideoFrame} instances with stride normalization, and
 * the native {@code OwnedVideoBuffer} handle is dropped immediately before the
 * event is enqueued. Bounded queue overflow therefore only discards copied Java
 * frames and can never leak native handles. EOS and terminal failures are
 * preserved outside queue capacity.
 */
public final class VideoStream implements AutoCloseable, Iterable<VideoFrameEvent> {

    private static final Logger LOGGER = LoggerFactory.getLogger(VideoStream.class);

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final MediaStreamQueue<VideoFrameEvent> queue;
    private final AutoCloseable registration;
    private final Track track;
    private final CopyOnWriteArrayList<Consumer<VideoFrameEvent>> frameListeners =
            new CopyOnWriteArrayList<>();
    private final Object pushModeLock = new Object();
    private final AtomicBoolean pullUsed = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile AutoCloseable roomResourceRegistration;

    private VideoStream(
            FfiRuntime runtime,
            FfiHandle handle,
            AutoCloseable registration,
            MediaStreamQueue<VideoFrameEvent> queue,
            Track track) {
        this.runtime = runtime;
        this.handle = handle;
        this.registration = registration;
        this.queue = queue;
        this.track = track;
        queue.setPushListener(this::notifyFrameListeners);
    }

    /** Creates a stream from a track using default options. */
    public static VideoStream fromTrack(Track track) {
        return fromTrack(track, Options.defaults());
    }

    /** Creates a stream from a track with explicit options. */
    public static VideoStream fromTrack(Track track, Options options) {
        Objects.requireNonNull(track, "track");
        Options effective = options == null ? Options.defaults() : options;
        FfiRuntime runtime = VideoInternals.trackRuntime(track);
        StreamState state = new StreamState(runtime, effective.capacity());
        FfiRuntime.OpenedMediaStream opened = VideoInternals.withTrackHandle(
                track,
                trackHandle -> runtime.openMediaStream(
                        newTrackRequest(trackHandle, effective),
                        newStreamHandleExtractor(),
                        state::handleEvent,
                        state::handleTerminalFailure,
                        effective.capacity()));
        VideoStream stream = adopt(runtime, opened, state.queue(), track);
        if (!VideoInternals.registerTrackStream(track, stream)) {
            stream.close();
            return stream;
        }
        stream.registerRoomResource(DomainInternals.trackAttachedRoom(track));
        return stream;
    }

    /** Creates a participant-source video stream using default options. */
    public static VideoStream fromParticipant(Participant participant, TrackSource source) {
        return fromParticipant(participant, source, Options.defaults());
    }

    /** Creates a participant-source video stream with explicit options. */
    public static VideoStream fromParticipant(
            Participant participant, TrackSource source, Options options) {
        Objects.requireNonNull(participant, "participant");
        TrackSource effectiveSource = source == null ? TrackSource.UNKNOWN : source;
        Options effective = options == null ? Options.defaults() : options;
        FfiRuntime runtime = VideoInternals.participantRuntime(participant);
        StreamState state = new StreamState(runtime, effective.capacity());
        FfiRuntime.OpenedMediaStream opened = VideoInternals.withParticipantHandle(
                participant,
                participantHandle -> runtime.openMediaStream(
                        newParticipantRequest(participantHandle, effectiveSource, effective),
                        response -> response.getVideoStreamFromParticipant()
                                .getStream().getHandle().getId(),
                        state::handleEvent,
                        state::handleTerminalFailure,
                        effective.capacity()));
        VideoStream stream = adopt(runtime, opened, state.queue(), null);
        stream.registerRoomResource(VideoInternals.participantRoom(participant));
        return stream;
    }

    private static VideoStream adopt(
            FfiRuntime runtime,
            FfiRuntime.OpenedMediaStream opened,
            MediaStreamQueue<VideoFrameEvent> queue,
            Track track) {
        FfiHandle adopted;
        try {
            adopted = runtime.adoptHandle(opened.handleId());
        } catch (RuntimeException | Error e) {
            closeQuietly(opened.registration());
            runtime.dropHandle(opened.handleId());
            throw e;
        }
        try {
            return new VideoStream(runtime, adopted, opened.registration(), queue, track);
        } catch (RuntimeException | Error e) {
            closeQuietly(opened.registration());
            adopted.close();
            throw e;
        }
    }

    private static FfiRequest newTrackRequest(long trackHandle, Options options) {
        NewVideoStreamRequest.Builder builder = NewVideoStreamRequest.newBuilder()
                .setTrackHandle(trackHandle)
                .setType(VideoStreamType.VIDEO_STREAM_NATIVE)
                .setNormalizeStride(true)
                .setQueueSizeFrames(options.capacity());
        if (options.format() != null) {
            builder.setFormat(VideoFrameCodec.toProto(options.format()));
        }
        return FfiRequest.newBuilder()
                .setNewVideoStream(builder.buildPartial())
                .buildPartial();
    }

    private static FfiRequest newParticipantRequest(
            long participantHandle, TrackSource source, Options options) {
        VideoStreamFromParticipantRequest.Builder builder =
                VideoStreamFromParticipantRequest.newBuilder()
                        .setParticipantHandle(participantHandle)
                        .setType(VideoStreamType.VIDEO_STREAM_NATIVE)
                        .setTrackSource(toProto(source))
                        .setNormalizeStride(true)
                        .setQueueSizeFrames(options.capacity());
        if (options.format() != null) {
            builder.setFormat(VideoFrameCodec.toProto(options.format()));
        }
        return FfiRequest.newBuilder()
                .setVideoStreamFromParticipant(builder.buildPartial())
                .buildPartial();
    }

    private static java.util.function.Function<FfiResponse, Long> newStreamHandleExtractor() {
        return response -> response.getNewVideoStream().getStream().getHandle().getId();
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
            LOGGER.debug("VideoStream not registered with room resource registry: {}",
                    e.getMessage());
        }
    }

    // ------------------------------------------------------------------
    // Pull API
    // ------------------------------------------------------------------

    /** Blocks until the next frame arrives or the stream ends. */
    public Optional<VideoFrameEvent> nextFrame() {
        markPullUsed();
        try {
            return Optional.ofNullable(queue.take());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveKitException("Interrupted while waiting for video frame", e);
        }
    }

    /**
     * Waits up to {@code timeout} for the next frame. Returns an empty optional
     * on timeout or EOS; inspect {@link #isEnded()} to distinguish.
     */
    public Optional<VideoFrameEvent> nextFrame(Duration timeout) {
        return pollFrame(timeout);
    }

    /**
     * Waits up to {@code timeout} for the next frame. Returns an empty optional
     * on timeout or EOS; inspect {@link #isEnded()} to distinguish.
     */
    public Optional<VideoFrameEvent> pollFrame(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        markPullUsed();
        try {
            return Optional.ofNullable(queue.poll(timeout));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LiveKitException("Interrupted while waiting for video frame", e);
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
     *     Optional<VideoFrameEvent> event = stream.pollFrame(timeout);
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
    public Iterator<VideoFrameEvent> iterator() {
        return new Iterator<>() {
            private VideoFrameEvent next;
            private boolean prepared;
            private boolean finished;

            @Override
            public boolean hasNext() {
                prepare();
                return !finished;
            }

            @Override
            public VideoFrameEvent next() {
                prepare();
                if (finished) {
                    throw new NoSuchElementException("VideoStream has ended");
                }
                prepared = false;
                VideoFrameEvent current = next;
                next = null;
                return current;
            }

            private void prepare() {
                if (prepared || finished) {
                    return;
                }
                Optional<VideoFrameEvent> item = nextFrame();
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
    public void onFrame(Consumer<VideoFrameEvent> listener) {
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

    private void notifyFrameListeners(VideoFrameEvent event) {
        if (closed.get() || queue.isFailed()) {
            return;
        }
        for (Consumer<VideoFrameEvent> listener : frameListeners) {
            try {
                listener.accept(event);
            } catch (Throwable t) {
                LOGGER.warn("VideoStream frame listener failed", t);
            }
        }
    }

    // ------------------------------------------------------------------
    // Lifecycle
    // ------------------------------------------------------------------

    /** Idempotently unregisters the stream, marks EOS and closes its handle. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        queue.complete();
        closeQuietly(registration);
        if (track != null) {
            VideoInternals.unregisterTrackStream(track, this);
        }
        closeQuietly(roomResourceRegistration);
        handle.close();
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close video stream resource", t);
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

    /** Immutable options for opening a {@link VideoStream}. */
    public static final class Options {

        /** Default finite Java pull-queue and native sink bound. */
        public static final int DEFAULT_CAPACITY = 30;

        private static final Options DEFAULTS = builder().build();

        private final VideoBufferType format;
        private final int capacity;

        private Options(Builder builder) {
            if (builder.capacity < 0) {
                throw new IllegalArgumentException(
                        "capacity must be positive: " + builder.capacity);
            }
            this.format = builder.format;
            // Zero is treated as the finite default rather than unbounded.
            this.capacity = builder.capacity == 0 ? DEFAULT_CAPACITY : builder.capacity;
        }

        public static Options defaults() {
            return DEFAULTS;
        }

        public static Builder builder() {
            return new Builder();
        }

        /** Requested decoded format, or {@code null} for the native format. */
        public VideoBufferType format() {
            return format;
        }

        /** Finite Java queue and native sink bound (always positive). */
        public int capacity() {
            return capacity;
        }

        public static final class Builder {

            private VideoBufferType format;
            private int capacity = DEFAULT_CAPACITY;

            private Builder() {
            }

            public Builder format(VideoBufferType format) {
                this.format = format;
                return this;
            }

            public Builder capacity(int capacity) {
                this.capacity = capacity;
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
        private final MediaStreamQueue<VideoFrameEvent> queue;

        private StreamState(FfiRuntime runtime, int capacity) {
            this.runtime = runtime;
            this.queue = new MediaStreamQueue<>(capacity);
        }

        private MediaStreamQueue<VideoFrameEvent> queue() {
            return queue;
        }

        private void handleEvent(FfiEvent event) {
            if (event == null || !event.hasVideoStreamEvent()) {
                return;
            }
            VideoStreamEvent videoEvent = event.getVideoStreamEvent();
            if (videoEvent.getMessageCase() == VideoStreamEvent.MessageCase.FRAME_RECEIVED) {
                handleFrame(videoEvent.getFrameReceived());
            } else if (videoEvent.getMessageCase() == VideoStreamEvent.MessageCase.EOS) {
                queue.complete();
            }
        }

        private void handleFrame(VideoFrameReceived received) {
            OwnedVideoBuffer owned = received.getBuffer();
            long handleId = owned.getHandle().getId();
            if (queue.isTerminal()) {
                if (handleId != 0L) {
                    runtime.dropHandle(handleId);
                }
                return;
            }
            VideoFrame frame;
            try {
                // fromOwnedBuffer copies pixels row-by-row (normalizing padded
                // strides) and drops the native frame handle in its finally block.
                frame = VideoFrameCodec.fromOwnedBuffer(owned, runtime);
            } catch (Throwable t) {
                LOGGER.warn("Failed to decode native video frame; dropping it", t);
                return;
            }
            VideoRotation rotation = VideoFrameCodec.fromProto(received.getRotation());
            FrameMetadata metadata = received.hasMetadata()
                    ? VideoFrameCodec.fromProto(received.getMetadata()) : null;
            queue.offer(new VideoFrameEvent(
                    frame, received.getTimestampUs(), rotation, metadata));
        }

        private void handleTerminalFailure(Throwable error) {
            queue.fail(error);
        }
    }
}
