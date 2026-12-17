/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pure-Java PCM16 audio mixer mirroring Python's {@code AudioMixer}.
 *
 * <p>Accepts multiple {@link AudioStream}s or {@link Iterable} frame sources,
 * buffers each source's samples, and emits fixed-size mixed blocks of
 * {@code blocksize} samples per channel (default 100 ms). Each round fetches
 * data from every stream and zero-pads any stream that does not fill the block
 * within {@code streamTimeoutMs}; samples are summed and clamped to the signed
 * 16-bit range.
 *
 * <p>Iteration/pull is demand-driven: {@link #nextFrame()} performs one mixing
 * round and blocks until a block is available or all inputs end after
 * {@link #endInput()}. {@link #close()} stops mixing immediately and wakes
 * waiting consumers.
 */
public final class AudioMixer implements AutoCloseable, Iterable<AudioFrame> {

    private static final Logger LOGGER = LoggerFactory.getLogger(AudioMixer.class);
    private static final int MAX_STALLED_ROUNDS = 10;

    private final int sampleRate;
    private final int numChannels;
    private final int chunkSize;
    private final int streamTimeoutMs;
    private final int capacity;

    private final Object lock = new Object();
    private final Object pullLock = new Object();
    private final Map<Object, StreamState> streams = new LinkedHashMap<>();
    private boolean ending;
    private boolean closed;

    public AudioMixer(int sampleRate, int numChannels) {
        this(sampleRate, numChannels, 0, 100, 100);
    }

    /**
     * @param blocksize block size in samples per channel; 0 or less defaults to
     *                  100 ms ({@code sampleRate / 10})
     * @param streamTimeoutMs per-round timeout for each stream read
     * @param capacity retained for parity with Python's queue sizing metadata
     */
    public AudioMixer(
            int sampleRate,
            int numChannels,
            int blocksize,
            int streamTimeoutMs,
            int capacity) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive: " + sampleRate);
        }
        if (numChannels <= 0) {
            throw new IllegalArgumentException("numChannels must be positive: " + numChannels);
        }
        if (streamTimeoutMs <= 0) {
            throw new IllegalArgumentException(
                    "streamTimeoutMs must be positive: " + streamTimeoutMs);
        }
        if (capacity < 0) {
            throw new IllegalArgumentException("capacity must be non-negative: " + capacity);
        }
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.chunkSize = blocksize > 0 ? blocksize : Math.max(1, sampleRate / 10);
        this.streamTimeoutMs = streamTimeoutMs;
        this.capacity = capacity;
    }

    public int sampleRate() {
        return sampleRate;
    }

    public int numChannels() {
        return numChannels;
    }

    /** Output block size in samples per channel. */
    public int blockSize() {
        return chunkSize;
    }

    /** Configured output queue capacity hint (mirrors Python options). */
    public int capacity() {
        return capacity;
    }

    /** Adds an {@link AudioStream} input. */
    public void addStream(AudioStream stream) {
        Objects.requireNonNull(stream, "stream");
        addSource(stream, new AudioStreamSource(stream));
    }

    /** Adds an {@link Iterable} frame input (for example a list of frames). */
    public void addStream(Iterable<AudioFrame> frames) {
        Objects.requireNonNull(frames, "frames");
        addSource(frames, new IterableFrameSource(frames));
    }

    private void addSource(Object key, FrameSource source) {
        synchronized (lock) {
            if (ending || closed) {
                throw new IllegalStateException("Cannot add stream after mixer has ended or closed");
            }
            if (!streams.containsKey(key)) {
                streams.put(key, new StreamState(key, source));
                lock.notifyAll();
            }
        }
    }

    /** Removes an {@link AudioStream} input. */
    public void removeStream(AudioStream stream) {
        Objects.requireNonNull(stream, "stream");
        removeSource(stream);
    }

    /** Removes an {@link Iterable} frame input. */
    public void removeStream(Iterable<AudioFrame> frames) {
        Objects.requireNonNull(frames, "frames");
        removeSource(frames);
    }

    private void removeSource(Object key) {
        synchronized (lock) {
            StreamState removed = streams.remove(key);
            if (removed != null) {
                // Only the mixer loop owns/mutates per-source pending PCM
                // arrays; removal just flags the source so mixRound can
                // reclaim it without racing array reads.
                removed.removed = true;
                lock.notifyAll();
            }
        }
    }

    /** Signals that no more streams will be added; buffered input still drains. */
    public void endInput() {
        synchronized (lock) {
            ending = true;
            lock.notifyAll();
        }
    }

    /**
     * Performs one mixing round, blocking until an output frame is produced or
     * the mixer reaches its end condition.
     */
    public Optional<AudioFrame> nextFrame() {
        synchronized (pullLock) {
            return nextFrameInternal();
        }
    }

    private Optional<AudioFrame> nextFrameInternal() {
        while (true) {
            List<StreamState> snapshot;
            synchronized (lock) {
                if (closed) {
                    return Optional.empty();
                }
                if (ending && streams.isEmpty()) {
                    return Optional.empty();
                }
                if (streams.isEmpty()) {
                    try {
                        lock.wait();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new LiveKitException(
                                "Interrupted while waiting for mixer input", e);
                    }
                    continue;
                }
                snapshot = new ArrayList<>(streams.values());
            }

            RoundResult round = mixRound(snapshot);
            synchronized (lock) {
                for (StreamState state : round.removals) {
                    if (streams.get(state.key) == state) {
                        streams.remove(state.key);
                    }
                    state.removed = true;
                }
                if (closed) {
                    return Optional.empty();
                }
                if (round.frame != null) {
                    return Optional.of(round.frame);
                }
                if (ending && streams.isEmpty()) {
                    return Optional.empty();
                }
                // If every stream was removed or produced no data, loop and
                // either wait for new streams or run another timed round.
            }
        }
    }

    private RoundResult mixRound(List<StreamState> snapshot) {
        int chunkSamples = chunkSize * numChannels;
        long[] accum = new long[chunkSamples];
        boolean anyData = false;
        List<StreamState> removals = new ArrayList<>();
        long roundDeadline = System.nanoTime() + Duration.ofMillis(streamTimeoutMs).toNanos();

        for (StreamState state : snapshot) {
            if (state.removed) {
                state.pending = new short[0];
                state.pendingLen = 0;
                continue;
            }
            boolean hadData = state.pendingLen > 0;
            boolean timedOut = false;

            while (!state.exhausted && !state.removed && state.pendingLen < chunkSamples) {
                long remainingNanos = roundDeadline - System.nanoTime();
                if (remainingNanos < 0L) {
                    remainingNanos = 0L;
                }
                ReadResult result;
                try {
                    result = state.source.read(remainingNanos);
                } catch (Throwable t) {
                    LOGGER.warn("AudioMixer input read failed; dropping stream", t);
                    state.exhausted = true;
                    break;
                }
                if (result.frame != null) {
                    appendFrame(state, result.frame);
                    hadData = true;
                    state.stalledRounds = 0;
                    continue;
                }
                if (result.exhausted) {
                    state.exhausted = true;
                    break;
                }
                // Timed out this round: zero-pad the remainder of the block.
                timedOut = true;
                state.stalledRounds++;
                if (ending && state.stalledRounds >= MAX_STALLED_ROUNDS) {
                    state.exhausted = true;
                }
                break;
            }

            if (state.removed) {
                state.pending = new short[0];
                state.pendingLen = 0;
                continue;
            }
            if (hadData) {
                anyData = true;
            }
            state.pendingLen = Math.max(state.pendingLen, 0);
            int available = state.pendingLen;
            int contribute = Math.min(available, chunkSamples);
            if (contribute > 0) {
                for (int i = 0; i < contribute; i++) {
                    accum[i] += state.pending[i];
                }
                if (available >= chunkSamples) {
                    int remaining = available - chunkSamples;
                    if (remaining > 0) {
                        System.arraycopy(
                                state.pending, chunkSamples, state.pending, 0, remaining);
                    }
                    state.pendingLen = remaining;
                } else {
                    state.pendingLen = 0;
                }
            }
            if (state.exhausted && state.pendingLen == 0) {
                removals.add(state);
            } else if (timedOut && !anyData) {
                // keep stalled round visible for timeout accounting
            }
        }

        AudioFrame frame = null;
        if (anyData) {
            short[] mixed = new short[chunkSamples];
            for (int i = 0; i < chunkSamples; i++) {
                long value = accum[i];
                if (value > Short.MAX_VALUE) {
                    value = Short.MAX_VALUE;
                } else if (value < Short.MIN_VALUE) {
                    value = Short.MIN_VALUE;
                }
                mixed[i] = (short) value;
            }
            frame = AudioFrame.fromPcm16(mixed, sampleRate, numChannels);
        }
        return new RoundResult(frame, removals);
    }

    private void appendFrame(StreamState state, AudioFrame frame) {
        if (frame.sampleRate() != sampleRate) {
            throw new IllegalArgumentException(
                    "Input frame sample rate " + frame.sampleRate()
                            + " does not match mixer sample rate " + sampleRate);
        }
        if (frame.numChannels() != numChannels) {
            throw new IllegalArgumentException(
                    "Input frame channels " + frame.numChannels()
                            + " do not match mixer channels " + numChannels);
        }
        short[] data = frame.pcm16();
        if (data.length == 0) {
            return;
        }
        int needed = state.pendingLen + data.length;
        if (needed > state.pending.length) {
            short[] grown = new short[Math.max(needed, Math.max(64, state.pending.length * 2))];
            System.arraycopy(state.pending, 0, grown, 0, state.pendingLen);
            state.pending = grown;
        }
        System.arraycopy(data, 0, state.pending, state.pendingLen, data.length);
        state.pendingLen = needed;
    }

    @Override
    public Iterator<AudioFrame> iterator() {
        return new Iterator<>() {
            private AudioFrame next;
            private boolean prepared;
            private boolean finished;

            @Override
            public boolean hasNext() {
                prepare();
                return !finished;
            }

            @Override
            public AudioFrame next() {
                prepare();
                if (finished) {
                    throw new NoSuchElementException("AudioMixer has ended");
                }
                prepared = false;
                AudioFrame current = next;
                next = null;
                return current;
            }

            private void prepare() {
                if (prepared || finished) {
                    return;
                }
                Optional<AudioFrame> frame = nextFrame();
                if (frame.isPresent()) {
                    next = frame.get();
                    prepared = true;
                } else {
                    finished = true;
                }
            }
        };
    }

    /** Stops mixing immediately, drops buffered input, and wakes blocked pulls. */
    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            ending = true;
            for (StreamState state : streams.values()) {
                state.removed = true;
            }
            streams.clear();
            lock.notifyAll();
        }
    }

    // ------------------------------------------------------------------
    // Frame sources and per-stream state
    // ------------------------------------------------------------------

    private interface FrameSource {
        ReadResult read(long timeoutNanos);
    }

    private record ReadResult(AudioFrame frame, boolean exhausted) {
    }

    private static final class AudioStreamSource implements FrameSource {

        private final AudioStream stream;

        private AudioStreamSource(AudioStream stream) {
            this.stream = stream;
        }

        @Override
        public ReadResult read(long timeoutNanos) {
            Duration timeout = Duration.ofNanos(Math.max(0L, timeoutNanos));
            Optional<AudioFrameEvent> event = stream.pollFrame(timeout);
            if (event.isPresent()) {
                return new ReadResult(event.get().frame(), false);
            }
            if (stream.isEnded()) {
                return new ReadResult(null, true);
            }
            return new ReadResult(null, false);
        }
    }

    private static final class IterableFrameSource implements FrameSource {

        private final Iterable<AudioFrame> frames;
        private Iterator<AudioFrame> iterator;

        private IterableFrameSource(Iterable<AudioFrame> frames) {
            this.frames = frames;
        }

        @Override
        public ReadResult read(long timeoutNanos) {
            if (iterator == null) {
                iterator = frames.iterator();
            }
            while (iterator.hasNext()) {
                AudioFrame frame = iterator.next();
                if (frame != null) {
                    return new ReadResult(frame, false);
                }
            }
            return new ReadResult(null, true);
        }
    }

    private static final class StreamState {

        private final Object key;
        private final FrameSource source;
        private short[] pending = new short[0];
        private int pendingLen;
        private boolean exhausted;
        private int stalledRounds;
        private volatile boolean removed;

        private StreamState(Object key, FrameSource source) {
            this.key = key;
            this.source = source;
        }
    }

    private record RoundResult(AudioFrame frame, List<StreamState> removals) {
    }
}
