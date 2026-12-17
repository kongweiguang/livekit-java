/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.audio.AudioInternals;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioSourceType;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ClearAudioBufferRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Push-based real-time audio source backed by a native
 * {@code AUDIO_SOURCE_NATIVE}.
 *
 * <p>Frames are submitted asynchronously with a client-generated
 * {@code request_async_id}. Each {@link #captureFrame(AudioFrame)} allocates a
 * native PCM buffer that must stay alive until the matching
 * {@code CaptureAudioFrameCallback} arrives; this class deliberately keeps that
 * buffer open even if the caller cancels the returned future and only releases
 * it from the callback (or a terminal submission failure).
 *
 * <p>A monotonic-clock playout estimate mirrors the Python SDK: each captured
 * frame extends the estimated queue duration, {@link #waitForPlayout()} waits
 * for that estimate to drain (or for {@link #clearQueue()}/{@link #close()}),
 * and {@link #clearQueue()} shares the same lock as capture submission so a
 * clear is ordered wholly before or wholly after any capture.
 */
public final class AudioSource implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(AudioSource.class);
    private static final int DEFAULT_QUEUE_SIZE_MS = 1000;

    private static final ScheduledExecutorService PLAYOUT_SCHEDULER = createScheduler();

    static {
        AudioInternals.registerSourceAccess(new AudioInternals.SourceAccess() {
            @Override
            public FfiRuntime runtime(AudioSource source) {
                return source.runtime;
            }

            @Override
            public <T> T withNativeHandle(AudioSource source, LongFunction<T> action) {
                return source.handle.withBorrow(action);
            }
        });
    }

    private final FfiRuntime runtime;
    private final int sampleRate;
    private final int numChannels;
    private final FfiHandle handle;
    private final Object lock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();

    private long captureGeneration;
    private boolean hasCapture;
    private double queueSizeSeconds;
    private long lastCaptureNanos;
    private CompletableFuture<Void> joinFuture;
    private java.util.concurrent.ScheduledFuture<?> joinTimer;

    /** Creates a source with default 1000 ms native queue. */
    public AudioSource(int sampleRate, int numChannels) {
        this(sampleRate, numChannels, DEFAULT_QUEUE_SIZE_MS);
    }

    /** Creates a source with a custom native queue size in milliseconds. */
    public AudioSource(int sampleRate, int numChannels, int queueSizeMs) {
        this(FfiRuntime.getInstance(), sampleRate, numChannels, queueSizeMs);
    }

    /** Package-private constructor allowing deterministic tests with a fake runtime. */
    AudioSource(FfiRuntime runtime, int sampleRate, int numChannels, int queueSizeMs) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive: " + sampleRate);
        }
        if (numChannels <= 0) {
            throw new IllegalArgumentException("numChannels must be positive: " + numChannels);
        }
        if (queueSizeMs < 0) {
            throw new IllegalArgumentException("queueSizeMs must be non-negative: " + queueSizeMs);
        }
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;

        FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                .setNewAudioSource(NewAudioSourceRequest.newBuilder()
                        .setType(AudioSourceType.AUDIO_SOURCE_NATIVE)
                        .setSampleRate(sampleRate)
                        .setNumChannels(numChannels)
                        .setQueueSizeMs(queueSizeMs)
                        .buildPartial())
                .buildPartial());
        if (response == null || !response.hasNewAudioSource()) {
            throw new LiveKitException("NewAudioSourceResponse was missing from FFI response");
        }
        long handleId = response.getNewAudioSource().getSource().getHandle().getId();
        if (handleId == 0L) {
            throw new LiveKitException("NewAudioSourceResponse did not include a valid handle");
        }
        FfiHandle adopted;
        try {
            adopted = runtime.adoptHandle(handleId);
        } catch (RuntimeException | Error e) {
            runtime.dropHandle(handleId);
            throw e;
        }
        this.handle = adopted;
    }

    public int sampleRate() {
        return sampleRate;
    }

    public int numChannels() {
        return numChannels;
    }

    /** Estimated remaining queued playback duration in seconds. */
    public double queuedDurationSeconds() {
        synchronized (lock) {
            if (closed.get() || !hasCapture) {
                return 0.0;
            }
            double elapsed = Math.max(
                    (System.nanoTime() - lastCaptureNanos) / 1_000_000_000.0, 0.0);
            return Math.max(queueSizeSeconds - elapsed, 0.0);
        }
    }

    /**
     * Sends one audio frame to the native source.
     *
     * <p>Returns a completed future for a zero-length frame or a closed source.
     * The future fails with {@link LiveKitException} if the native callback
     * reports an error.
     */
    public CompletableFuture<Void> captureFrame(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.samplesPerChannel() == 0 || closed.get()) {
            return CompletableFuture.completedFuture(null);
        }

        NativeBuffer buffer;
        try {
            buffer = runtime.allocateBuffer(frame.pcmBytes());
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Failed to allocate audio frame buffer", t));
        }
        BufferGuard guard = new BufferGuard(buffer);

        CompletableFuture<Void> result;
        boolean handedOff = false;
        synchronized (lock) {
            if (closed.get()) {
                result = CompletableFuture.completedFuture(null);
            } else {
                PlayoutSnapshot snapshot = updatePlayoutLocked(frame.durationSeconds());
                try {
                    result = handle.withBorrow(handleId -> runtime.sendAsyncRequest(
                            asyncId -> FfiRequest.newBuilder()
                                    .setCaptureAudioFrame(CaptureAudioFrameRequest.newBuilder()
                                            .setSourceHandle(handleId)
                                            .setBuffer(AudioFrameBufferInfo.newBuilder()
                                                    .setDataPtr(buffer.address())
                                                    .setNumChannels(frame.numChannels())
                                                    .setSampleRate(frame.sampleRate())
                                                    .setSamplesPerChannel(
                                                            frame.samplesPerChannel())
                                                    .buildPartial())
                                            .setRequestAsyncId(asyncId)
                                            .buildPartial())
                                    .buildPartial(),
                            FfiEvent.MessageCase.CAPTURE_AUDIO_FRAME,
                            response -> response.getCaptureAudioFrame().getAsyncId(),
                            event -> {
                                try {
                                    CaptureAudioFrameCallback callback =
                                            event.getCaptureAudioFrame();
                                    if (callback.hasError()
                                            && !callback.getError().isEmpty()) {
                                        throw new LiveKitException(
                                                "Failed to capture audio frame: "
                                                        + callback.getError());
                                    }
                                    return null;
                                } finally {
                                    guard.close();
                                }
                            },
                            event -> guard.close()));
                    handedOff = true;
                } catch (Throwable t) {
                    result = CompletableFuture.failedFuture(t instanceof LiveKitException
                            ? t
                            : new LiveKitException("Failed to submit capture audio frame", t));
                    restorePlayoutLocked(snapshot);
                }
            }
        }

        if (!handedOff) {
            guard.close();
            if (result.isCompletedExceptionally()) {
                return shielded(result);
            }
            return CompletableFuture.completedFuture(null);
        }
        // Keep the native-completion future strictly private. It is the only
        // future whose completion may release the native audio buffer: a
        // caller invoking cancel/orTimeout/completeExceptionally on the
        // returned copy must never free memory Rust may still be reading.
        result.whenComplete((ignored, error) -> guard.close());
        return shielded(result);
    }

    /** Clears queued audio natively and resets the local playout estimate. */
    public void clearQueue() {
        if (closed.get()) {
            return;
        }
        CompletableFuture<Void> detachedWaiter;
        RuntimeException failure = null;
        synchronized (lock) {
            if (closed.get()) {
                return;
            }
            try {
                handle.withBorrowVoid(handleId -> runtime.sendRequest(FfiRequest.newBuilder()
                        .setClearAudioBuffer(ClearAudioBufferRequest.newBuilder()
                                .setSourceHandle(handleId)
                                .buildPartial())
                        .buildPartial()));
            } catch (RuntimeException e) {
                if (!closed.get()) {
                    failure = e;
                }
            }
            captureGeneration++;
            cancelTimerLocked();
            detachedWaiter = joinFuture;
            joinFuture = null;
            hasCapture = false;
            queueSizeSeconds = 0.0;
            lastCaptureNanos = 0L;
        }
        completeQuietly(detachedWaiter);
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Returns an independent future that completes once all queued audio has
     * estimated playout remaining (or after {@link #clearQueue()} / close).
     * Cancelling the returned copy does not cancel the underlying wait.
     */
    public CompletableFuture<Void> waitForPlayout() {
        CompletableFuture<Void> shared;
        synchronized (lock) {
            if (closed.get() || joinFuture == null || joinFuture.isDone()) {
                return CompletableFuture.completedFuture(null);
            }
            shared = joinFuture;
        }
        return shielded(shared);
    }

    /** Idempotently releases the native source and completes playout waiters. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        CompletableFuture<Void> detachedWaiter;
        synchronized (lock) {
            captureGeneration++;
            cancelTimerLocked();
            detachedWaiter = joinFuture;
            joinFuture = null;
            hasCapture = false;
            queueSizeSeconds = 0.0;
            lastCaptureNanos = 0L;
        }
        completeQuietly(detachedWaiter);
        handle.close();
    }

    // ------------------------------------------------------------------
    // Internal helpers
    // ------------------------------------------------------------------

    private PlayoutSnapshot updatePlayoutLocked(double frameDurationSeconds) {
        PlayoutSnapshot snapshot = new PlayoutSnapshot(
                captureGeneration, hasCapture, queueSizeSeconds, lastCaptureNanos);
        captureGeneration++;
        long now = System.nanoTime();
        double elapsed = hasCapture
                ? Math.max((now - lastCaptureNanos) / 1_000_000_000.0, 0.0)
                : 0.0;
        queueSizeSeconds = Math.max(queueSizeSeconds - elapsed, 0.0) + frameDurationSeconds;
        lastCaptureNanos = now;
        hasCapture = true;

        cancelTimerLocked();
        if (joinFuture == null || joinFuture.isDone()) {
            joinFuture = new CompletableFuture<>();
        }
        long delayNanos = Math.max(
                1L, (long) Math.ceil(Math.max(queueSizeSeconds, 0.0) * 1_000_000_000.0));
        long generation = captureGeneration;
        joinTimer = PLAYOUT_SCHEDULER.schedule(
                () -> releaseWaiter(generation), delayNanos, TimeUnit.NANOSECONDS);
        return snapshot;
    }

    private void restorePlayoutLocked(PlayoutSnapshot snapshot) {
        cancelTimerLocked();
        captureGeneration = snapshot.captureGeneration();
        hasCapture = snapshot.hasCapture();
        queueSizeSeconds = snapshot.queueSizeSeconds();
        lastCaptureNanos = snapshot.lastCaptureNanos();
        if (hasCapture && queueSizeSeconds > 0.0) {
            if (joinFuture == null || joinFuture.isDone()) {
                joinFuture = new CompletableFuture<>();
            }
            long delayNanos = Math.max(
                    1L, (long) Math.ceil(queueSizeSeconds * 1_000_000_000.0));
            long generation = captureGeneration;
            joinTimer = PLAYOUT_SCHEDULER.schedule(
                    () -> releaseWaiter(generation), delayNanos, TimeUnit.NANOSECONDS);
        }
    }

    private void releaseWaiter(long generation) {
        CompletableFuture<Void> waiter = null;
        synchronized (lock) {
            if (generation != captureGeneration) {
                return;
            }
            if (joinTimer != null) {
                joinTimer.cancel(false);
                joinTimer = null;
            }
            waiter = joinFuture;
            joinFuture = null;
            hasCapture = false;
            queueSizeSeconds = 0.0;
            lastCaptureNanos = 0L;
        }
        completeQuietly(waiter);
    }

    private void cancelTimerLocked() {
        if (joinTimer != null) {
            joinTimer.cancel(false);
            joinTimer = null;
        }
    }

    private static void completeQuietly(CompletableFuture<Void> future) {
        if (future != null) {
            future.complete(null);
        }
    }

    private static boolean isCancellation(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException
                || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current instanceof CancellationException;
    }

    private static <T> CompletableFuture<T> shielded(CompletableFuture<T> source) {
        CompletableFuture<T> copy = new CompletableFuture<>();
        source.whenComplete((value, error) -> {
            if (error == null) {
                copy.complete(value);
            } else {
                Throwable cause = error;
                while ((cause instanceof CompletionException
                        || cause instanceof ExecutionException)
                        && cause.getCause() != null) {
                    cause = cause.getCause();
                }
                copy.completeExceptionally(cause);
            }
        });
        return copy;
    }

    private static ScheduledExecutorService createScheduler() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "livekit-audio-source-playout");
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private record PlayoutSnapshot(
            long captureGeneration,
            boolean hasCapture,
            double queueSizeSeconds,
            long lastCaptureNanos) {
    }

    private static final class BufferGuard {

        private final NativeBuffer buffer;
        private final AtomicBoolean closed = new AtomicBoolean();

        private BufferGuard(NativeBuffer buffer) {
            this.buffer = buffer;
        }

        private void close() {
            if (closed.compareAndSet(false, true)) {
                buffer.close();
            }
        }
    }
}
