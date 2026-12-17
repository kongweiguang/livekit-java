/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Synchronizes audio and video capture with a bounded video queue and FPS
 * pacing, mirroring the Python SDK {@code AVSynchronizer}.
 *
 * <p>Audio frames are forwarded immediately to {@link AudioSource#captureFrame}.
 * Video frames are queued (blocking the producer when a bounded queue is full)
 * and captured by a dedicated daemon worker paced to {@code videoFps}. Calling
 * {@link #clearQueue()} clears the native audio queue, drops queued video
 * frames, and invalidates any frame currently waiting for its capture deadline
 * via a generation counter.
 *
 * <p>Time is read and waited through a package-private {@link Pacer} seam so
 * deterministic tests can control pacing without sleeping.
 */
public final class AVSynchronizer implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(AVSynchronizer.class);
    private static final int DEFAULT_VIDEO_QUEUE_SIZE_MS = 100;
    private static final double DEFAULT_MAX_DELAY_TOLERANCE_MS = 300.0;
    private static final ExecutorService DRAIN_COMPLETION_EXECUTOR =
            Executors.newCachedThreadPool(runnable -> {
                Thread thread = new Thread(runnable, "livekit-av-sync-drain");
                thread.setDaemon(true);
                return thread;
            });

    /** Clock/wait seam for deterministic pacing tests. */
    interface Pacer {
        long nanoTime();

        void awaitUntil(long deadlineNanos) throws InterruptedException;
    }

    private static final Pacer SYSTEM_PACER = new Pacer() {
        @Override
        public long nanoTime() {
            return System.nanoTime();
        }

        @Override
        public void awaitUntil(long deadlineNanos) throws InterruptedException {
            while (true) {
                long remaining = deadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    return;
                }
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                LockSupport.parkNanos(remaining);
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
            }
        }
    };

    private record QueuedVideo(VideoFrame frame, long timestampUs, VideoRotation rotation) {
    }

    private final AudioSource audioSource;
    private final VideoSource videoSource;
    private final double videoFps;
    private final long frameIntervalNanos;
    private final long maxDelayToleranceNanos;
    private final int videoQueueCapacity;
    private final Pacer pacer;
    private final int fpsWindowSize;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();
    private final ArrayDeque<QueuedVideo> videoQueue = new ArrayDeque<>();
    private final ArrayDeque<Long> sendTimestamps = new ArrayDeque<>();
    private final List<CompletableFuture<Void>> drainWaiters = new ArrayList<>();

    private final Thread worker;
    private long generation;
    private boolean processing;
    private boolean pacingInitialized;
    private long nextFrameTimeNanos;
    private volatile boolean closed;

    /** Creates a synchronizer with a 100 ms video queue and 300 ms delay tolerance. */
    public AVSynchronizer(AudioSource audioSource, VideoSource videoSource, double videoFps) {
        this(audioSource, videoSource, videoFps, DEFAULT_VIDEO_QUEUE_SIZE_MS);
    }

    /** Creates a synchronizer with a custom video queue size in milliseconds. */
    public AVSynchronizer(
            AudioSource audioSource,
            VideoSource videoSource,
            double videoFps,
            double videoQueueSizeMs) {
        this(audioSource, videoSource, videoFps, videoQueueSizeMs,
                DEFAULT_MAX_DELAY_TOLERANCE_MS, SYSTEM_PACER);
    }

    /** Package-private constructor allowing deterministic pacing tests. */
    AVSynchronizer(
            AudioSource audioSource,
            VideoSource videoSource,
            double videoFps,
            double videoQueueSizeMs,
            double maxDelayToleranceMs,
            Pacer pacer) {
        this.audioSource = Objects.requireNonNull(audioSource, "audioSource");
        this.videoSource = Objects.requireNonNull(videoSource, "videoSource");
        if (!Double.isFinite(videoFps) || videoFps <= 0.0) {
            throw new IllegalArgumentException("videoFps must be positive and finite: " + videoFps);
        }
        if (!Double.isFinite(videoQueueSizeMs) || videoQueueSizeMs < 0.0) {
            throw new IllegalArgumentException(
                    "videoQueueSizeMs must be non-negative and finite: " + videoQueueSizeMs);
        }
        if (!Double.isFinite(maxDelayToleranceMs) || maxDelayToleranceMs < 0.0) {
            throw new IllegalArgumentException(
                    "maxDelayToleranceMs must be non-negative and finite: "
                            + maxDelayToleranceMs);
        }
        this.videoFps = videoFps;
        this.frameIntervalNanos = Math.round(1_000_000_000.0 / videoFps);
        this.maxDelayToleranceNanos = Math.round(maxDelayToleranceMs * 1_000_000.0);
        this.pacer = Objects.requireNonNull(pacer, "pacer");
        if (videoQueueSizeMs > 0.0) {
            long computed = (long) (videoFps * videoQueueSizeMs / 1000.0);
            this.videoQueueCapacity = (int) Math.max(1L, Math.min(Integer.MAX_VALUE, computed));
        } else {
            this.videoQueueCapacity = 0;
        }
        this.fpsWindowSize = Math.max(2, (int) videoFps);
        this.worker = new Thread(this::runWorker, "livekit-av-sync");
        this.worker.setDaemon(true);
        this.worker.start();
    }

    /** Forwards an audio frame to the underlying {@link AudioSource}. */
    public CompletableFuture<Void> captureAudio(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (closed) {
            return CompletableFuture.completedFuture(null);
        }
        return audioSource.captureFrame(frame);
    }

    /** Enqueues a video frame captured at timestamp 0 with no rotation. */
    public void captureVideo(VideoFrame frame) {
        captureVideo(frame, 0L, VideoRotation.ROTATION_0);
    }

    /** Enqueues a video frame with an explicit capture timestamp in microseconds. */
    public void captureVideo(VideoFrame frame, long timestampUs) {
        captureVideo(frame, timestampUs, VideoRotation.ROTATION_0);
    }

    /** Enqueues a video frame with an explicit timestamp and rotation. */
    public void captureVideo(VideoFrame frame, long timestampUs, VideoRotation rotation) {
        Objects.requireNonNull(frame, "frame");
        if (rotation == null) {
            throw new IllegalArgumentException("rotation must not be null");
        }
        lock.lock();
        try {
            while (!closed && videoQueueCapacity > 0
                    && videoQueue.size() >= videoQueueCapacity) {
                try {
                    notFull.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new LiveKitException(
                            "Interrupted while queueing synchronized video frame", e);
                }
            }
            if (closed) {
                return;
            }
            videoQueue.addLast(new QueuedVideo(frame, timestampUs, rotation));
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    /** Clears the native audio queue and drops all queued or pending video frames. */
    public void clearQueue() {
        RuntimeException audioFailure = null;
        try {
            audioSource.clearQueue();
        } catch (RuntimeException e) {
            audioFailure = e;
        }
        List<CompletableFuture<Void>> waiters = List.of();
        lock.lock();
        try {
            generation++;
            videoQueue.clear();
            notFull.signalAll();
            if (!processing) {
                waiters = takeDrainWaitersLocked();
            }
        } finally {
            lock.unlock();
        }
        completeDrainWaitersAsync(waiters);
        if (audioFailure != null) {
            throw audioFailure;
        }
    }

    /**
     * Returns a future that completes once all currently queued video frames
     * have been processed (or discarded by clear/close) and the underlying
     * audio source playout estimate has drained.
     */
    public CompletableFuture<Void> waitForPlayout() {
        CompletableFuture<Void> videoDrained = videoDrainedFuture();
        return videoDrained.thenCompose(ignored -> audioSource.waitForPlayout());
    }

    /** Resets pacing deadlines and the moving FPS window. */
    public void reset() {
        lock.lock();
        try {
            pacingInitialized = false;
            nextFrameTimeNanos = 0L;
            sendTimestamps.clear();
        } finally {
            lock.unlock();
        }
    }

    /** Average capture FPS over the recent pacing window, or 0 with fewer than 2 samples. */
    public double actualFps() {
        lock.lock();
        try {
            if (sendTimestamps.size() < 2) {
                return 0.0;
            }
            long first = sendTimestamps.peekFirst();
            long last = sendTimestamps.peekLast();
            double elapsedSeconds = (last - first) / 1_000_000_000.0;
            if (elapsedSeconds <= 0.0) {
                return 0.0;
            }
            return (sendTimestamps.size() - 1) / elapsedSeconds;
        } finally {
            lock.unlock();
        }
    }

    /** Idempotently stops the pacing worker and wakes pending playout waiters. */
    @Override
    public void close() {
        List<CompletableFuture<Void>> waiters = List.of();
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            videoQueue.clear();
            waiters = takeDrainWaitersLocked();
            notEmpty.signalAll();
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
        completeDrainWaitersAsync(waiters);
        worker.interrupt();
        if (worker != Thread.currentThread()) {
            try {
                worker.join(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // ------------------------------------------------------------------
    // Pacing worker
    // ------------------------------------------------------------------

    private void runWorker() {
        while (true) {
            QueuedVideo item;
            long itemGeneration;
            lock.lock();
            try {
                while (videoQueue.isEmpty() && !closed) {
                    try {
                        notEmpty.await();
                    } catch (InterruptedException e) {
                        if (closed) {
                            return;
                        }
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (closed && videoQueue.isEmpty()) {
                    return;
                }
                item = videoQueue.removeFirst();
                notFull.signalAll();
                itemGeneration = generation;
                processing = true;
            } finally {
                lock.unlock();
            }

            try {
                long target = waitNextProcess();
                if (target != Long.MIN_VALUE) {
                    pacer.awaitUntil(target);
                }
                boolean skip;
                lock.lock();
                try {
                    skip = closed || itemGeneration != generation;
                } finally {
                    lock.unlock();
                }
                if (skip) {
                    continue;
                }
                videoSource.captureFrame(item.frame, item.timestampUs, item.rotation);
                afterProcess();
            } catch (InterruptedException e) {
                if (!closed) {
                    Thread.currentThread().interrupt();
                }
                if (closed) {
                    return;
                }
            } catch (Throwable t) {
                if (!closed) {
                    LOGGER.warn("AVSynchronizer failed to capture video frame", t);
                }
            } finally {
                List<CompletableFuture<Void>> waiters = List.of();
                lock.lock();
                try {
                    processing = false;
                    if (closed || videoQueue.isEmpty()) {
                        waiters = takeDrainWaitersLocked();
                    }
                } finally {
                    lock.unlock();
                }
                completeDrainWaitersAsync(waiters);
            }
            if (closed) {
                lock.lock();
                try {
                    if (videoQueue.isEmpty()) {
                        return;
                    }
                } finally {
                    lock.unlock();
                }
            }
        }
    }

    /**
     * Mirrors Python {@code _FPSController.wait_next_process}: returns the
     * deadline to await, or {@link Long#MIN_VALUE} when the frame can be
     * captured immediately (resetting the schedule after a long stall).
     */
    private long waitNextProcess() {
        long current = pacer.nanoTime();
        lock.lock();
        try {
            if (!pacingInitialized) {
                nextFrameTimeNanos = current;
                pacingInitialized = true;
            }
            long sleepTime = nextFrameTimeNanos - current;
            if (sleepTime > 0L) {
                return nextFrameTimeNanos;
            }
            if (-sleepTime > maxDelayToleranceNanos) {
                LOGGER.warn("AVSynchronizer video capture behind schedule by {} ms",
                        -sleepTime / 1_000_000.0);
                nextFrameTimeNanos = current;
            }
            return Long.MIN_VALUE;
        } finally {
            lock.unlock();
        }
    }

    /** Mirrors Python {@code _FPSController.after_process}. */
    private void afterProcess() {
        long now = pacer.nanoTime();
        lock.lock();
        try {
            if (!pacingInitialized) {
                nextFrameTimeNanos = now;
                pacingInitialized = true;
            }
            sendTimestamps.addLast(now);
            while (sendTimestamps.size() > fpsWindowSize) {
                sendTimestamps.removeFirst();
            }
            nextFrameTimeNanos += frameIntervalNanos;
        } finally {
            lock.unlock();
        }
    }

    private CompletableFuture<Void> videoDrainedFuture() {
        lock.lock();
        try {
            if (closed || (videoQueue.isEmpty() && !processing)) {
                return CompletableFuture.completedFuture(null);
            }
            CompletableFuture<Void> waiter = new CompletableFuture<>();
            drainWaiters.add(waiter);
            return waiter;
        } finally {
            lock.unlock();
        }
    }

    /** Snapshot and clear drain waiters; callers must invoke off lock. */
    private List<CompletableFuture<Void>> takeDrainWaitersLocked() {
        if (drainWaiters.isEmpty()) {
            return List.of();
        }
        List<CompletableFuture<Void>> snapshot = new ArrayList<>(drainWaiters);
        drainWaiters.clear();
        return snapshot;
    }

    /**
     * Completes snapshotted drain futures on a separate executor so inline
     * user continuations can re-enter the synchronizer without deadlock or
     * running on the pacing worker thread.
     */
    private static void completeDrainWaitersAsync(List<CompletableFuture<Void>> waiters) {
        if (waiters == null || waiters.isEmpty()) {
            return;
        }
        try {
            DRAIN_COMPLETION_EXECUTOR.execute(() -> {
                for (CompletableFuture<Void> waiter : waiters) {
                    waiter.complete(null);
                }
            });
        } catch (Throwable rejected) {
            for (CompletableFuture<Void> waiter : waiters) {
                waiter.complete(null);
            }
        }
    }
}
