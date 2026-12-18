/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioSourceInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioSourceType;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ClearAudioBufferResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioSource;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class AudioSourceTest {

    private static final long SOURCE_HANDLE = 5001L;

    private AudioTestFakeTransport fake;
    private FfiRuntime runtime;
    private AudioSource source;

    @BeforeEach
    void setUp() {
        fake = new AudioTestFakeTransport();
        fake.trackHandle(SOURCE_HANDLE);
        fake.requestHandler = this::defaultResponse;
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        source = new AudioSource(runtime, 48_000, 1, 1000);
    }

    @AfterEach
    void tearDown() {
        if (source != null) {
            source.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
        assertThat(fake.dropsAfterDispose).as("drops after dispose").isEmpty();
        assertThat(fake.openBufferCount()).as("unclosed native buffers").isZero();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void captureFrameKeepsBufferUntilCallbackThenClosesExactlyOnce() throws Exception {
        AudioFrame frame = oneSecondFrame(48_000);
        CompletableFuture<Void> future = source.captureFrame(frame);

        FfiRequest captureRequest = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME);
        assertThat(captureRequest).isNotNull();
        CaptureAudioFrameRequest capture = captureRequest.getCaptureAudioFrame();
        assertThat(capture.getSourceHandle()).isEqualTo(SOURCE_HANDLE);
        assertThat(capture.getRequestAsyncId()).isPositive();
        AudioFrameBufferInfo info = capture.getBuffer();
        assertThat(info.getSampleRate()).isEqualTo(48_000);
        assertThat(info.getNumChannels()).isEqualTo(1);
        assertThat(info.getSamplesPerChannel()).isEqualTo(48_000);
        assertThat(info.getDataPtr()).isEqualTo(fake.lastBuffer().address);
        assertThat(fake.openBufferCount()).isEqualTo(1);
        assertThat(future.isDone()).isFalse();

        fake.emit(captureCallback(capture.getRequestAsyncId(), null));
        future.get(5, TimeUnit.SECONDS);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void callbackErrorFailsFutureWithLiveKitExceptionAndClosesBuffer() throws Exception {
        CompletableFuture<Void> future = source.captureFrame(oneSecondFrame(48_000));
        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();

        fake.emit(captureCallback(asyncId, "native capture failed"));
        assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("native capture failed");
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void cancelledFutureStillKeepsBufferAliveUntilLateCallback() throws Exception {
        CompletableFuture<Void> future = source.captureFrame(oneSecondFrame(48_000));
        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();

        assertThat(future.cancel(true)).isTrue();
        assertThat(future.isCancelled()).isTrue();
        // Cancelling the Java future must not release memory native may still read.
        assertThat(fake.openBufferCount()).isEqualTo(1);

        fake.emit(captureCallback(asyncId, null));
        awaitCondition("late callback closes native buffer", () -> fake.openBufferCount() == 0);
    }

    @Test
    void callerTimeoutAndCompleteExceptionallyDoNotReleaseNativeBufferEarly() throws Exception {
        CompletableFuture<Void> timed = source.captureFrame(oneSecondFrame(48_000));
        long timedAsyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        timed.orTimeout(10, TimeUnit.MILLISECONDS);
        awaitCondition("returned capture future times out", timed::isCompletedExceptionally);
        assertThat(fake.openBufferCount()).isEqualTo(1);
        assertThat(fake.lastBuffer().closed).isFalse();

        // Even an explicit caller-side failure on the returned copy must not
        // close the native buffer that Rust may still be reading.
        CompletableFuture<Void> externallyFailed =
                source.captureFrame(oneSecondFrame(48_000));
        long failedAsyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        assertThat(externallyFailed.completeExceptionally(
                new IllegalStateException("caller failed"))).isTrue();
        assertThat(fake.openBufferCount()).isEqualTo(2);

        fake.emit(captureCallback(timedAsyncId, null));
        fake.emit(captureCallback(failedAsyncId, null));
        awaitCondition("native callbacks release both buffers",
                () -> fake.openBufferCount() == 0);
    }

    @Test
    void clearQueueIsOrderedWithCaptureSubmissionAndResetsBacklog() throws Exception {
        CountDownLatch captureEntered = new CountDownLatch(1);
        CountDownLatch releaseCapture = new CountDownLatch(1);
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME) {
                captureEntered.countDown();
                awaitLatch(releaseCapture, 5);
            }
        };

        AtomicReference<CompletableFuture<Void>> captureFutureRef = new AtomicReference<>();
        Thread captureThread = new Thread(
                () -> captureFutureRef.set(source.captureFrame(oneSecondFrame(48_000))),
                "capture-submit");
        captureThread.start();
        assertThat(captureEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch clearStarted = new CountDownLatch(1);
        AtomicReference<Throwable> clearError = new AtomicReference<>();
        Thread clearThread = new Thread(() -> {
            clearStarted.countDown();
            try {
                source.clearQueue();
            } catch (Throwable t) {
                clearError.set(t);
            }
        }, "clearing");
        clearThread.start();
        assertThat(clearStarted.await(5, TimeUnit.SECONDS)).isTrue();
        awaitCondition("clearQueue blocks on the capture source lock",
                () -> clearThread.getState() == Thread.State.BLOCKED);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CLEAR_AUDIO_BUFFER)).isZero();

        releaseCapture.countDown();
        captureThread.join(5_000);
        clearThread.join(5_000);
        assertThat(captureThread.isAlive()).isFalse();
        assertThat(clearThread.isAlive()).isFalse();
        assertThat(clearError.get()).isNull();

        int captureIndex = indexOf(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME);
        int clearIndex = indexOf(FfiRequest.MessageCase.CLEAR_AUDIO_BUFFER);
        assertThat(captureIndex).isNotNegative();
        assertThat(clearIndex).isGreaterThan(captureIndex);
        assertThat(source.queuedDurationSeconds()).isZero();
        assertThat(source.waitForPlayout().isDone()).isTrue();

        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        fake.emit(captureCallback(asyncId, null));
        captureFutureRef.get().get(5, TimeUnit.SECONDS);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void waitForPlayoutCompletesWhenEstimateDrains() throws Exception {
        AudioFrame frame = AudioFrame.fromPcm16(new short[4_800], 48_000, 1); // 100 ms
        CompletableFuture<Void> capture = source.captureFrame(frame);
        assertThat(capture.isDone()).isFalse();
        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        fake.emit(captureCallback(asyncId, null));
        capture.get(5, TimeUnit.SECONDS);
        assertThat(source.queuedDurationSeconds()).isPositive();

        CompletableFuture<Void> waiter = source.waitForPlayout();
        assertThat(waiter.isDone()).isFalse();
        CompletableFuture<Void> cancelledCopy = source.waitForPlayout();
        cancelledCopy.cancel(true);

        waiter.get(2, TimeUnit.SECONDS);
        assertThat(source.queuedDurationSeconds()).isZero();
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void clearQueueCompletesWaitingPlayoutFuture() throws Exception {
        AudioFrame frame = AudioFrame.fromPcm16(new short[48_000], 48_000, 1); // 1 s
        CompletableFuture<Void> capture = source.captureFrame(frame);
        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        fake.emit(captureCallback(asyncId, null));
        capture.get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> waiter = source.waitForPlayout();
        assertThat(waiter.isDone()).isFalse();

        source.clearQueue();
        waiter.get(1, TimeUnit.SECONDS);
        assertThat(source.queuedDurationSeconds()).isZero();
        assertThat(fake.requestCount(FfiRequest.MessageCase.CLEAR_AUDIO_BUFFER)).isEqualTo(1);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void closeIsIdempotentCompletesPlayoutAndRejectsCapture() throws Exception {
        CompletableFuture<Void> capture =
                source.captureFrame(AudioFrame.fromPcm16(new short[48_000], 48_000, 1));
        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        fake.emit(captureCallback(asyncId, null));
        capture.get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> waiter = source.waitForPlayout();
        assertThat(waiter.isDone()).isFalse();

        source.close();
        waiter.get(1, TimeUnit.SECONDS);
        assertThat(fake.liveHandles).doesNotContain(SOURCE_HANDLE);
        int drops = countDrops(SOURCE_HANDLE);
        assertThat(drops).isEqualTo(1);

        source.close();
        assertThat(countDrops(SOURCE_HANDLE)).isEqualTo(1);
        assertThat(fake.liveHandles).isEmpty();

        int captureRequestsBefore = fake.requestCount(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME);
        CompletableFuture<Void> afterClose = source.captureFrame((oneSecondFrame(48_000)));
        assertThat(afterClose.isDone()).isTrue();
        assertThat(afterClose.isCompletedExceptionally()).isFalse();
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME))
                .isEqualTo(captureRequestsBefore);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void zeroLengthFrameCompletesWithoutNativeRequest() {
        AudioFrame empty = AudioFrame.create(48_000, 1, 0);
        CompletableFuture<Void> future = source.captureFrame(empty);
        assertThat(future.isDone()).isTrue();
        assertThat(future.isCompletedExceptionally()).isFalse();
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)).isZero();
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void constructorRejectsInvalidGeometryAndMissingHandle() {
        assertThatThrownBy(() -> new AudioSource(runtime, 0, 1, 1000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AudioSource(runtime, 48_000, 0, 1000))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AudioSource(runtime, 48_000, 1, -1))
                .isInstanceOf(IllegalArgumentException.class);
        fake.requestHandler = request -> FfiResponse.newBuilder()
                .setNewAudioSource(NewAudioSourceResponse.newBuilder()
                        .setSource(OwnedAudioSource.newBuilder()
                                .setHandle(FfiOwnedHandle.newBuilder().setId(0L))
                                .setInfo(AudioSourceInfo.newBuilder()
                                        .setType(AudioSourceType.AUDIO_SOURCE_NATIVE))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        assertThatThrownBy(() -> new AudioSource(runtime, 48_000, 1, 1000))
                .isInstanceOf(LiveKitException.class);
    }

    @Test
    void transportSubmissionFailureOnFirstCaptureDoesNotStickWaitForPlayout() throws Exception {
        // Simulate a transport-level submission failure: the fake transport
        // throws while handling CAPTURE_AUDIO_FRAME. sendAsyncRequest catches
        // this and fails the operation future on the application executor,
        // which triggers the whenComplete rollback path inline.
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME) {
                throw new IllegalStateException("simulated synchronous transport failure");
            }
        };

        CompletableFuture<Void> future = source.captureFrame(oneSecondFrame(48_000));
        assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);

        // Root-cause regression: a failed first submission must not leave an
        // orphaned joinFuture that waitForPlayout() would block on forever.
        awaitCondition("playout rolled back after submission failure",
                () -> source.queuedDurationSeconds() == 0.0);
        CompletableFuture<Void> waiter = source.waitForPlayout();
        assertThat(waiter.isDone()).isTrue();
        waiter.get(1, TimeUnit.SECONDS);
        awaitCondition("buffer released after submission failure",
                () -> fake.openBufferCount() == 0);
    }

    @Test
    void asynchronousCaptureFailureRollsBackPhantomPlayoutDuration() throws Exception {
        AudioFrame frame = AudioFrame.fromPcm16(new short[48_000], 48_000, 1); // 1 s
        CompletableFuture<Void> future = source.captureFrame(frame);
        assertThat(source.queuedDurationSeconds()).isPositive();

        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        fake.emit(captureCallback(asyncId, "native capture failed"));

        assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("native capture failed");

        // Root-cause regression: the async failure must roll back the
        // optimistic playout contribution instead of leaving phantom time.
        awaitCondition("playout estimate rolled back after async failure",
                () -> source.queuedDurationSeconds() == 0.0);
        assertThat(source.waitForPlayout().isDone()).isTrue();
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void clearQueueInvalidatesPendingAsyncFailureRollback() throws Exception {
        // First capture in epoch N.
        CompletableFuture<Void> staleFuture = source.captureFrame(oneSecondFrame(48_000));
        long staleAsyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        assertThat(source.queuedDurationSeconds()).isPositive();

        // clearQueue bumps the epoch and resets all accounting.
        source.clearQueue();
        assertThat(source.queuedDurationSeconds()).isZero();

        // Second capture in epoch N+1.
        CompletableFuture<Void> freshFuture = source.captureFrame(
                AudioFrame.fromPcm16(new short[4_800], 48_000, 1)); // 100 ms
        long freshAsyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        double freshDuration = source.queuedDurationSeconds();
        assertThat(freshDuration).isPositive();

        // Late failure from the OLD epoch must not corrupt the NEW accounting.
        fake.emit(captureCallback(staleAsyncId, "late failure from cleared generation"));
        assertThatThrownBy(() -> staleFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);
        assertThat(source.queuedDurationSeconds()).isPositive();

        // Clean up the fresh capture.
        fake.emit(captureCallback(freshAsyncId, null));
        freshFuture.get(5, TimeUnit.SECONDS);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void asynchronousFailureOfOneCapturePreservesConcurrentCaptureAccounting() throws Exception {
        CompletableFuture<Void> first = source.captureFrame(oneSecondFrame(48_000));
        long firstAsyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        CompletableFuture<Void> second = source.captureFrame(oneSecondFrame(48_000));
        long secondAsyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();

        double bothQueued = source.queuedDurationSeconds();
        assertThat(bothQueued).isGreaterThan(1.5);

        // Fail only the first capture; the second capture's ~1 s must remain.
        fake.emit(captureCallback(firstAsyncId, "first capture failed"));
        assertThatThrownBy(() -> first.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);

        awaitCondition("second capture duration preserved after first failure",
                () -> {
                    double remaining = source.queuedDurationSeconds();
                    return remaining > 0.5 && remaining < 1.5;
                });

        fake.emit(captureCallback(secondAsyncId, null));
        second.get(5, TimeUnit.SECONDS);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void closeInvalidatesPendingAsyncFailureRollback() throws Exception {
        CompletableFuture<Void> future = source.captureFrame(oneSecondFrame(48_000));
        long asyncId = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame().getRequestAsyncId();
        assertThat(source.queuedDurationSeconds()).isPositive();

        source.close();
        assertThat(source.queuedDurationSeconds()).isZero();
        assertThat(source.waitForPlayout().isDone()).isTrue();

        // Late failure after close must be a no-op (epoch mismatch + closed).
        fake.emit(captureCallback(asyncId, "late failure after close"));
        assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);
        assertThat(source.queuedDurationSeconds()).isZero();
        assertThat(fake.openBufferCount()).isZero();
    }

    private FfiResponse defaultResponse(FfiRequest request) {
        return switch (request.getMessageCase()) {
            case NEW_AUDIO_SOURCE -> FfiResponse.newBuilder()
                    .setNewAudioSource(NewAudioSourceResponse.newBuilder()
                            .setSource(OwnedAudioSource.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder().setId(SOURCE_HANDLE))
                                    .setInfo(AudioSourceInfo.newBuilder()
                                            .setType(AudioSourceType.AUDIO_SOURCE_NATIVE))
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            case CAPTURE_AUDIO_FRAME -> FfiResponse.newBuilder()
                    .setCaptureAudioFrame(CaptureAudioFrameResponse.newBuilder()
                            .setAsyncId(request.getCaptureAudioFrame().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            case CLEAR_AUDIO_BUFFER -> FfiResponse.newBuilder()
                    .setClearAudioBuffer(ClearAudioBufferResponse.getDefaultInstance())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
    }

    private static AudioFrame oneSecondFrame(int sampleRate) {
        return AudioFrame.fromPcm16(new short[sampleRate], sampleRate, 1);
    }

    private static FfiEvent captureCallback(long asyncId, String error) {
        CaptureAudioFrameCallback.Builder builder =
                CaptureAudioFrameCallback.newBuilder().setAsyncId(asyncId);
        if (error != null) {
            builder.setError(error);
        }
        return FfiEvent.newBuilder()
                .setCaptureAudioFrame(builder.buildPartial())
                .buildPartial();
    }

    private int indexOf(FfiRequest.MessageCase messageCase) {
        for (int i = 0; i < fake.requests.size(); i++) {
            if (fake.requests.get(i).getMessageCase() == messageCase) {
                return i;
            }
        }
        return -1;
    }

    private int countDrops(long handleId) {
        int count = 0;
        for (Long dropped : fake.allDrops) {
            if (dropped == handleId) {
                count++;
            }
        }
        return count;
    }

    private static void awaitLatch(CountDownLatch latch, int seconds) {
        try {
            latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
        }
    }
}
