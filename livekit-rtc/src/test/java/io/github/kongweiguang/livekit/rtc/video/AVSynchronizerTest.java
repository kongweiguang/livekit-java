/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioTestSupport;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureAudioFrameResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceType;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class AVSynchronizerTest {

    private static final long AUDIO_HANDLE = 5401L;
    private static final long VIDEO_HANDLE = 5402L;

    private VideoTestFakeTransport fake;
    private FfiRuntime runtime;
    private AudioSource audioSource;
    private VideoSource videoSource;
    private AVSynchronizer sync;

    @BeforeEach
    void setUp() {
        fake = new VideoTestFakeTransport();
        fake.trackHandle(AUDIO_HANDLE);
        fake.trackHandle(VIDEO_HANDLE);
        fake.requestHandler = this::defaultResponse;
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        audioSource = AudioTestSupport.source(runtime, 48_000, 1, 1000);
        videoSource = new VideoSource(runtime, 4, 3);
    }

    @AfterEach
    void tearDown() {
        if (sync != null) {
            sync.close();
        }
        if (videoSource != null) {
            videoSource.close();
        }
        if (audioSource != null) {
            audioSource.close();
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
    void captureAudioDelegatesAndVideoPacingCapturesInOrderWithActualFps() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        // Audio capture delegates to AudioSource and resolves on its native callback.
        AudioFrame audio = AudioFrame.fromPcm16(new short[] {1, 2, 3}, 48_000, 1);
        CompletableFuture<Void> audioFuture = sync.captureAudio(audio);
        assertThat(audioFuture.isDone()).isFalse();
        var captureAudio = fake.lastRequest(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME)
                .getCaptureAudioFrame();
        assertThat(captureAudio.getSourceHandle()).isEqualTo(AUDIO_HANDLE);
        assertThat(captureAudio.getBuffer().getSampleRate()).isEqualTo(48_000);
        assertThat(captureAudio.getBuffer().getSamplesPerChannel()).isEqualTo(3);
        fake.emit(FfiEvent.newBuilder()
                .setCaptureAudioFrame(CaptureAudioFrameCallback.newBuilder()
                        .setAsyncId(captureAudio.getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
        audioFuture.get(2, TimeUnit.SECONDS);

        VideoFrame frame1 = videoFrame(1);
        VideoFrame frame2 = videoFrame(2);
        VideoFrame frame3 = videoFrame(3);
        sync.captureVideo(frame1, 1_000L, VideoRotation.ROTATION_90);
        sync.captureVideo(frame2, 2_000L);
        sync.captureVideo(frame3, 3_000L, VideoRotation.ROTATION_270);

        awaitCondition("three video frames captured",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 3);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);

        List<FfiRequest> captures = fake.requests.stream()
                .filter(request -> request.getMessageCase()
                        == FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .toList();
        assertThat(captures).hasSize(3);
        assertThat(captures.get(0).getCaptureVideoFrame().getTimestampUs()).isEqualTo(1_000L);
        assertThat(captures.get(1).getCaptureVideoFrame().getTimestampUs()).isEqualTo(2_000L);
        assertThat(captures.get(2).getCaptureVideoFrame().getTimestampUs()).isEqualTo(3_000L);
        assertThat(captures.get(0).getCaptureVideoFrame().getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_90);
        assertThat(captures.get(1).getCaptureVideoFrame().getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_0);
        assertThat(captures.get(2).getCaptureVideoFrame().getRotation())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation
                        .VIDEO_ROTATION_270);
        assertThat(captures).allSatisfy(request -> {
            assertThat(request.getCaptureVideoFrame().getSourceHandle())
                    .isEqualTo(VIDEO_HANDLE);
            assertThat(request.getCaptureVideoFrame().getBuffer().getWidth()).isEqualTo(4);
            assertThat(request.getCaptureVideoFrame().getBuffer().getHeight()).isEqualTo(3);
        });

        assertThat(pacer.awaitedDeadlines).hasSize(2);
        long interval = pacer.awaitedDeadlines.get(0) - pacer.initialNanos;
        assertThat(pacer.awaitedDeadlines.get(1) - pacer.awaitedDeadlines.get(0))
                .isEqualTo(interval);
        assertThat(interval).isEqualTo(100_000_000L);
        assertThat(sync.actualFps()).isCloseTo(10.0, org.assertj.core.data.Offset.offset(1e-6));
        sync.reset();
        assertThat(sync.actualFps()).isZero();
    }

    @Test
    void clearQueueDropsQueuedAndInFlightVideoViaGeneration() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        pacer.blockNextAwait();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        sync.captureVideo(videoFrame(1), 100L);
        sync.captureVideo(videoFrame(2), 200L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();

        sync.clearQueue();
        pacer.releaseBlockedAwait();
        awaitCondition("first captured frame remains, pending frame skipped",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 1);
        // Ensure the worker had a chance to observe the generation mismatch.
        pumpUntil(() -> sync.waitForPlayout().isDone());
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)).isEqualTo(1);
        assertThat(fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .getCaptureVideoFrame().getTimestampUs()).isEqualTo(100L);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CLEAR_AUDIO_BUFFER)).isEqualTo(1);

        sync.captureVideo(videoFrame(3), 300L);
        awaitCondition("new frame captured after clear",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 2);
        sync.waitForPlayout().get(2, TimeUnit.SECONDS);
        assertThat(fake.lastRequest(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME)
                .getCaptureVideoFrame().getTimestampUs()).isEqualTo(300L);
    }

    @Test
    void closeIsIdempotentCompletesWaitersAndLeavesSourcesOpen() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        pacer.blockNextAwait();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);

        sync.captureVideo(videoFrame(1), 10L);
        sync.captureVideo(videoFrame(2), 20L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> waiting = sync.waitForPlayout();

        sync.close();
        assertThat(waiting.get(2, TimeUnit.SECONDS)).isNull();
        assertThat(fake.liveHandles).contains(AUDIO_HANDLE, VIDEO_HANDLE);
        sync.close();
        assertThat(fake.liveHandles).contains(AUDIO_HANDLE, VIDEO_HANDLE);

        int videoRequests = fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME);
        sync.captureVideo(videoFrame(3), 30L);
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME))
                .isEqualTo(videoRequests);

        int audioRequests = fake.requestCount(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME);
        CompletableFuture<Void> afterClose =
                sync.captureAudio(AudioFrame.fromPcm16(new short[] {1}, 48_000, 1));
        assertThat(afterClose.isDone()).isTrue();
        assertThat(afterClose.isCompletedExceptionally()).isFalse();
        assertThat(fake.requestCount(FfiRequest.MessageCase.CAPTURE_AUDIO_FRAME))
                .isEqualTo(audioRequests);
        assertThat(fake.openBufferCount()).isZero();
    }

    @Test
    void reentrantDrainContinuationRunsOffLockAndCanCallBackIntoSynchronizer() throws Exception {
        ControllablePacer pacer = new ControllablePacer();
        sync = new AVSynchronizer(
                audioSource, videoSource, 10.0, 100.0, 300.0, pacer);
        pacer.blockNextAwait();
        sync.captureVideo(videoFrame(1), 1_000L);
        sync.captureVideo(videoFrame(2), 2_000L);
        assertThat(pacer.awaitEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> drained = sync.waitForPlayout();
        assertThat(drained.isDone()).isFalse();
        CountDownLatch continuationDone = new CountDownLatch(1);
        AtomicReference<Throwable> continuationError = new AtomicReference<>();
        AtomicReference<String> continuationThread = new AtomicReference<>();
        drained.thenRun(() -> {
            continuationThread.set(Thread.currentThread().getName());
            try {
                // Re-enter the synchronizer from the inline continuation: enqueue
                // another frame and block waiting for its drain completion. If
                // completion ran while holding the lock on the pacing worker this
                // would deadlock.
                sync.captureVideo(videoFrame(3), 3_000L);
                sync.waitForPlayout().get(2, TimeUnit.SECONDS);
                assertThat(sync.actualFps()).isNotNaN();
                sync.reset();
            } catch (Throwable t) {
                continuationError.set(t);
            } finally {
                continuationDone.countDown();
            }
        });

        pacer.releaseBlockedAwait();
        assertThat(continuationDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(continuationError.get()).isNull();
        assertThat(continuationThread.get()).startsWith("livekit-av-sync-drain");
        awaitCondition("nested frame captured",
                () -> fake.requestCount(FfiRequest.MessageCase.CAPTURE_VIDEO_FRAME) == 3);
    }

    @Test
    void constructorValidatesPacingAndQueueParameters() {
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, 0.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, -5.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AVSynchronizer(audioSource, videoSource, 30.0, -1.0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private FfiResponse defaultResponse(FfiRequest request) {
        return switch (request.getMessageCase()) {
            case NEW_AUDIO_SOURCE -> FfiResponse.newBuilder()
                    .setNewAudioSource(NewAudioSourceResponse.newBuilder()
                            .setSource(OwnedAudioSource.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder()
                                            .setId(AUDIO_HANDLE))
                                    .setInfo(io.github.kongweiguang.livekit.rtc.internal.proto
                                            .AudioSourceInfo.newBuilder()
                                            .setType(io.github.kongweiguang.livekit.rtc.internal
                                                    .proto.AudioSourceType.AUDIO_SOURCE_NATIVE)
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            case NEW_VIDEO_SOURCE -> FfiResponse.newBuilder()
                    .setNewVideoSource(NewVideoSourceResponse.newBuilder()
                            .setSource(OwnedVideoSource.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder()
                                            .setId(VIDEO_HANDLE))
                                    .setInfo(VideoSourceInfo.newBuilder()
                                            .setType(VideoSourceType.VIDEO_SOURCE_NATIVE)
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            case CAPTURE_AUDIO_FRAME -> FfiResponse.newBuilder()
                    .setCaptureAudioFrame(CaptureAudioFrameResponse.newBuilder()
                            .setAsyncId(request.getCaptureAudioFrame().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
    }

    private static VideoFrame videoFrame(int seed) {
        byte[] data = new byte[48];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (seed + i);
        }
        return new VideoFrame(4, 3, VideoBufferType.RGBA, data);
    }

    private static void pumpUntil(BooleanSupplier condition) {
        awaitCondition("condition", condition);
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

    /**
     * Deterministic pacer that advances its virtual clock to each requested
     * deadline. A test can arm a one-shot blocking latch to hold a frame at
     * its pacing wait without sleeping.
     */
    private static final class ControllablePacer implements AVSynchronizer.Pacer {

        final long initialNanos = 1_000_000_000L;
        final AtomicLong now = new AtomicLong(initialNanos);
        final List<Long> awaitedDeadlines = new CopyOnWriteArrayList<>();
        final AtomicBoolean blockArmed = new AtomicBoolean();
        volatile CountDownLatch awaitEntered = new CountDownLatch(1);
        volatile CountDownLatch awaitRelease = new CountDownLatch(1);

        void blockNextAwait() {
            awaitEntered = new CountDownLatch(1);
            awaitRelease = new CountDownLatch(1);
            blockArmed.set(true);
        }

        void releaseBlockedAwait() {
            awaitRelease.countDown();
        }

        @Override
        public long nanoTime() {
            return now.get();
        }

        @Override
        public void awaitUntil(long deadlineNanos) throws InterruptedException {
            awaitedDeadlines.add(deadlineNanos);
            if (blockArmed.compareAndSet(true, false)) {
                awaitEntered.countDown();
                awaitRelease.await();
            }
            now.accumulateAndGet(deadlineNanos, Math::max);
        }
    }
}
