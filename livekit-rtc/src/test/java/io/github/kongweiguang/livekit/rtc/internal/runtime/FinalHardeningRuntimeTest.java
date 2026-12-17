/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataResponse;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.resource.HandleState;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class FinalHardeningRuntimeTest {

    @Test
    void boundedMediaLaneConcurrentAwaitIdleDrainAndCloseNeverDeadlocks() throws Exception {
        ExecutorService lanes = Executors.newCachedThreadPool();
        ExecutorService callers = Executors.newFixedThreadPool(6);
        try {
            TestTransport transport = new TestTransport();
            for (int round = 0; round < 80; round++) {
                BoundedMediaLane lane = new BoundedMediaLane(
                        4, lanes::execute, transport, event -> { }, error -> { }, null, null);
                CountDownLatch start = new CountDownLatch(1);
                Future<?> waiter1 = callers.submit(() -> await(start, lane));
                Future<?> waiter2 = callers.submit(() -> await(start, lane));
                Future<?> producer = callers.submit(() -> {
                    awaitLatch(start);
                    for (int i = 0; i < 24; i++) {
                        lane.offer(frameEvent(1L));
                    }
                });
                Future<?> closer = callers.submit(() -> {
                    awaitLatch(start);
                    Thread.yield();
                    lane.close();
                });
                start.countDown();
                waiter1.get(5, TimeUnit.SECONDS);
                waiter2.get(5, TimeUnit.SECONDS);
                producer.get(5, TimeUnit.SECONDS);
                closer.get(5, TimeUnit.SECONDS);
                lane.close();
                lane.awaitIdle();
                assertThat(lane.isIdle()).isTrue();
            }
        } finally {
            callers.shutdownNow();
            lanes.shutdownNow();
            assertThat(callers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(lanes.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void failImmediatelyFollowedByCloseBeforeWorkerRunsIsIdle() throws Exception {
        TestTransport transport = new TestTransport();
        List<Runnable> pending = new CopyOnWriteArrayList<>();
        BoundedMediaLane lane = new BoundedMediaLane(
                4, pending::add, transport, event -> { }, error -> { }, null, null);

        lane.fail(new IllegalStateException("terminal failure"));
        assertThat(pending).hasSize(1);
        assertThat(lane.isIdle()).isFalse();

        lane.close();
        assertThat(lane.isIdle()).isTrue();
        ExecutorService waiter = Executors.newSingleThreadExecutor();
        try {
            Future<?> idle = waiter.submit(lane::awaitIdle);
            idle.get(2, TimeUnit.SECONDS);
        } finally {
            waiter.shutdownNow();
        }
        // A stale queued drain task must exit cleanly after close.
        pending.forEach(Runnable::run);
        lane.close();
        assertThat(lane.isIdle()).isTrue();
    }

    @Test
    void preAbiTransportFailureLeavesConsumingHandleOwned() throws Exception {
        TestTransport transport = new TestTransport();
        transport.failBeforeAbi = true;
        FfiRuntime runtime = FfiRuntime.create(transport, FfiRuntime.Config.defaults());
        try {
            FfiHandle syncHandle = runtime.adoptHandle(8101L);
            transport.trackHandle(8101L);
            assertThatThrownBy(() -> runtime.sendConsumingRequest(
                    syncHandle, handleId -> FfiRequest.newBuilder()
                            .setDisconnect(DisconnectRequest.newBuilder()
                                    .setRoomHandle(handleId)
                                    .buildPartial())
                            .buildPartial()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("pre-abi failure");
            assertThat(syncHandle.state()).isEqualTo(HandleState.OWNED);
            assertThat(runtime.pendingOperationCount()).isZero();

            FfiHandle asyncHandle = runtime.adoptHandle(8102L);
            transport.trackHandle(8102L);
            CompletableFuture<String> failed = runtime.sendConsumingAsyncRequest(
                    asyncHandle,
                    (asyncId, handleId) -> FfiRequest.newBuilder()
                            .setPublishData(PublishDataRequest.newBuilder()
                                    .setLocalParticipantHandle(handleId)
                                    .setDataPtr(0L)
                                    .setDataLen(0L)
                                    .setReliable(true)
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> event.getPublishData().getError(),
                    null);
            assertThatThrownBy(() -> failed.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("pre-abi failure");
            assertThat(asyncHandle.state()).isEqualTo(HandleState.OWNED);
            assertThat(runtime.pendingOperationCount()).isZero();
            assertThat(transport.beforeNativeCalls.get()).isZero();

            // Still individually closeable and dropped exactly once.
            syncHandle.close();
            asyncHandle.close();
            assertThat(syncHandle.state()).isEqualTo(HandleState.CLOSED);
            assertThat(asyncHandle.state()).isEqualTo(HandleState.CLOSED);
            assertThat(transport.drops).containsExactlyInAnyOrder(8101L, 8102L);
        } finally {
            runtime.shutdown();
        }
    }

    @Test
    void shutdownCalledInsideSerialLaneTaskReturnsWithoutSelfDeadlock() throws Exception {
        TestTransport transport = new TestTransport();
        FfiRuntime runtime = FfiRuntime.create(transport, FfiRuntime.Config.defaults());
        SerialExecutor lane = runtime.newSerialExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        lane.execute(() -> {
            entered.countDown();
            runtime.shutdown();
            returned.countDown();
        });
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(returned.await(5, TimeUnit.SECONDS)).isTrue();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (runtime.state() != RuntimeState.CLOSED && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
        assertThat(transport.disposeCalls.get()).isEqualTo(1);
    }

    private static FfiEvent frameEvent(long streamHandle) {
        return FfiEvent.newBuilder()
                .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .buildPartial())
                .buildPartial();
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch timed out");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void await(CountDownLatch latch, BoundedMediaLane lane) {
        awaitLatch(latch);
        lane.awaitIdle();
    }

    private static final class TestTransport implements FfiTransport {

        private volatile Consumer<byte[]> callback;
        volatile boolean failBeforeAbi;
        final AtomicInteger beforeNativeCalls = new AtomicInteger();
        final AtomicInteger disposeCalls = new AtomicInteger();
        final List<Long> drops = new CopyOnWriteArrayList<>();
        final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();
        volatile boolean disposed;

        void trackHandle(long handleId) {
            liveHandles.add(handleId);
        }

        @Override
        public void initialize(
                Consumer<byte[]> eventCallback, boolean captureLogs, String sdk, String sdkVersion) {
            this.callback = eventCallback;
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            FfiRequest request;
            try {
                request = FfiRequest.parseFrom(requestBytes);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            if (request.getMessageCase() == FfiRequest.MessageCase.PUBLISH_DATA) {
                return FfiResponse.newBuilder()
                        .setPublishData(PublishDataResponse.newBuilder()
                                .setAsyncId(request.getPublishData().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial()
                        .toByteArray();
            }
            if (request.getMessageCase() == FfiRequest.MessageCase.DISCONNECT) {
                return FfiResponse.newBuilder()
                        .setDisconnect(DisconnectResponse.newBuilder()
                                .setAsyncId(request.getDisconnect().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial()
                        .toByteArray();
            }
            return FfiResponse.getDefaultInstance().toByteArray();
        }

        @Override
        public byte[] request(byte[] requestBytes, Runnable beforeNativeCall) {
            if (failBeforeAbi) {
                throw new IllegalStateException("pre-abi failure");
            }
            beforeNativeCall.run();
            beforeNativeCalls.incrementAndGet();
            byte[] response = request(requestBytes);
            FfiRequest request;
            try {
                request = FfiRequest.parseFrom(requestBytes);
            } catch (Exception e) {
                return response;
            }
            if (request.getMessageCase() == FfiRequest.MessageCase.DISCONNECT
                    && callback != null) {
                callback.accept(FfiEvent.newBuilder()
                        .setDisconnect(DisconnectCallback.newBuilder()
                                .setAsyncId(request.getDisconnect().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial()
                        .toByteArray());
            }
            return response;
        }

        @Override
        public NativeBuffer allocateBuffer(byte[] bytes) {
            throw new UnsupportedOperationException();
        }

        @Override
        public byte[] readMemory(long address, int length) {
            return new byte[length];
        }

        @Override
        public boolean dropHandle(long handleId) {
            if (handleId == 0L || disposed) {
                return false;
            }
            drops.add(handleId);
            return liveHandles.remove(handleId);
        }

        @Override
        public void dispose() {
            disposed = true;
            disposeCalls.incrementAndGet();
        }
    }
}
