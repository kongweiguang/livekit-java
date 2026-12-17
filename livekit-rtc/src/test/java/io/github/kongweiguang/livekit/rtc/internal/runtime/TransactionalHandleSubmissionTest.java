/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.FfiException;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataCallback;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class TransactionalHandleSubmissionTest {

    @Test
    void admissionRejectionKeepsDirectHandleOwnedAndCloseDropsIt() {
        RecordingTransport fake = new RecordingTransport();
        FfiRuntime runtime = new FfiRuntime(fake, FfiRuntime.Config.defaults());
        assertThat(runtime.state()).isEqualTo(RuntimeState.NEW);
        FfiHandle handle = new FfiHandle(501L, fake);
        fake.trackHandle(501L);
        AtomicBoolean syncFactoryRan = new AtomicBoolean();

        assertThatThrownBy(() -> runtime.sendConsumingRequest(handle, handleId -> {
            syncFactoryRan.set(true);
            return disconnectRequest(handleId);
        })).isInstanceOf(LiveKitException.class);
        assertThat(syncFactoryRan).isFalse();
        assertThat(fake.requestCalls.get()).isZero();
        assertThat(handle.state()).isEqualTo(HandleState.OWNED);

        CompletableFuture<Void> rejectedAsync = runtime.sendConsumingAsyncRequest(
                handle,
                (asyncId, handleId) -> disconnectRequest(handleId),
                FfiEvent.MessageCase.DISCONNECT,
                response -> response.getDisconnect().getAsyncId(),
                event -> null,
                null);
        assertThatThrownBy(() -> rejectedAsync.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class);
        assertThat(handle.state()).isEqualTo(HandleState.OWNED);

        handle.close();
        assertThat(handle.state()).isEqualTo(HandleState.CLOSED);
        assertThat(fake.drops).containsExactly(501L);
        assertThat(fake.requestCalls.get()).isZero();
    }

    @Test
    void requestFactoryFailureKeepsHandleOwnedAndCloseDropsIt() {
        RecordingTransport fake = new RecordingTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            FfiHandle handle = runtime.adoptHandle(502L);
            fake.trackHandle(502L);
            AtomicLong seenHandleId = new AtomicLong();

            assertThatThrownBy(() -> runtime.sendConsumingRequest(handle, handleId -> {
                seenHandleId.set(handleId);
                throw new IllegalStateException("factory boom");
            })).isInstanceOf(IllegalStateException.class).hasMessage("factory boom");
            assertThat(seenHandleId).hasValue(502L);
            assertThat(fake.requestCalls.get()).isZero();
            assertThat(handle.state()).isEqualTo(HandleState.OWNED);
            assertThat(runtime.pendingOperationCount()).isZero();

            CompletableFuture<Void> rejectedAsync = runtime.sendConsumingAsyncRequest(
                    handle,
                    (asyncId, handleId) -> {
                        throw new IllegalStateException("async factory boom");
                    },
                    FfiEvent.MessageCase.DISCONNECT,
                    response -> response.getDisconnect().getAsyncId(),
                    event -> null,
                    null);
            assertThatThrownBy(() -> rejectedAsync.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("async factory boom");
            assertThat(handle.state()).isEqualTo(HandleState.OWNED);
            assertThat(runtime.pendingOperationCount()).isZero();
            assertThat(fake.requestCalls.get()).isZero();

            handle.close();
            assertThat(fake.drops).containsExactly(502L);
        } finally {
            runtime.shutdown();
        }
    }

    @Test
    void fullPendingRegistryRejectsAsyncConsumingSubmissionWithoutConsumingHandle()
            throws Exception {
        RecordingTransport fake = new RecordingTransport();
        fake.requestHandler = bytes -> {
            FfiRequest request = parseRequest(bytes);
            return publishDataResponse(request.getPublishData().getRequestAsyncId());
        };
        FfiRuntime runtime = FfiRuntime.create(
                fake, FfiRuntime.Config.builder().maxPendingOperations(1).build());
        try {
            CompletableFuture<String> saturating = runtime.sendAsyncRequest(
                    TransactionalHandleSubmissionTest::publishDataRequest,
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> event.getPublishData().getError(),
                    null);
            assertThat(runtime.pendingOperationCount()).isEqualTo(1);

            FfiHandle handle = runtime.adoptHandle(503L);
            fake.trackHandle(503L);
            AtomicBoolean asyncFactoryRan = new AtomicBoolean();
            CompletableFuture<Void> rejected = runtime.sendConsumingAsyncRequest(
                    handle,
                    (asyncId, handleId) -> {
                        asyncFactoryRan.set(true);
                        return disconnectRequest(handleId);
                    },
                    FfiEvent.MessageCase.DISCONNECT,
                    response -> response.getDisconnect().getAsyncId(),
                    event -> null,
                    null);
            assertThatThrownBy(() -> rejected.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(LiveKitException.class)
                    .hasMessageContaining("Maximum outstanding");
            assertThat(asyncFactoryRan).isTrue();
            assertThat(handle.state()).isEqualTo(HandleState.OWNED);
            assertThat(fake.requests).hasSize(1);
            assertThat(runtime.pendingOperationCount()).isEqualTo(1);

            handle.close();
            assertThat(fake.drops).containsExactly(503L);

            // Complete the saturating operation so shutdown observes zero pending.
            fake.emit(FfiEvent.newBuilder()
                    .setPublishData(PublishDataCallback.newBuilder()
                            .setAsyncId(1L)
                            .setError("done")
                            .buildPartial())
                    .buildPartial());
            assertThat(saturating.get(5, TimeUnit.SECONDS)).isEqualTo("done");
            assertThat(runtime.pendingOperationCount()).isZero();
        } finally {
            runtime.shutdown();
        }
    }

    @Test
    void submittedRequestsConsumeHandleExactlyOnceWithoutDoubleDrop() throws Exception {
        RecordingTransport fake = new RecordingTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            FfiHandle syncHandle = runtime.adoptHandle(601L);
            fake.trackHandle(601L);
            fake.requestHandler = bytes -> {
                assertThat(syncHandle.state()).isEqualTo(HandleState.CONSUMED);
                return disconnectResponse();
            };
            FfiResponse response = runtime.sendConsumingRequest(
                    syncHandle, TransactionalHandleSubmissionTest::disconnectRequest);
            assertThat(response.hasDisconnect()).isTrue();
            assertThat(syncHandle.state()).isEqualTo(HandleState.CONSUMED);
            assertThat(fake.requestCalls.get()).isEqualTo(1);

            FfiHandle asyncHandle = runtime.adoptHandle(602L);
            fake.trackHandle(602L);
            AtomicLong seenAsyncId = new AtomicLong();
            AtomicLong seenHandleId = new AtomicLong();
            fake.requestHandler = bytes -> {
                FfiRequest request = parseRequest(bytes);
                seenAsyncId.set(request.getPublishData().getRequestAsyncId());
                return publishDataResponse(request.getPublishData().getRequestAsyncId());
            };
            CompletableFuture<String> asyncFuture = runtime.sendConsumingAsyncRequest(
                    asyncHandle,
                    (asyncId, handleId) -> {
                        assertThat(asyncHandle.state()).isEqualTo(HandleState.OWNED);
                        seenHandleId.set(handleId);
                        return publishDataRequest(asyncId);
                    },
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    responseMessage -> responseMessage.getPublishData().getAsyncId(),
                    event -> event.getPublishData().getError(),
                    null);
            assertThat(seenHandleId).hasValue(602L);
            assertThat(asyncHandle.state()).isEqualTo(HandleState.CONSUMED);
            fake.emit(FfiEvent.newBuilder()
                    .setPublishData(PublishDataCallback.newBuilder()
                            .setAsyncId(seenAsyncId.get())
                            .setError("ok")
                            .buildPartial())
                    .buildPartial());
            assertThat(asyncFuture.get(5, TimeUnit.SECONDS)).isEqualTo("ok");
            assertThat(runtime.pendingOperationCount()).isZero();

            syncHandle.close();
            asyncHandle.close();
            assertThat(syncHandle.state()).isEqualTo(HandleState.CONSUMED);
            assertThat(asyncHandle.state()).isEqualTo(HandleState.CONSUMED);
            assertThat(fake.drops).isEmpty();
            assertThat(fake.liveHandles).contains(601L, 602L);
        } finally {
            runtime.shutdown();
        }
    }

    @Test
    void transportFailureAfterConsumptionLeavesHandleConsumedToAvoidDoubleFree()
            throws Exception {
        RecordingTransport fake = new RecordingTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            FfiHandle handle = runtime.adoptHandle(603L);
            fake.trackHandle(603L);
            fake.requestHandler = bytes -> {
                throw new FfiException("Native livekit-ffi rejected request (INVALID_HANDLE)");
            };

            assertThatThrownBy(() -> runtime.sendConsumingRequest(
                    handle, TransactionalHandleSubmissionTest::disconnectRequest))
                    .isInstanceOf(FfiException.class);
            assertThat(handle.state()).isEqualTo(HandleState.CONSUMED);
            handle.close();
            assertThat(fake.drops).isEmpty();

            FfiHandle asyncHandle = runtime.adoptHandle(604L);
            fake.trackHandle(604L);
            CompletableFuture<Void> future = runtime.sendConsumingAsyncRequest(
                    asyncHandle,
                    (asyncId, handleId) -> disconnectRequest(handleId),
                    FfiEvent.MessageCase.DISCONNECT,
                    response -> response.getDisconnect().getAsyncId(),
                    event -> null,
                    null);
            assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FfiException.class);
            assertThat(asyncHandle.state()).isEqualTo(HandleState.CONSUMED);
            assertThat(runtime.pendingOperationCount()).isZero();
            asyncHandle.close();
            assertThat(fake.drops).isEmpty();
        } finally {
            runtime.shutdown();
        }
    }

    @Test
    void orderedCallbackSeamRunsOnControlThreadBeforeUserCompletion() throws Exception {
        RecordingTransport fake = new RecordingTransport();
        fake.requestHandler = bytes -> publishDataResponse(parseRequest(bytes).getPublishData()
                .getRequestAsyncId());
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            List<String> order = new CopyOnWriteArrayList<>();
            CountDownLatch orderedRan = new CountDownLatch(1);
            CountDownLatch completed = new CountDownLatch(1);
            CompletableFuture<String> future = runtime.sendAsyncRequest(
                    TransactionalHandleSubmissionTest::publishDataRequest,
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> event.getPublishData().getError(),
                    null,
                    event -> {
                        order.add("ordered:" + Thread.currentThread().getName());
                        orderedRan.countDown();
                    });
            future.whenComplete((value, error) -> {
                order.add("future:" + Thread.currentThread().getName());
                completed.countDown();
            });
            fake.emit(FfiEvent.newBuilder()
                    .setPublishData(PublishDataCallback.newBuilder()
                            .setAsyncId(1L)
                            .setError("ordered")
                            .buildPartial())
                    .buildPartial());
            assertThat(orderedRan.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(completed.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(future.get(5, TimeUnit.SECONDS)).isEqualTo("ordered");
            assertThat(order).hasSize(2);
            assertThat(order.get(0)).isEqualTo("ordered:livekit-ffi-control");
            assertThat(order.get(1)).startsWith("future:livekit-ffi-app-");
        } finally {
            runtime.shutdown();
        }
    }

    private static FfiRequest parseRequest(byte[] bytes) {
        try {
            return FfiRequest.parseFrom(bytes);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static FfiRequest disconnectRequest(long roomHandle) {
        return FfiRequest.newBuilder()
                .setDisconnect(DisconnectRequest.newBuilder()
                        .setRoomHandle(roomHandle)
                        .buildPartial())
                .buildPartial();
    }

    private static FfiRequest publishDataRequest(long asyncId) {
        return FfiRequest.newBuilder()
                .setPublishData(PublishDataRequest.newBuilder()
                        .setLocalParticipantHandle(1L)
                        .setDataPtr(0L)
                        .setDataLen(0L)
                        .setReliable(true)
                        .setRequestAsyncId(asyncId)
                        .buildPartial())
                .buildPartial();
    }

    private static byte[] publishDataResponse(long asyncId) {
        try {
            return FfiResponse.newBuilder()
                    .setPublishData(PublishDataResponse.newBuilder()
                            .setAsyncId(asyncId)
                            .buildPartial())
                    .buildPartial()
                    .toByteArray();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] disconnectResponse() {
        try {
            return FfiResponse.newBuilder()
                    .setDisconnect(DisconnectResponse.newBuilder()
                            .setAsyncId(0L)
                            .buildPartial())
                    .buildPartial()
                    .toByteArray();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static final class RecordingTransport implements FfiTransport {

        volatile Consumer<byte[]> callback;
        volatile Function<byte[], byte[]> requestHandler =
                bytes -> disconnectResponse();
        final List<FfiRequest> requests = new CopyOnWriteArrayList<>();
        final List<Long> drops = new CopyOnWriteArrayList<>();
        final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();
        final AtomicInteger requestCalls = new AtomicInteger();
        volatile boolean disposed;

        void trackHandle(long handleId) {
            liveHandles.add(handleId);
        }

        void emit(FfiEvent event) {
            Consumer<byte[]> current = callback;
            if (current == null) {
                throw new IllegalStateException("transport not initialized");
            }
            current.accept(event.toByteArray());
        }

        @Override
        public void initialize(
                Consumer<byte[]> eventCallback, boolean captureLogs, String sdk, String sdkVersion) {
            this.callback = eventCallback;
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            requestCalls.incrementAndGet();
            requests.add(parseRequest(requestBytes));
            return requestHandler.apply(requestBytes);
        }

        @Override
        public boolean dropHandle(long handleId) {
            if (disposed) {
                return false;
            }
            liveHandles.remove(handleId);
            drops.add(handleId);
            return true;
        }

        @Override
        public void dispose() {
            disposed = true;
            liveHandles.clear();
        }
    }
}
