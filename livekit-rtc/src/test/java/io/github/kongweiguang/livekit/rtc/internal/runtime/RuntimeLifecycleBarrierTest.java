/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.FfiException;
import io.github.kongweiguang.livekit.rtc.FfiPanicException;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioFrameBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.Panic;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomMetadataChanged;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class RuntimeLifecycleBarrierTest {

    @Test
    void panicRacingWithPendingRegistrationStrandsNothingAndLeaksNoHandles() throws Exception {
        FakeTransport fake = new FakeTransport();
        fake.requestHandler = bytes -> publishDataResponse(parseRequest(bytes).getPublishData()
                .getRequestAsyncId());
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        CountDownLatch panicHandlerRan = new CountDownLatch(1);
        runtime.setPanicHandler(error -> panicHandlerRan.countDown());
        FfiHandle adopted = runtime.adoptHandle(700L);
        fake.trackHandle(700L);

        CountDownLatch factoryEntered = new CountDownLatch(1);
        CountDownLatch releaseFactory = new CountDownLatch(1);
        AtomicReference<CompletableFuture<String>> racingFuture = new AtomicReference<>();
        Thread racingSender = new Thread(() -> {
            CompletableFuture<String> future = runtime.sendAsyncRequest(
                    asyncId -> {
                        factoryEntered.countDown();
                        await(releaseFactory);
                        return publishDataRequest(asyncId);
                    },
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> event.getPublishData().getError(),
                    null);
            racingFuture.set(future);
        }, "racing-send-async");
        racingSender.start();

        assertThat(factoryEntered.await(5, TimeUnit.SECONDS)).isTrue();
        // The sender has passed ensureAdmitting() and holds requestGate.readLock()
        // but has not registered its pending operation yet.
        fake.emit(FfiEvent.newBuilder()
                .setPanic(Panic.newBuilder().setMessage("registration race").buildPartial())
                .buildPartial());
        assertThat(panicHandlerRan.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
        assertThat(runtime.pendingOperationCount()).isZero();

        releaseFactory.countDown();
        racingSender.join(5000);
        assertThat(racingSender.isAlive()).isFalse();
        CompletableFuture<String> rejected = racingFuture.get();
        assertThatThrownBy(() -> rejected.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(FfiPanicException.class)
                .hasMessageContaining("registration race");
        assertThat(runtime.pendingOperationCount()).isZero();

        runtime.shutdown();
        assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
        assertThat(fake.disposeCalls).isEqualTo(1);
        assertThat(adopted.state()).isEqualTo(HandleState.INVALIDATED);
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.dropsAfterDispose).isEmpty();
    }

    @Test
    void gracefulShutdownWaitsForAdmittedMemoryAccessBeforeDispose() throws Exception {
        FakeTransport fake = new FakeTransport();
        CountDownLatch readEntered = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch allocateEntered = new CountDownLatch(1);
        CountDownLatch releaseAllocate = new CountDownLatch(1);
        fake.readMemoryHandler = (address, length) -> {
            readEntered.countDown();
            await(releaseRead);
            return new byte[] {1, 2, 3, 4};
        };
        fake.allocateHandler = bytes -> {
            allocateEntered.countDown();
            await(releaseAllocate);
            return new TestNativeBuffer(bytes.length);
        };
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());

        AtomicReference<byte[]> readResult = new AtomicReference<>();
        Thread reader = new Thread(() -> readResult.set(runtime.readMemory(0x1000L, 4)), "reader");
        reader.start();
        AtomicReference<NativeBuffer> bufferResult = new AtomicReference<>();
        Thread allocator = new Thread(
                () -> bufferResult.set(runtime.allocateBuffer(new byte[] {9})), "allocator");
        allocator.start();
        assertThat(readEntered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(allocateEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch shutdownFinished = new CountDownLatch(1);
        Thread shutdownThread = new Thread(() -> {
            runtime.shutdown();
            shutdownFinished.countDown();
        }, "shutdown");
        shutdownThread.start();
        awaitState(runtime, RuntimeState.CLOSING);
        assertThat(shutdownFinished.await(150, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(fake.disposeCalls).isZero();

        releaseRead.countDown();
        reader.join(5000);
        assertThat(reader.isAlive()).isFalse();
        assertThat(readResult.get()).containsExactly(1, 2, 3, 4);
        assertThat(fake.disposeCalls).isZero();

        releaseAllocate.countDown();
        allocator.join(5000);
        assertThat(allocator.isAlive()).isFalse();
        assertThat(bufferResult.get()).isNotNull();
        assertThat(shutdownFinished.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
        assertThat(fake.disposeCalls).isEqualTo(1);

        int readsBefore = fake.readMemoryCalls.get();
        int allocBefore = fake.allocateCalls.get();
        int dropsBefore = fake.dropCalls.get();
        assertThatThrownBy(() -> runtime.readMemory(0x2000L, 2))
                .isInstanceOf(LiveKitException.class);
        assertThatThrownBy(() -> runtime.allocateBuffer(new byte[] {1}))
                .isInstanceOf(LiveKitException.class);
        runtime.dropHandle(999L);
        assertThat(fake.readMemoryCalls.get()).isEqualTo(readsBefore);
        assertThat(fake.allocateCalls.get()).isEqualTo(allocBefore);
        assertThat(fake.dropCalls.get()).isEqualTo(dropsBefore);
        assertThat(fake.dropsAfterDispose).isEmpty();
    }

    @Test
    void panicFailureCleanupWaitsForInFlightRequestAndMemoryReadBeforeDispose() throws Exception {
        FakeTransport fake = new FakeTransport();
        CountDownLatch requestEntered = new CountDownLatch(1);
        CountDownLatch releaseRequest = new CountDownLatch(1);
        CountDownLatch readEntered = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        fake.requestHandler = bytes -> {
            requestEntered.countDown();
            await(releaseRequest);
            return disconnectResponse();
        };
        fake.readMemoryHandler = (address, length) -> {
            readEntered.countDown();
            await(releaseRead);
            return new byte[] {7};
        };
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        CountDownLatch panicHandlerRan = new CountDownLatch(1);
        runtime.setPanicHandler(error -> panicHandlerRan.countDown());

        Thread requester = new Thread(() -> runtime.sendRequest(disconnectRequest()), "requester");
        requester.start();
        Thread reader = new Thread(() -> runtime.readMemory(0x3000L, 1), "reader");
        reader.start();
        assertThat(requestEntered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(readEntered.await(5, TimeUnit.SECONDS)).isTrue();

        fake.emit(FfiEvent.newBuilder()
                .setPanic(Panic.newBuilder().setMessage("memory race").buildPartial())
                .buildPartial());
        assertThat(panicHandlerRan.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
        Thread.sleep(150);
        assertThat(fake.disposeCalls).isZero();

        int readsBefore = fake.readMemoryCalls.get();
        assertThatThrownBy(() -> runtime.readMemory(0x4000L, 1))
                .isInstanceOf(FfiPanicException.class);
        assertThat(fake.readMemoryCalls.get()).isEqualTo(readsBefore);

        releaseRequest.countDown();
        requester.join(5000);
        assertThat(requester.isAlive()).isFalse();
        assertThat(fake.disposeCalls).isZero();
        releaseRead.countDown();
        reader.join(5000);
        assertThat(reader.isAlive()).isFalse();

        runtime.shutdown();
        assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
        assertThat(fake.disposeCalls).isEqualTo(1);
        assertThat(fake.dropsAfterDispose).isEmpty();
    }

    @Test
    void activeRoomAndMediaCallbacksDrainBeforeShutdownAndPanicDispose() throws Exception {
        verifyCallbacksDrainedBeforeDispose(false);
        verifyCallbacksDrainedBeforeDispose(true);
    }

    private void verifyCallbacksDrainedBeforeDispose(boolean panic) throws Exception {
        FakeTransport fake = new FakeTransport();
        fake.requestHandler = bytes -> publishDataResponse(parseRequest(bytes).getPublishData()
                .getRequestAsyncId());
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        CountDownLatch panicHandlerRan = new CountDownLatch(1);
        runtime.setPanicHandler(error -> panicHandlerRan.countDown());
        FfiHandle adopted = runtime.adoptHandle(801L);
        fake.trackHandle(801L);

        CountDownLatch roomEntered = new CountDownLatch(1);
        CountDownLatch releaseRoom = new CountDownLatch(1);
        CountDownLatch mediaEntered = new CountDownLatch(1);
        CountDownLatch releaseMedia = new CountDownLatch(1);
        runtime.registerRoomListener(7L, event -> {
            roomEntered.countDown();
            await(releaseRoom);
        }, error -> { });
        runtime.registerMediaStream(9L, event -> {
            mediaEntered.countDown();
            await(releaseMedia);
        }, error -> { });

        fake.emit(roomMetadataEvent(7L, "blocked"));
        fake.trackHandle(901L);
        fake.emit(audioFrameEvent(9L, 901L));
        assertThat(roomEntered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(mediaEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch done = new CountDownLatch(1);
        if (panic) {
            fake.emit(FfiEvent.newBuilder()
                    .setPanic(Panic.newBuilder().setMessage("callback race").buildPartial())
                    .buildPartial());
            assertThat(panicHandlerRan.await(5, TimeUnit.SECONDS)).isTrue();
        } else {
            Thread shutdown = new Thread(() -> {
                runtime.shutdown();
                done.countDown();
            }, "shutdown");
            shutdown.start();
            awaitState(runtime, RuntimeState.CLOSING);
        }
        Thread.sleep(150);
        assertThat(fake.disposeCalls).isZero();
        assertThat(adopted.state()).isEqualTo(HandleState.OWNED);

        releaseRoom.countDown();
        releaseMedia.countDown();
        if (panic) {
            runtime.shutdown();
        } else {
            assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(runtime.state()).isEqualTo(panic ? RuntimeState.FAILED : RuntimeState.CLOSED);
        assertThat(fake.disposeCalls).isEqualTo(1);
        assertThat(fake.dropsAfterDispose).isEmpty();
    }

    private static FfiRequest parseRequest(byte[] bytes) {
        try {
            return FfiRequest.parseFrom(bytes);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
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

    private static FfiRequest disconnectRequest() {
        return FfiRequest.newBuilder()
                .setDisconnect(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest
                        .newBuilder().setRoomHandle(1L).buildPartial())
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

    private static FfiEvent roomMetadataEvent(long roomHandle, String metadata) {
        return FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder()
                        .setRoomHandle(roomHandle)
                        .setRoomMetadataChanged(RoomMetadataChanged.newBuilder()
                                .setMetadata(metadata)
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent audioFrameEvent(long streamHandle, long ownedHandleId) {
        OwnedAudioFrameBuffer frame = OwnedAudioFrameBuffer.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder().setId(ownedHandleId).build())
                .setInfo(AudioFrameBufferInfo.newBuilder()
                        .setDataPtr(0L)
                        .setNumChannels(1)
                        .setSampleRate(48_000)
                        .setSamplesPerChannel(480)
                        .build())
                .build();
        return FfiEvent.newBuilder()
                .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setFrameReceived(AudioFrameReceived.newBuilder()
                                .setFrame(frame)
                                .build())
                        .build())
                .build();
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch timed out");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void awaitState(FfiRuntime runtime, RuntimeState expected) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (runtime.state() != expected && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(runtime.state()).isEqualTo(expected);
    }

    private static final class TestNativeBuffer implements NativeBuffer {
        private final int length;

        private TestNativeBuffer(int length) {
            this.length = length;
        }

        @Override
        public long address() {
            return 0x1000L;
        }

        @Override
        public int length() {
            return length;
        }

        @Override
        public void close() {
        }
    }

    private static final class FakeTransport implements FfiTransport {

        volatile Consumer<byte[]> callback;
        volatile Function<byte[], byte[]> requestHandler =
                bytes -> disconnectResponse();
        volatile Function<byte[], NativeBuffer> allocateHandler =
                bytes -> new TestNativeBuffer(bytes.length);
        volatile ReadMemoryHandler readMemoryHandler = (address, length) -> new byte[length];

        int initializeCalls;
        int disposeCalls;
        volatile boolean disposed;
        final AtomicInteger allocateCalls = new AtomicInteger();
        final AtomicInteger readMemoryCalls = new AtomicInteger();
        final AtomicInteger dropCalls = new AtomicInteger();
        final List<Long> drops = new CopyOnWriteArrayList<>();
        final List<Long> dropsAfterDispose = new CopyOnWriteArrayList<>();
        final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();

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
            this.initializeCalls++;
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            return requestHandler.apply(requestBytes);
        }

        @Override
        public NativeBuffer allocateBuffer(byte[] bytes) {
            allocateCalls.incrementAndGet();
            if (disposed) {
                throw new IllegalStateException("disposed");
            }
            return allocateHandler.apply(bytes);
        }

        @Override
        public byte[] readMemory(long address, int length) {
            readMemoryCalls.incrementAndGet();
            if (disposed) {
                throw new IllegalStateException("disposed");
            }
            return readMemoryHandler.read(address, length);
        }

        @Override
        public boolean dropHandle(long handleId) {
            dropCalls.incrementAndGet();
            if (disposed) {
                dropsAfterDispose.add(handleId);
                return false;
            }
            liveHandles.remove(handleId);
            drops.add(handleId);
            return true;
        }

        @Override
        public void dispose() {
            disposeCalls++;
            disposed = true;
            liveHandles.clear();
        }
    }

    @FunctionalInterface
    private interface ReadMemoryHandler {
        byte[] read(long address, int length);
    }
}
