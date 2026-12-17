/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.FfiPanicException;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.PanicHandler;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioFrameBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.Panic;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoRotation;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.resource.HandleState;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class FfiRuntimeTest {

    @Test
    void fullLifecycleNewRunningClosingClosedWithHooksAndIdempotentShutdown() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        FfiRuntime runtime = new FfiRuntime(fake, FfiRuntime.Config.defaults());

        assertThat(runtime.state()).isEqualTo(RuntimeState.NEW);
        assertThat(fake.initializeCalls).isZero();

        runtime.start();
        assertThat(runtime.state()).isEqualTo(RuntimeState.RUNNING);
        assertThat(fake.initializeCalls).isEqualTo(1);
        assertThat(fake.captureLogs).isTrue();
        assertThat(fake.sdk).isEqualTo("java");
        assertThat(fake.sdkVersion).isNotBlank();

        AtomicReference<RuntimeState> hookObservedState = new AtomicReference<>();
        CountDownLatch secondHookRan = new CountDownLatch(1);
        AtomicBoolean removedHookRan = new AtomicBoolean();
        runtime.registerShutdownHook(() -> {
            hookObservedState.set(runtime.state());
            throw new IllegalStateException("hook failure must be isolated");
        });
        runtime.registerShutdownHook(secondHookRan::countDown);
        AutoCloseable removed = runtime.registerShutdownHook(() -> removedHookRan.set(true));
        removed.close();

        runtime.shutdown();

        assertThat(hookObservedState.get()).isEqualTo(RuntimeState.CLOSING);
        assertThat(secondHookRan.getCount()).isZero();
        assertThat(removedHookRan).isFalse();
        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
        assertThat(fake.disposeCalls).isEqualTo(1);

        runtime.shutdown();
        assertThat(fake.disposeCalls).isEqualTo(1);
        assertNoLeakedHandles(fake);
    }

    @Test
    void shutdownOfNeverStartedRuntimeIsSafeAndDoesNotDisposeTransport() {
        FakeFfiTransport fake = new FakeFfiTransport();
        FfiRuntime runtime = new FfiRuntime(fake, FfiRuntime.Config.defaults());

        runtime.shutdown();

        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
        assertThat(fake.initializeCalls).isZero();
        assertThat(fake.disposeCalls).isZero();
        assertNoLeakedHandles(fake);
    }

    @Test
    void liveKitRtcShutdownIsSafeWhenSingletonNeverStarted() {
        LiveKitRtc.shutdown();
        LiveKitRtc.setPanicHandler(null);
    }

    @Test
    void controlEventsAreDispatchedInStrictFifoOrderOffControlThread() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            int count = 50;
            List<String> received = new CopyOnWriteArrayList<>();
            List<String> callbackThreads = new CopyOnWriteArrayList<>();
            CountDownLatch allReceived = new CountDownLatch(count);
            runtime.registerRoomListener(7L, roomEvent -> {
                received.add(roomEvent.getRoomMetadataChanged().getMetadata());
                callbackThreads.add(Thread.currentThread().getName());
                allReceived.countDown();
            }, error -> { });

            for (int i = 0; i < count; i++) {
                fake.emit(roomMetadataEvent(7L, "m" + i));
            }

            assertThat(allReceived.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(received).hasSize(count);
            for (int i = 0; i < count; i++) {
                assertThat(received.get(i)).isEqualTo("m" + i);
            }
            assertThat(callbackThreads).allMatch(name -> name.startsWith("livekit-ffi-app-"));
            assertThat(callbackThreads).doesNotContain("livekit-ffi-control");
        } finally {
            runtime.shutdown();
        }
        assertNoLeakedHandles(fake);
    }

    @Test
    void asyncFutureMapperAndContinuationRunOffControlDispatcherThread() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        fake.requestHandler = bytes -> {
            FfiRequest request = parseRequest(bytes);
            long asyncId = request.getPublishData().getRequestAsyncId();
            return FfiResponse.newBuilder()
                    .setPublishData(PublishDataResponse.newBuilder()
                            .setAsyncId(asyncId)
                            .buildPartial())
                    .buildPartial()
                    .toByteArray();
        };
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            AtomicReference<String> mapperThread = new AtomicReference<>();
            CountDownLatch continuationLatch = new CountDownLatch(1);
            AtomicReference<String> continuationThread = new AtomicReference<>();
            AtomicReference<String> resultValue = new AtomicReference<>();

            CompletableFuture<String> future = runtime.sendAsyncRequest(
                    asyncId -> publishDataRequest(asyncId),
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> {
                        mapperThread.set(Thread.currentThread().getName());
                        return event.getPublishData().getError();
                    },
                    null);
            future.whenComplete((result, error) -> {
                resultValue.set(result);
                continuationThread.set(Thread.currentThread().getName());
                continuationLatch.countDown();
            });

            fake.emit(publishDataCallback(1L, "done"));

            assertThat(continuationLatch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(resultValue).hasValue("done");
            assertThat(mapperThread.get()).startsWith("livekit-ffi-app-");
            assertThat(continuationThread.get()).startsWith("livekit-ffi-app-");
            assertThat(mapperThread.get()).isNotEqualTo("livekit-ffi-control");
            assertThat(continuationThread.get()).isNotEqualTo("livekit-ffi-control");
            assertThat(runtime.pendingOperationCount()).isZero();
        } finally {
            runtime.shutdown();
        }
        assertNoLeakedHandles(fake);
    }

    @Test
    void synchronousEarlyCallbackBeforeResponseReturnsCompletesCorrectly() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        CountDownLatch mapperDone = new CountDownLatch(1);
        fake.requestHandler = bytes -> {
            FfiRequest request = parseRequest(bytes);
            long asyncId = request.getPublishData().getRequestAsyncId();
            fake.emit(publishDataCallback(asyncId, "early"));
            try {
                if (!mapperDone.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("mapper did not run before response");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return FfiResponse.newBuilder()
                    .setPublishData(PublishDataResponse.newBuilder()
                            .setAsyncId(asyncId)
                            .buildPartial())
                    .buildPartial()
                    .toByteArray();
        };
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            CompletableFuture<String> future = runtime.sendAsyncRequest(
                    FfiRuntimeTest::publishDataRequest,
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> {
                        mapperDone.countDown();
                        return event.getPublishData().getError();
                    },
                    null);

            assertThat(future.get(5, TimeUnit.SECONDS)).isEqualTo("early");
            assertThat(runtime.pendingOperationCount()).isZero();
        } finally {
            runtime.shutdown();
        }
        assertNoLeakedHandles(fake);
    }

    @Test
    void panicTransitionsToTerminalFailedFailsPendingAndNotifiesRegistrations() throws Exception {
        CountDownLatch panicHandlerLatch = new CountDownLatch(1);
        AtomicReference<FfiPanicException> panicSeen = new AtomicReference<>();
        AtomicReference<String> panicThread = new AtomicReference<>();
        PanicHandler handler = error -> {
            panicSeen.set(error);
            panicThread.set(Thread.currentThread().getName());
            panicHandlerLatch.countDown();
        };
        LiveKitRtc.setPanicHandler(handler);

        FakeFfiTransport fake = new FakeFfiTransport();
        fake.requestHandler = bytes -> {
            FfiRequest request = parseRequest(bytes);
            long asyncId = request.getPublishData().getRequestAsyncId();
            return FfiResponse.newBuilder()
                    .setPublishData(PublishDataResponse.newBuilder()
                            .setAsyncId(asyncId)
                            .buildPartial())
                    .buildPartial()
                    .toByteArray();
        };
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            FfiHandle adopted = runtime.adoptHandle(500L);
            fake.trackHandle(500L);

            CountDownLatch roomFailureLatch = new CountDownLatch(1);
            CountDownLatch mediaFailureLatch = new CountDownLatch(1);
            AtomicReference<Throwable> roomFailure = new AtomicReference<>();
            AtomicReference<Throwable> mediaFailure = new AtomicReference<>();
            runtime.registerRoomListener(5L, event -> { }, error -> {
                roomFailure.set(error);
                roomFailureLatch.countDown();
            });
            runtime.registerMediaStream(9L, event -> { }, error -> {
                mediaFailure.set(error);
                mediaFailureLatch.countDown();
            });

            CompletableFuture<String> pending = runtime.sendAsyncRequest(
                    FfiRuntimeTest::publishDataRequest,
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> event.getPublishData().getError(),
                    null);
            assertThat(runtime.pendingOperationCount()).isEqualTo(1);

            fake.emit(FfiEvent.newBuilder()
                    .setPanic(Panic.newBuilder().setMessage("native boom").buildPartial())
                    .buildPartial());

            assertThat(panicHandlerLatch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
            assertThat(panicSeen.get())
                    .isInstanceOf(FfiPanicException.class)
                    .hasMessageContaining("native boom");
            assertThat(panicThread.get()).startsWith("livekit-ffi-app-");
            assertThat(panicThread.get()).isNotEqualTo("livekit-ffi-control");

            assertThat(roomFailureLatch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(mediaFailureLatch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(roomFailure.get()).isInstanceOf(FfiPanicException.class);
            assertThat(mediaFailure.get()).isInstanceOf(FfiPanicException.class);

            assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FfiPanicException.class);
            assertThat(runtime.pendingOperationCount()).isZero();

            assertThatThrownBy(() -> runtime.sendRequest(disconnectRequest()))
                    .isInstanceOf(FfiPanicException.class)
                    .hasMessageContaining("native boom");

            CompletableFuture<FfiEvent> rejectedAsync = runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setDisconnect(DisconnectRequest.newBuilder()
                                    .setRoomHandle(1L)
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.DISCONNECT,
                    response -> response.getDisconnect().getAsyncId(),
                    event -> event,
                    null);
            assertThatThrownBy(() -> rejectedAsync.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FfiPanicException.class);

            runtime.shutdown();
            assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
            assertThat(fake.disposeCalls).isEqualTo(1);
            assertThat(adopted.state()).isEqualTo(HandleState.INVALIDATED);
            adopted.close();
            assertThat(fake.allDrops).isEmpty();
        } finally {
            runtime.shutdown();
            LiveKitRtc.setPanicHandler(null);
        }
        assertNoLeakedHandles(fake);
    }

    @Test
    void controlIngressOverflowTransitionsToTerminalFailed() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        fake.requestHandler = bytes -> {
            FfiRequest request = parseRequest(bytes);
            long asyncId = request.getPublishData().getRequestAsyncId();
            return FfiResponse.newBuilder()
                    .setPublishData(PublishDataResponse.newBuilder()
                            .setAsyncId(asyncId)
                            .buildPartial())
                    .buildPartial()
                    .toByteArray();
        };
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            CompletableFuture<String> pending = runtime.sendAsyncRequest(
                    FfiRuntimeTest::publishDataRequest,
                    FfiEvent.MessageCase.PUBLISH_DATA,
                    response -> response.getPublishData().getAsyncId(),
                    event -> event.getPublishData().getError(),
                    null);
            assertThat(runtime.pendingOperationCount()).isEqualTo(1);

            runtime.handleControlOverflow();

            assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
            assertThat(runtime.pendingOperationCount()).isZero();
            assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(FfiPanicException.class)
                    .hasMessageContaining("overflow");
            assertThatThrownBy(() -> runtime.sendRequest(disconnectRequest()))
                    .isInstanceOf(FfiPanicException.class)
                    .hasMessageContaining("overflow");
            runtime.shutdown();
            assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
            assertThat(fake.disposeCalls).isEqualTo(1);
        } finally {
            runtime.shutdown();
        }
        assertNoLeakedHandles(fake);
    }

    @Test
    void shutdownWaitsForInFlightRequestAndInvalidatesHandlesBeforeDispose() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        CountDownLatch requestEntered = new CountDownLatch(1);
        CountDownLatch releaseRequest = new CountDownLatch(1);
        CountDownLatch requestFinished = new CountDownLatch(1);
        fake.requestHandler = bytes -> {
            requestEntered.countDown();
            try {
                if (!releaseRequest.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("request was not released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return FfiResponse.newBuilder()
                    .setDisconnect(DisconnectResponse.newBuilder()
                            .setAsyncId(0L)
                            .buildPartial())
                    .buildPartial()
                    .toByteArray();
        };
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        FfiHandle handle = runtime.adoptHandle(777L);
        fake.trackHandle(777L);

        Thread requester = new Thread(() -> {
            try {
                runtime.sendRequest(disconnectRequest());
            } finally {
                requestFinished.countDown();
            }
        }, "requester");
        requester.start();
        assertThat(requestEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch shutdownFinished = new CountDownLatch(1);
        Thread shutdownThread = new Thread(() -> {
            runtime.shutdown();
            shutdownFinished.countDown();
        }, "shutdown");
        shutdownThread.start();

        awaitState(runtime, RuntimeState.CLOSING);
        assertThat(shutdownFinished.await(150, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(fake.disposeCalls).isZero();
        assertThat(handle.state()).isEqualTo(HandleState.OWNED);

        assertThatThrownBy(() -> runtime.sendRequest(disconnectRequest()))
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("not running");

        releaseRequest.countDown();
        assertThat(requestFinished.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(shutdownFinished.await(5, TimeUnit.SECONDS)).isTrue();

        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
        assertThat(fake.disposeCalls).isEqualTo(1);
        assertThat(handle.state()).isEqualTo(HandleState.INVALIDATED);
        handle.close();
        assertThat(fake.allDrops).isEmpty();
        assertThat(fake.dropsAfterDispose).isEmpty();
    }

    @Test
    void unregisteredRoomAndMediaEventsDropOwnedHandles() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            fake.trackHandle(101L);
            fake.emit(participantConnectedEvent(7L, 101L));
            assertThat(fake.drops.poll(5, TimeUnit.SECONDS)).isEqualTo(101L);

            fake.trackHandle(102L);
            fake.emit(audioFrameEvent(9L, 102L));
            assertThat(fake.drops.poll(5, TimeUnit.SECONDS)).isEqualTo(102L);

            fake.trackHandle(103L);
            fake.emit(videoFrameEvent(10L, 103L));
            assertThat(fake.drops.poll(5, TimeUnit.SECONDS)).isEqualTo(103L);

            // Closed room listener subscription also causes owned handles to be dropped.
            AutoCloseable subscription = runtime.registerRoomListener(8L, event -> { }, error -> { });
            subscription.close();
            fake.trackHandle(104L);
            fake.emit(participantConnectedEvent(8L, 104L));
            assertThat(fake.drops.poll(5, TimeUnit.SECONDS)).isEqualTo(104L);
        } finally {
            runtime.shutdown();
        }
        assertNoLeakedHandles(fake);
    }

    @Test
    void registeredRoomAndMediaListenersReceiveEventsOffControlThreadAndOwnHandles() throws Exception {
        FakeFfiTransport fake = new FakeFfiTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        try {
            CountDownLatch roomEventLatch = new CountDownLatch(1);
            AtomicReference<String> roomThread = new AtomicReference<>();
            AtomicReference<Long> roomHandleSeen = new AtomicReference<>();
            AutoCloseable roomSub = runtime.registerRoomListener(7L, roomEvent -> {
                roomThread.set(Thread.currentThread().getName());
                roomHandleSeen.set(roomEvent.getParticipantConnected().getInfo().getHandle().getId());
                roomEventLatch.countDown();
            }, error -> { });
            fake.trackHandle(201L);
            fake.emit(participantConnectedEvent(7L, 201L));
            assertThat(roomEventLatch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(roomHandleSeen).hasValue(201L);
            assertThat(roomThread.get()).startsWith("livekit-ffi-app-");
            assertThat(roomThread.get()).isNotEqualTo("livekit-ffi-control");
            assertThat(fake.drops).isEmpty();

            FfiHandle roomOwned = runtime.adoptHandle(201L);
            roomOwned.close();
            assertThat(fake.drops.poll(5, TimeUnit.SECONDS)).isEqualTo(201L);
            roomSub.close();

            CountDownLatch mediaLatch = new CountDownLatch(1);
            AtomicReference<String> mediaThread = new AtomicReference<>();
            AutoCloseable mediaSub = runtime.registerMediaStream(9L, event -> {
                mediaThread.set(Thread.currentThread().getName());
                mediaLatch.countDown();
            }, error -> { });
            fake.trackHandle(202L);
            fake.emit(audioFrameEvent(9L, 202L));
            assertThat(mediaLatch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(mediaThread.get()).startsWith("livekit-ffi-app-");
            assertThat(mediaThread.get()).isNotEqualTo("livekit-ffi-control");
            assertThat(fake.drops).isEmpty();

            FfiHandle mediaOwned = runtime.adoptHandle(202L);
            mediaOwned.close();
            assertThat(fake.drops.poll(5, TimeUnit.SECONDS)).isEqualTo(202L);
            mediaSub.close();
        } finally {
            runtime.shutdown();
        }
        assertNoLeakedHandles(fake);
    }

    private static FfiRequest parseRequest(byte[] bytes) {
        try {
            return FfiRequest.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("failed to parse request", e);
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
                .setDisconnect(DisconnectRequest.newBuilder()
                        .setRoomHandle(1L)
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent publishDataCallback(long asyncId, String error) {
        return FfiEvent.newBuilder()
                .setPublishData(PublishDataCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .setError(error)
                        .buildPartial())
                .buildPartial();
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

    private static FfiEvent participantConnectedEvent(long roomHandle, long ownedHandleId) {
        OwnedParticipant participant = OwnedParticipant.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder()
                        .setId(ownedHandleId)
                        .build())
                .setInfo(ParticipantInfo.newBuilder()
                        .setSid("sid")
                        .setName("name")
                        .setIdentity("identity")
                        .setState(ParticipantState.PARTICIPANT_STATE_JOINED)
                        .setMetadata("")
                        .setKind(ParticipantKind.PARTICIPANT_KIND_STANDARD)
                        .setDisconnectReason(DisconnectReason.UNKNOWN_REASON)
                        .setJoinedAt(0L)
                        .setClientProtocol(1)
                        .build())
                .build();
        return FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder()
                        .setRoomHandle(roomHandle)
                        .setParticipantConnected(ParticipantConnected.newBuilder()
                                .setInfo(participant)
                                .build())
                        .build())
                .build();
    }

    private static FfiEvent audioFrameEvent(long streamHandle, long ownedHandleId) {
        OwnedAudioFrameBuffer frame = OwnedAudioFrameBuffer.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder()
                        .setId(ownedHandleId)
                        .build())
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

    private static FfiEvent videoFrameEvent(long streamHandle, long ownedHandleId) {
        OwnedVideoBuffer buffer = OwnedVideoBuffer.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder()
                        .setId(ownedHandleId)
                        .build())
                .setInfo(VideoBufferInfo.newBuilder()
                        .setType(VideoBufferType.RGBA)
                        .setWidth(2)
                        .setHeight(2)
                        .setDataPtr(0L)
                        .build())
                .build();
        return FfiEvent.newBuilder()
                .setVideoStreamEvent(VideoStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setFrameReceived(VideoFrameReceived.newBuilder()
                                .setBuffer(buffer)
                                .setTimestampUs(0L)
                                .setRotation(VideoRotation.VIDEO_ROTATION_0)
                                .build())
                        .build())
                .build();
    }

    private static void awaitState(FfiRuntime runtime, RuntimeState expected) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (runtime.state() != expected && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(runtime.state()).isEqualTo(expected);
    }

    private static void assertNoLeakedHandles(FakeFfiTransport fake) {
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.dropsAfterDispose).isEmpty();
    }

    private static final class FakeFfiTransport implements FfiTransport {

        volatile Consumer<byte[]> callback;
        volatile Function<byte[], byte[]> requestHandler = bytes -> {
            try {
                return FfiResponse.getDefaultInstance().toByteArray();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        };

        int initializeCalls;
        boolean captureLogs;
        String sdk;
        String sdkVersion;
        int disposeCalls;
        volatile boolean disposed;

        final BlockingQueue<Long> drops = new LinkedBlockingQueue<>();
        final List<Long> allDrops = new CopyOnWriteArrayList<>();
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
            this.captureLogs = captureLogs;
            this.sdk = sdk;
            this.sdkVersion = sdkVersion;
            this.initializeCalls++;
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            return requestHandler.apply(requestBytes);
        }

        @Override
        public boolean dropHandle(long handleId) {
            if (handleId == 0L) {
                return false;
            }
            if (disposed) {
                dropsAfterDispose.add(handleId);
                return false;
            }
            liveHandles.remove(handleId);
            allDrops.add(handleId);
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
}
