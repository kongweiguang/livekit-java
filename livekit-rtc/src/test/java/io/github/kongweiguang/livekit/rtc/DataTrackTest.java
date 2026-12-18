/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.github.kongweiguang.livekit.rtc.data.DataTrackFrame;
import io.github.kongweiguang.livekit.rtc.data.DataTrackInfo;
import io.github.kongweiguang.livekit.rtc.data.DataTrackStream;
import io.github.kongweiguang.livekit.rtc.data.LocalDataTrack;
import io.github.kongweiguang.livekit.rtc.data.PushFrameException;
import io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack;
import io.github.kongweiguang.livekit.rtc.data.SubscribeDataTrackException;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamReadResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackIsPublishedResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackTryPushRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackTryPushError;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackTryPushErrorCode;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackTryPushResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackUnpublishResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedDataTrackStream;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedLocalDataTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRemoteDataTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantDisconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RemoteDataTrackIsPublishedResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.SubscribeDataTrackError;
import io.github.kongweiguang.livekit.rtc.internal.proto.SubscribeDataTrackErrorCode;
import io.github.kongweiguang.livekit.rtc.internal.proto.SubscribeDataTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SubscribeDataTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.RuntimeState;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class DataTrackTest {

    private static final long ROOM_HANDLE = 5200L;
    private static final long LOCAL_HANDLE = 5201L;
    private static final long STREAM_HANDLE = 5300L;

    private Phase5TestSupport.FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;
    private volatile boolean published = true;
    private volatile boolean pushFails;
    private volatile long nextStreamHandle = STREAM_HANDLE;

    @BeforeEach
    void setUp() {
        fake = new Phase5TestSupport.FakeFfiTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = new Room(runtime);
        fake.responder = this::respond;
    }

    @AfterEach
    void tearDown() {
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.unexpectedDrops).as("unexpected drops").isEmpty();
    }

    private FfiResponse respond(FfiRequest request) {
        return switch (request.getMessageCase()) {
            case SUBSCRIBE_DATA_TRACK -> {
                long streamHandle = nextStreamHandle;
                nextStreamHandle += 100L;
                fake.trackHandle(streamHandle);
                yield FfiResponse.newBuilder()
                        .setSubscribeDataTrack(SubscribeDataTrackResponse.newBuilder()
                                .setStream(OwnedDataTrackStream.newBuilder()
                                        .setHandle(Phase5TestSupport.handle(streamHandle))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial();
            }
            case DATA_TRACK_STREAM_READ -> FfiResponse.newBuilder()
                    .setDataTrackStreamRead(DataTrackStreamReadResponse.getDefaultInstance())
                    .buildPartial();
            case LOCAL_DATA_TRACK_TRY_PUSH -> FfiResponse.newBuilder()
                    .setLocalDataTrackTryPush(pushFails
                            ? LocalDataTrackTryPushResponse.newBuilder()
                                    .setError(LocalDataTrackTryPushError.newBuilder()
                                            .setCode(LocalDataTrackTryPushErrorCode
                                                    .LOCAL_DATA_TRACK_TRY_PUSH_ERROR_CODE_QUEUE_FULL)
                                            .setMessage("queue-full")
                                            .buildPartial())
                                    .buildPartial()
                            : LocalDataTrackTryPushResponse.getDefaultInstance())
                    .buildPartial();
            case LOCAL_DATA_TRACK_IS_PUBLISHED -> FfiResponse.newBuilder()
                    .setLocalDataTrackIsPublished(LocalDataTrackIsPublishedResponse.newBuilder()
                            .setIsPublished(published)
                            .buildPartial())
                    .buildPartial();
            case LOCAL_DATA_TRACK_UNPUBLISH -> FfiResponse.newBuilder()
                    .setLocalDataTrackUnpublish(LocalDataTrackUnpublishResponse
                            .getDefaultInstance())
                    .buildPartial();
            case REMOTE_DATA_TRACK_IS_PUBLISHED -> FfiResponse.newBuilder()
                    .setRemoteDataTrackIsPublished(RemoteDataTrackIsPublishedResponse.newBuilder()
                            .setIsPublished(published)
                            .buildPartial())
                    .buildPartial();
            default -> Phase5TestSupport.FakeFfiTransport.defaultResponse(request);
        };
    }

    @Test
    void localDataTrackPublishPushUnpublishAndClose() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);

        long trackHandle = 5400L;
        fake.trackHandle(trackHandle);
        CompletableFuture<LocalDataTrack> future =
                room.localParticipant().publishDataTrack("telemetry");
        PublishDataTrackRequest publish = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.PUBLISH_DATA_TRACK)
                .getPublishDataTrack();
        assertThat(publish.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(publish.getOptions().getName()).isEqualTo("telemetry");
        assertThat(publish.getRequestAsyncId()).isPositive();

        fake.emit(FfiEvent.newBuilder()
                .setPublishDataTrack(PublishDataTrackCallback.newBuilder()
                        .setAsyncId(publish.getRequestAsyncId())
                        .setTrack(OwnedLocalDataTrack.newBuilder()
                                .setHandle(Phase5TestSupport.handle(trackHandle))
                                .setInfo(protoInfo("sid-track", "telemetry", true))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        LocalDataTrack track = future.get(5, TimeUnit.SECONDS);
        assertThat(track.info()).isEqualTo(new DataTrackInfo("sid-track", "telemetry", true));
        assertThat(track.isPublished()).isTrue();
        published = false;
        assertThat(track.isPublished()).isFalse();
        published = true;

        byte[] payload = "frame-1".getBytes(StandardCharsets.UTF_8);
        track.tryPush(new DataTrackFrame(payload, 1234L));
        LocalDataTrackTryPushRequest pushRequest = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.LOCAL_DATA_TRACK_TRY_PUSH)
                .getLocalDataTrackTryPush();
        assertThat(pushRequest.getTrackHandle()).isEqualTo(trackHandle);
        assertThat(pushRequest.getFrame().getPayload().toByteArray()).isEqualTo(payload);
        assertThat(pushRequest.getFrame().getUserTimestamp()).isEqualTo(1234L);

        // default frame without timestamp leaves field unset
        track.tryPush(new DataTrackFrame(payload, null));
        LocalDataTrackTryPushRequest secondPush = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.LOCAL_DATA_TRACK_TRY_PUSH)
                .getLocalDataTrackTryPush();
        assertThat(secondPush.getFrame().hasUserTimestamp()).isFalse();

        pushFails = true;
        assertThatThrownBy(() -> track.tryPush(new DataTrackFrame(payload, null)))
                .isInstanceOf(PushFrameException.class)
                .satisfies(error -> {
                    PushFrameException pushError = (PushFrameException) error;
                    assertThat(pushError.getMessage()).isEqualTo("queue-full");
                    assertThat(pushError.code()).isEqualTo(LocalDataTrackTryPushErrorCode
                            .LOCAL_DATA_TRACK_TRY_PUSH_ERROR_CODE_QUEUE_FULL.getNumber());
                });

        track.unpublish();
        assertThat(Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.LOCAL_DATA_TRACK_UNPUBLISH)
                .getLocalDataTrackUnpublish().getTrackHandle()).isEqualTo(trackHandle);

        track.close();
        track.close();
        assertThat(fake.liveHandles).doesNotContain(trackHandle);
        assertThat(fake.allDrops.stream().filter(id -> id == trackHandle).count()).isEqualTo(1);
    }

    @Test
    void remoteDataTrackPublishUnpublishEventsAndHandles() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5410L;
        fake.trackHandle(trackHandle);
        List<RemoteDataTrack> publishedTracks = new CopyOnWriteArrayList<>();
        List<String> unpublished = new CopyOnWriteArrayList<>();
        room.onDataTrackPublished(publishedTracks::add);
        room.onDataTrackUnpublished(unpublished::add);

        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setDataTrackPublished(DataTrackPublished.newBuilder()
                        .setTrack(OwnedRemoteDataTrack.newBuilder()
                                .setHandle(Phase5TestSupport.handle(trackHandle))
                                .setInfo(protoInfo("sid-remote", "sensors", false))
                                .setPublisherIdentity("remote")
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("remote data track published",
                () -> publishedTracks.size() == 1);
        RemoteDataTrack track = publishedTracks.get(0);
        assertThat(track.info()).isEqualTo(new DataTrackInfo("sid-remote", "sensors", false));
        assertThat(track.publisherIdentity()).isEqualTo("remote");
        assertThat(track.isPublished()).isTrue();
        assertThat(fake.liveHandles).contains(trackHandle);

        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setDataTrackUnpublished(DataTrackUnpublished.newBuilder()
                        .setSid("sid-remote")
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("remote data track unpublished",
                () -> unpublished.size() == 1);
        assertThat(unpublished).containsExactly("sid-remote");
        assertThat(fake.liveHandles).doesNotContain(trackHandle);
        assertThat(fake.dropsFor(trackHandle)).isEqualTo(1);
        assertThat(track.isPublished()).isFalse();
    }

    @Test
    void dataTrackStreamEarlyFramesBackpressureEosErrorsAndHandles() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5420L;
        fake.trackHandle(trackHandle);
        RemoteDataTrack track = new RemoteDataTrack(
                room, trackHandle, new DataTrackInfo("sid-stream", "stream", false), "remote");

        // Stream 1: early frames emitted during subscribe request before response returns.
        long handle1 = STREAM_HANDLE;
        AtomicBoolean emittedEarly = new AtomicBoolean();
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.SUBSCRIBE_DATA_TRACK
                    && emittedEarly.compareAndSet(false, true)) {
                fake.emit(frameEvent(handle1, new byte[] {1}, 100L));
                fake.emit(frameEvent(handle1, new byte[] {2}, 200L));
            }
        };
        DataTrackStream stream1 = track.subscribe(
                DataTrackStream.Options.builder().bufferSize(0).capacity(5).build());
        SubscribeDataTrackRequest subscribeRequest = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.SUBSCRIBE_DATA_TRACK)
                .getSubscribeDataTrack();
        assertThat(subscribeRequest.getTrackHandle()).isEqualTo(trackHandle);
        assertThat(subscribeRequest.getOptions().getBufferSize()).isEqualTo(1);

        DataTrackFrame first = stream1.nextFrame(Duration.ofSeconds(5)).orElseThrow();
        DataTrackFrame second = stream1.nextFrame(Duration.ofSeconds(5)).orElseThrow();
        assertThat(first.payload()).containsExactly(1);
        assertThat(first.userTimestamp()).isEqualTo(100L);
        assertThat(second.payload()).containsExactly(2);
        assertThat(second.userTimestamp()).isEqualTo(200L);
        stream1.close();
        assertThat(fake.liveHandles).doesNotContain(handle1);

        // Stream 2: bounded queue evicts the oldest frame, EOS error is non-droppable.
        fake.requestHook = null;
        long handle2 = nextStreamHandle;
        DataTrackStream stream2 = track.subscribe(
                DataTrackStream.Options.builder().capacity(2).build());
        int readsBefore = fake.requestCount(FfiRequest.MessageCase.DATA_TRACK_STREAM_READ);
        fake.emit(frameEvent(handle2, new byte[] {10}, null));
        fake.emit(frameEvent(handle2, new byte[] {20}, null));
        fake.emit(frameEvent(handle2, new byte[] {30}, null));
        Phase5TestSupport.awaitCondition("backpressure frames processed",
                () -> fake.requestCount(FfiRequest.MessageCase.DATA_TRACK_STREAM_READ)
                        >= readsBefore + 3);
        assertThat(stream2.nextFrame(Duration.ofSeconds(5)).orElseThrow().payload())
                .containsExactly(20);
        assertThat(stream2.nextFrame(Duration.ofSeconds(5)).orElseThrow().payload())
                .containsExactly(30);
        stream2.close();
        assertThat(fake.liveHandles).doesNotContain(handle2);

        // Stream 3: frame followed by error EOS -> frame preserved, then exception thrown.
        long handle3 = nextStreamHandle;
        DataTrackStream stream3 = track.subscribe(
                DataTrackStream.Options.builder().capacity(1).build());
        fake.emit(frameEvent(handle3, new byte[] {7}, 9L));
        fake.emit(FfiEvent.newBuilder()
                .setDataTrackStreamEvent(DataTrackStreamEvent.newBuilder()
                        .setStreamHandle(handle3)
                        .setEos(DataTrackStreamEOS.newBuilder()
                                .setError(SubscribeDataTrackError.newBuilder()
                                        .setCode(SubscribeDataTrackErrorCode
                                                .SUBSCRIBE_DATA_TRACK_ERROR_CODE_INTERNAL)
                                        .setMessage("stream-broken")
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("stream3 terminal error queued",
                () -> stream3.isEnded() && !fake.liveHandles.contains(handle3));
        assertThat(stream3.nextFrame(Duration.ofSeconds(5)).orElseThrow().payload())
                .containsExactly(7);
        assertThatThrownBy(() -> stream3.nextFrame(Duration.ofSeconds(5)))
                .isInstanceOf(SubscribeDataTrackException.class)
                .satisfies(error -> {
                    SubscribeDataTrackException subError = (SubscribeDataTrackException) error;
                    assertThat(subError.code()).isEqualTo(SubscribeDataTrackErrorCode
                            .SUBSCRIBE_DATA_TRACK_ERROR_CODE_INTERNAL.getNumber());
                    assertThat(subError.getMessage()).isEqualTo("stream-broken");
                });
        stream3.close();
        assertThat(fake.liveHandles).doesNotContain(handle3);

        // Stream 4: clean EOS preserves queued frame, iteration ends cleanly.
        long handle4 = nextStreamHandle;
        DataTrackStream stream4 = track.subscribe(
                DataTrackStream.Options.builder().capacity(1).build());
        fake.emit(frameEvent(handle4, new byte[] {9}, null));
        fake.emit(FfiEvent.newBuilder()
                .setDataTrackStreamEvent(DataTrackStreamEvent.newBuilder()
                        .setStreamHandle(handle4)
                        .setEos(DataTrackStreamEOS.getDefaultInstance())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("stream4 ended",
                () -> stream4.isEnded() && !fake.liveHandles.contains(handle4));
        assertThat(stream4.nextFrame(Duration.ofSeconds(5)).orElseThrow().payload())
                .containsExactly(9);
        assertThat(stream4.nextFrame(Duration.ofSeconds(5))).isEmpty();
        assertThat(stream4.iterator().hasNext()).isFalse();
        stream4.close();

        // Push listener path delivers future frames and isolates exceptions.
        long handle5 = nextStreamHandle;
        DataTrackStream stream5 = track.subscribe();
        List<byte[]> pushed = new CopyOnWriteArrayList<>();
        stream5.onFrame(frame -> {
            throw new IllegalStateException("listener boom");
        });
        stream5.onFrame(frame -> pushed.add(frame.payload()));
        fake.emit(frameEvent(handle5, new byte[] {42}, null));
        Phase5TestSupport.awaitCondition("pushed frame delivered", () -> pushed.size() == 1);
        assertThat(pushed.get(0)).containsExactly(42);
        stream5.close();
        assertThat(fake.liveHandles).doesNotContain(handle5);
    }

    @Test
    void pushOnlyFloodKeepsRetentionBoundedAndDeliversEos() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5425L;
        fake.trackHandle(trackHandle);
        RemoteDataTrack track = new RemoteDataTrack(
                room, trackHandle, new DataTrackInfo("sid-push", "push", false), "remote");
        int capacity = 4;
        DataTrackStream stream = track.subscribe(
                DataTrackStream.Options.builder().capacity(capacity).build());
        long streamHandle = streamHandleForLatestSubscribe();

        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger pushed = new AtomicInteger();
        stream.onFrame(frame -> {
            if (pushed.incrementAndGet() == 1) {
                firstEntered.countDown();
                try {
                    if (!releaseFirst.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("listener release timed out");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        fake.emit(frameEvent(streamHandle, new byte[] {0}, null));
        assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
        for (int i = 1; i < 500; i++) {
            fake.emit(frameEvent(streamHandle, new byte[] {(byte) i}, null));
        }
        // Deterministic FIFO barrier: the single control dispatcher routes
        // media events synchronously into BoundedMediaLane.offer(...) before
        // dequeuing the next FFI event. Waiting for this sentinel RoomEvent
        // listener proves all 499 preceding frame events have already been
        // routed and evicted by the bounded lane while the push listener is
        // still blocked; no timing-based park/sleep is involved.
        CountDownLatch floodDrained = new CountDownLatch(1);
        room.onRoomMetadataChanged((oldMetadata, newMetadata) -> {
            if ("flood-routed".equals(newMetadata)) {
                floodDrained.countDown();
            }
        });
        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setRoomMetadataChanged(RoomMetadataChanged.newBuilder()
                        .setMetadata("flood-routed")
                        .buildPartial())
                .buildPartial());
        assertThat(floodDrained.await(5, TimeUnit.SECONDS)).isTrue();
        releaseFirst.countDown();
        fake.emit(FfiEvent.newBuilder()
                .setDataTrackStreamEvent(DataTrackStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setEos(DataTrackStreamEOS.getDefaultInstance())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("push stream eos delivered after flood",
                () -> stream.isEnded() && !fake.liveHandles.contains(streamHandle));
        assertThat(pushed.get()).isPositive().isLessThanOrEqualTo(capacity + 1);
        // Push-only retention never accumulates the flood in the pull queue.
        assertThat(stream.pollFrame(Duration.ofMillis(20))).isEmpty();
        stream.close();
    }

    @Test
    void laneEvictionReplenishesReadDemandOffControlThreadWithoutStall() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5424L;
        fake.trackHandle(trackHandle);
        RemoteDataTrack track = new RemoteDataTrack(
                room, trackHandle, new DataTrackInfo("sid-lane-evict", "evict", false), "remote");
        List<String> readThreads = new CopyOnWriteArrayList<>();
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.DATA_TRACK_STREAM_READ) {
                readThreads.add(Thread.currentThread().getName());
            }
        };

        long streamHandle = nextStreamHandle;
        DataTrackStream stream = track.subscribe(
                DataTrackStream.Options.builder().capacity(2).build());
        int readsBefore = fake.requestCount(FfiRequest.MessageCase.DATA_TRACK_STREAM_READ);

        CountDownLatch workerBlocked = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        stream.onFrame(frame -> {
            if (frame.payload().length == 1 && frame.payload()[0] == 0) {
                workerBlocked.countDown();
                try {
                    if (!releaseWorker.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("lane worker release timed out");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        // Park the lane worker on a setup frame before the burst enters the lane.
        fake.emit(frameEvent(streamHandle, new byte[] {0}, null));
        assertThat(workerBlocked.await(5, TimeUnit.SECONDS)).isTrue();

        fake.emit(frameEvent(streamHandle, new byte[] {10}, null));
        fake.emit(frameEvent(streamHandle, new byte[] {20}, null));
        fake.emit(frameEvent(streamHandle, new byte[] {30}, null));

        // Capacity 2 overflow definitely evicts 10 in the lane while the worker
        // is still parked; the eviction must replenish read demand off-control.
        Phase5TestSupport.awaitCondition("evicted frame read demand replenished",
                () -> fake.requestCount(FfiRequest.MessageCase.DATA_TRACK_STREAM_READ)
                        >= readsBefore + 1);
        assertThat(fake.requestCount(FfiRequest.MessageCase.DATA_TRACK_STREAM_READ))
                .isEqualTo(readsBefore + 1);

        // Switch to pull retention before releasing the worker so the latest
        // frames 20 and 30 are retained for nextFrame while setup frame 0 is
        // not. pollFrame(Duration.ZERO) also marks pull mode in use.
        assertThat(stream.pollFrame(Duration.ZERO)).isEmpty();
        releaseWorker.countDown();

        Phase5TestSupport.awaitCondition("all frame read demand replenished",
                () -> fake.requestCount(FfiRequest.MessageCase.DATA_TRACK_STREAM_READ)
                        >= readsBefore + 4);
        assertThat(stream.nextFrame(Duration.ofSeconds(5)).orElseThrow().payload())
                .containsExactly(20);
        assertThat(stream.nextFrame(Duration.ofSeconds(5)).orElseThrow().payload())
                .containsExactly(30);
        assertThat(readThreads).noneMatch(name -> name.contains("livekit-ffi-control"));

        stream.close();
        assertThat(fake.liveHandles).doesNotContain(streamHandle);
        assertThat(fake.dropsFor(streamHandle)).isEqualTo(1);
        assertThat(fake.unexpectedDrops).isEmpty();
    }

    @Test
    void isEndedSignalsTerminalImmediatelyWhilePollFrameDrainsBeforeThrowing() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5426L;
        fake.trackHandle(trackHandle);
        RemoteDataTrack track = new RemoteDataTrack(
                room, trackHandle, new DataTrackInfo("sid-drain", "drain", false), "remote");

        // Clean EOS with queued frames: isEnded() true immediately, pollFrame
        // drains all buffered frames before returning empty.
        long handle1 = nextStreamHandle;
        DataTrackStream stream1 = track.subscribe(
                DataTrackStream.Options.builder().capacity(4).build());
        fake.emit(frameEvent(handle1, new byte[] {1}, null));
        fake.emit(frameEvent(handle1, new byte[] {2}, null));
        fake.emit(frameEvent(handle1, new byte[] {3}, null));
        fake.emit(FfiEvent.newBuilder()
                .setDataTrackStreamEvent(DataTrackStreamEvent.newBuilder()
                        .setStreamHandle(handle1)
                        .setEos(DataTrackStreamEOS.getDefaultInstance())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("stream1 eos signaled", stream1::isEnded);
        assertThat(stream1.isEnded()).isTrue();

        List<Byte> drained = new CopyOnWriteArrayList<>();
        while (true) {
            Optional<DataTrackFrame> frame = stream1.pollFrame(Duration.ofSeconds(1));
            if (frame.isPresent()) {
                drained.add(frame.get().payload()[0]);
                continue;
            }
            assertThat(stream1.isEnded()).isTrue();
            break;
        }
        assertThat(drained).containsExactly((byte) 1, (byte) 2, (byte) 3);
        stream1.close();

        // Error EOS with queued frames: isEnded() true immediately, pollFrame
        // drains buffered frames first, then throws SubscribeDataTrackException.
        long handle2 = nextStreamHandle;
        DataTrackStream stream2 = track.subscribe(
                DataTrackStream.Options.builder().capacity(4).build());
        fake.emit(frameEvent(handle2, new byte[] {10}, null));
        fake.emit(frameEvent(handle2, new byte[] {20}, null));
        fake.emit(FfiEvent.newBuilder()
                .setDataTrackStreamEvent(DataTrackStreamEvent.newBuilder()
                        .setStreamHandle(handle2)
                        .setEos(DataTrackStreamEOS.newBuilder()
                                .setError(SubscribeDataTrackError.newBuilder()
                                        .setCode(SubscribeDataTrackErrorCode
                                                .SUBSCRIBE_DATA_TRACK_ERROR_CODE_INTERNAL)
                                        .setMessage("terminal-after-drain")
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("stream2 terminal signaled", stream2::isEnded);
        assertThat(stream2.isEnded()).isTrue();

        // Buffered frames are drained before the terminal failure surfaces.
        assertThat(stream2.pollFrame(Duration.ofSeconds(1)).orElseThrow().payload())
                .containsExactly(10);
        assertThat(stream2.pollFrame(Duration.ofSeconds(1)).orElseThrow().payload())
                .containsExactly(20);
        assertThatThrownBy(() -> stream2.pollFrame(Duration.ofSeconds(1)))
                .isInstanceOf(SubscribeDataTrackException.class)
                .hasMessageContaining("terminal-after-drain");
        stream2.close();
    }

    @Test
    void optionsUseFiniteDefaultCapacity() {
        assertThat(DataTrackStream.Options.defaults().capacity())
                .isEqualTo(DataTrackStream.Options.DEFAULT_CAPACITY)
                .isPositive();
        assertThat(DataTrackStream.Options.builder().capacity(0).build().capacity())
                .isEqualTo(DataTrackStream.Options.DEFAULT_CAPACITY);
        assertThat(DataTrackStream.Options.builder().capacity(12).build().capacity())
                .isEqualTo(12);
    }

    private long streamHandleForLatestSubscribe() {
        // DataTrackTest allocates stream handles from nextStreamHandle in respond().
        return nextStreamHandle - 100L;
    }

    @Test
    void roomCloseCleansUpRemoteTracksAndStreams() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5430L;
        long streamHandle = 5431L;
        fake.trackHandle(trackHandle);
        nextStreamHandle = streamHandle;
        AtomicReference<RemoteDataTrack> published = new AtomicReference<>();
        room.onDataTrackPublished(published::set);

        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setDataTrackPublished(DataTrackPublished.newBuilder()
                        .setTrack(OwnedRemoteDataTrack.newBuilder()
                                .setHandle(Phase5TestSupport.handle(trackHandle))
                                .setInfo(protoInfo("sid-cleanup", "sensors", false))
                                .setPublisherIdentity("remote")
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("track published",
                () -> published.get() != null);
        DataTrackStream stream = published.get().subscribe();
        assertThat(fake.liveHandles).contains(trackHandle, streamHandle);
        assertThat(stream.isEnded()).isFalse();

        room.close();
        assertThat(stream.isEnded()).isTrue();
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.unexpectedDrops).isEmpty();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void cancelledPublishDataTrackCompensatesLateSuccessAndReleasesHandle() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        int resourcesBefore = RoomInternals.stateAccess(room).resources().size();
        CompletableFuture<LocalDataTrack> future =
                room.localParticipant().publishDataTrack("cancelled-data");
        PublishDataTrackRequest publish = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.PUBLISH_DATA_TRACK)
                .getPublishDataTrack();
        assertThat(future.cancel(true)).isTrue();

        long trackHandle = 5450L;
        fake.trackHandle(trackHandle);
        fake.emit(FfiEvent.newBuilder()
                .setPublishDataTrack(PublishDataTrackCallback.newBuilder()
                        .setAsyncId(publish.getRequestAsyncId())
                        .setTrack(OwnedLocalDataTrack.newBuilder()
                                .setHandle(Phase5TestSupport.handle(trackHandle))
                                .setInfo(protoInfo("sid-cancelled-data", "cancelled-data", false))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("compensating data track unpublish",
                () -> fake.requestCount(FfiRequest.MessageCase.LOCAL_DATA_TRACK_UNPUBLISH) == 1);
        Phase5TestSupport.awaitCondition("cancelled data track handle dropped",
                () -> !fake.liveHandles.contains(trackHandle));
        assertThat(Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.LOCAL_DATA_TRACK_UNPUBLISH)
                .getLocalDataTrackUnpublish().getTrackHandle()).isEqualTo(trackHandle);
        assertThat(fake.dropsFor(trackHandle)).isEqualTo(1);
        assertThat(fake.allDrops).doesNotHaveDuplicates();
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(resourcesBefore);
    }

    @Test
    void manualCloseUnregistersLocalDataTrackAndDataTrackStream() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        int baseline = RoomInternals.stateAccess(room).resources().size();

        long localTrackHandle = 5460L;
        fake.trackHandle(localTrackHandle);
        CompletableFuture<LocalDataTrack> future =
                room.localParticipant().publishDataTrack("manual-close");
        PublishDataTrackRequest publish = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.PUBLISH_DATA_TRACK)
                .getPublishDataTrack();
        fake.emit(FfiEvent.newBuilder()
                .setPublishDataTrack(PublishDataTrackCallback.newBuilder()
                        .setAsyncId(publish.getRequestAsyncId())
                        .setTrack(OwnedLocalDataTrack.newBuilder()
                                .setHandle(Phase5TestSupport.handle(localTrackHandle))
                                .setInfo(protoInfo("sid-manual-local", "manual-close", false))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        LocalDataTrack localTrack = future.get(5, TimeUnit.SECONDS);
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(baseline + 1);
        localTrack.close();
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(baseline);
        assertThat(fake.liveHandles).doesNotContain(localTrackHandle);

        long remoteTrackHandle = 5461L;
        fake.trackHandle(remoteTrackHandle);
        RemoteDataTrack remoteTrack = new RemoteDataTrack(
                room,
                remoteTrackHandle,
                new DataTrackInfo("sid-manual-remote", "manual-remote", false),
                "remote");
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(baseline + 1);
        long streamHandle = 5462L;
        nextStreamHandle = streamHandle;
        DataTrackStream stream = remoteTrack.subscribe();
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(baseline + 2);
        stream.close();
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(baseline + 1);
        assertThat(fake.liveHandles).doesNotContain(streamHandle);
        remoteTrack.close();
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(baseline);
        assertThat(fake.liveHandles).doesNotContain(remoteTrackHandle);
    }

    @Test
    void shutdownFromDataTrackStreamOnFrameCompletesWithoutDeadlockAndDisposesOnce()
            throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5470L;
        fake.trackHandle(trackHandle);
        RemoteDataTrack track = new RemoteDataTrack(
                room, trackHandle, new DataTrackInfo("sid-onframe", "onframe", false), "remote");
        DataTrackStream stream = track.subscribe();
        long streamHandle = streamHandleForLatestSubscribe();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch shutdownReturned = new CountDownLatch(1);
        stream.onFrame(frame -> {
            entered.countDown();
            runtime.shutdown();
            shutdownReturned.countDown();
        });

        fake.emit(frameEvent(streamHandle, new byte[] {9}, 10L));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(shutdownReturned.await(5, TimeUnit.SECONDS)).isTrue();
        Phase5TestSupport.awaitCondition("runtime closed after onFrame shutdown",
                () -> runtime.state() == RuntimeState.CLOSED);
        assertThat(fake.disposeCalls.get()).isEqualTo(1);
    }

    @Test
    void remoteParticipantDisconnectCleansRemoteDataTracks() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        List<RemoteDataTrack> publishedTracks = new CopyOnWriteArrayList<>();
        List<String> unpublished = new CopyOnWriteArrayList<>();
        room.onDataTrackPublished(publishedTracks::add);
        room.onDataTrackUnpublished(unpublished::add);
        Phase5TestSupport.emitRemoteParticipant(fake, ROOM_HANDLE, 5480L, "remote");
        int baseline = RoomInternals.stateAccess(room).resources().size();

        long trackHandle = 5490L;
        fake.trackHandle(trackHandle);
        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setDataTrackPublished(DataTrackPublished.newBuilder()
                        .setTrack(OwnedRemoteDataTrack.newBuilder()
                                .setHandle(Phase5TestSupport.handle(trackHandle))
                                .setInfo(protoInfo("sid-disconnect-track", "sensors", false))
                                .setPublisherIdentity("remote")
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("remote data track published",
                () -> publishedTracks.size() == 1);
        assertThat(fake.liveHandles).contains(trackHandle);

        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setParticipantDisconnected(ParticipantDisconnected.newBuilder()
                        .setParticipantIdentity("remote")
                        .setDisconnectReason(DisconnectReason.PARTICIPANT_REMOVED)
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("remote data track cleaned on disconnect",
                () -> unpublished.contains("sid-disconnect-track")
                        && !fake.liveHandles.contains(trackHandle));
        assertThat(room.remoteParticipants()).isEmpty();
        assertThat(fake.dropsFor(trackHandle)).isEqualTo(1);
        assertThat(RoomInternals.stateAccess(room).resources().size()).isEqualTo(baseline);

        // A subsequent native data_track_unpublished event for the already
        // cleaned sid must not emit a duplicate notification. Drain through
        // the full pipeline (FfiEventDispatcher -> stateLane -> callbackLane)
        // so the duplicate event is provably processed before asserting.
        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setDataTrackUnpublished(DataTrackUnpublished.newBuilder()
                        .setSid("sid-disconnect-track")
                        .buildPartial())
                .buildPartial());
        barrier();
        assertThat(unpublished).containsExactly("sid-disconnect-track");
    }

    /**
     * Sends a sentinel RoomMetadataChanged event through the full pipeline
     * (fake.emit -> FfiEventDispatcher control thread -> stateLane ->
     * callbackLane) and waits for the listener callback. Unlike executeOnLane
     * this also drains the FfiEventDispatcher ingress queue, so any prior
     * fake.emit event is guaranteed to have been enqueued onto stateLane
     * before the sentinel is processed.
     */
    private void barrier() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AutoCloseable registration = room.addListener(new RoomListener() {
            @Override
            public void onRoomMetadataChanged(Room r, String oldMetadata, String newMetadata) {
                if ("barrier".equals(newMetadata)) {
                    latch.countDown();
                }
            }
        });
        try {
            fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                    .setRoomMetadataChanged(RoomMetadataChanged.newBuilder()
                            .setMetadata("barrier")
                            .buildPartial())
                    .buildPartial());
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            registration.close();
        }
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackInfo protoInfo(
            String sid, String name, boolean e2ee) {
        return io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackInfo.newBuilder()
                .setSid(sid)
                .setName(name)
                .setUsesE2Ee(e2ee)
                .buildPartial();
    }

    private static FfiEvent frameEvent(long streamHandle, byte[] payload, Long timestamp) {
        io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackFrame.Builder frame =
                io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackFrame.newBuilder()
                        .setPayload(ByteString.copyFrom(payload));
        if (timestamp != null) {
            frame.setUserTimestamp(timestamp);
        }
        return FfiEvent.newBuilder()
                .setDataTrackStreamEvent(DataTrackStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setFrameReceived(DataTrackStreamFrameReceived.newBuilder()
                                .setFrame(frame.buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }
}
