/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomTestSupport;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedVideoStream;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamFromParticipantResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamType;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.RuntimeState;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantSnapshot;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class VideoStreamTest {

    private VideoTestFakeTransport fake;
    private FfiRuntime runtime;
    private Room room;
    private final List<AutoCloseable> cleanup = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() {
        fake = new VideoTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = RoomTestSupport.room(runtime);
    }

    @AfterEach
    void tearDown() {
        for (AutoCloseable closeable : cleanup) {
            try {
                closeable.close();
            } catch (Throwable ignored) {
                // Best effort.
            }
        }
        cleanup.clear();
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.dropsAfterDispose).as("drops after dispose").isEmpty();
        assertThat(fake.openBufferCount()).as("unclosed native buffers").isZero();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void earlyFrameArrivingBeforeOpenReturnsIsStagedAndNotLost() throws Exception {
        long trackHandle = 6101L;
        long streamHandle = 7101L;
        long frameHandle = 8101L;
        long dummyStreamHandle = 9999L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        fake.trackHandle(frameHandle);
        LocalVideoTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        byte[] pixels = new byte[] {
                1, 2, 3, 4, 5, 6, 7, 8,
                9, 10, 11, 12, 13, 14, 15, 16
        };
        long address = 0x200000L;
        fake.preloadMemory(address, pixels);

        CountDownLatch dummyHandled = new CountDownLatch(1);
        AutoCloseable dummyRegistration = runtime.registerMediaStream(
                dummyStreamHandle, event -> dummyHandled.countDown(), null);
        cleanup.add(dummyRegistration);

        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.NEW_VIDEO_STREAM) {
                fake.emit(frameEvent(streamHandle, frameHandle, address, 2, 2,
                        123_456L, VideoRotation.ROTATION_90));
                fake.emit(eosEvent(dummyStreamHandle));
                try {
                    if (!dummyHandled.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("barrier event not dispatched");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        };
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromTrack(
                track, VideoStream.Options.builder().format(VideoBufferType.RGBA).build());
        cleanup.add(stream);

        Optional<VideoFrameEvent> event = stream.nextFrame(Duration.ofSeconds(5));
        assertThat(event).isPresent();
        assertThat(event.get().frame().width()).isEqualTo(2);
        assertThat(event.get().frame().height()).isEqualTo(2);
        assertThat(event.get().frame().type()).isEqualTo(VideoBufferType.RGBA);
        assertThat(event.get().frame().data()).isEqualTo(pixels);
        assertThat(event.get().timestampUs()).isEqualTo(123_456L);
        assertThat(event.get().rotation()).isEqualTo(VideoRotation.ROTATION_90);
        assertThat(fake.liveHandles).doesNotContain(frameHandle);
        assertThat(fake.liveHandles).contains(streamHandle);
        assertThat(countDrops(frameHandle)).isEqualTo(1);

        var newStreamRequest = fake.lastRequest(FfiRequest.MessageCase.NEW_VIDEO_STREAM)
                .getNewVideoStream();
        assertThat(newStreamRequest.getTrackHandle()).isEqualTo(trackHandle);
        assertThat(newStreamRequest.getType()).isEqualTo(VideoStreamType.VIDEO_STREAM_NATIVE);
        assertThat(newStreamRequest.getFormat())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.RGBA);
        assertThat(newStreamRequest.getNormalizeStride()).isTrue();
        assertThat(newStreamRequest.hasQueueSizeFrames()).isTrue();
        assertThat(newStreamRequest.getQueueSizeFrames())
                .isEqualTo(VideoStream.Options.DEFAULT_CAPACITY)
                .isPositive();

        stream.close();
        stream.close();
        assertThat(fake.liveHandles).doesNotContain(streamHandle);
        assertThat(countDrops(streamHandle)).isEqualTo(1);
        assertThat(stream.isEnded()).isTrue();
    }

    @Test
    void boundedQueueEvictsOldestFrameAndNeverDropsEosOrLeaksHandles() throws Exception {
        long trackHandle = 6102L;
        long streamHandle = 7110L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalVideoTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        long[] frameHandles = {8111L, 8112L, 8113L};
        long[] addresses = {0x210000L, 0x210100L, 0x210200L};
        for (int i = 0; i < 3; i++) {
            fake.trackHandle(frameHandles[i]);
            fake.preloadMemory(addresses[i], new byte[] {(byte) (i + 1), 0, 0, (byte) 255});
        }
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromTrack(
                track, VideoStream.Options.builder().capacity(2).build());
        cleanup.add(stream);

        for (int i = 0; i < 3; i++) {
            fake.emit(frameEvent(streamHandle, frameHandles[i], addresses[i], 1, 1,
                    100L + i, VideoRotation.ROTATION_0));
        }
        fake.emit(eosEvent(streamHandle));
        awaitCondition("eos processed after frames", stream::isEnded);
        for (long handle : frameHandles) {
            assertThat(fake.liveHandles).doesNotContain(handle);
            assertThat(countDrops(handle)).isEqualTo(1);
        }

        Optional<VideoFrameEvent> second = stream.nextFrame(Duration.ofSeconds(1));
        Optional<VideoFrameEvent> third = stream.nextFrame(Duration.ofSeconds(1));
        assertThat(second).isPresent();
        assertThat(second.get().frame().data()[0]).isEqualTo((byte) 2);
        assertThat(second.get().timestampUs()).isEqualTo(101L);
        assertThat(third).isPresent();
        assertThat(third.get().frame().data()[0]).isEqualTo((byte) 3);
        assertThat(stream.nextFrame(Duration.ofSeconds(1))).isEmpty();
        assertThat(stream.isEnded()).isTrue();
    }

    @Test
    void fullQueuePreservesQueuedFramesBeforeEos() throws Exception {
        long trackHandle = 6103L;
        long streamHandle = 7111L;
        long frameHandle = 8121L;
        long address = 0x220000L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        fake.trackHandle(frameHandle);
        fake.preloadMemory(address, new byte[] {77, 1, 2, 3});
        LocalVideoTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromTrack(
                track, VideoStream.Options.builder().capacity(1).build());
        cleanup.add(stream);
        fake.emit(frameEvent(streamHandle, frameHandle, address, 1, 1,
                7L, VideoRotation.ROTATION_180));
        fake.emit(eosEvent(streamHandle));
        awaitCondition("eos processed", stream::isEnded);

        Optional<VideoFrameEvent> frame = stream.nextFrame(Duration.ofSeconds(1));
        assertThat(frame).isPresent();
        assertThat(frame.get().frame().data()[0]).isEqualTo((byte) 77);
        assertThat(frame.get().rotation()).isEqualTo(VideoRotation.ROTATION_180);
        assertThat(stream.nextFrame(Duration.ofSeconds(1))).isEmpty();
        assertThat(countDrops(frameHandle)).isEqualTo(1);
    }

    @Test
    void pushListenerRunsOffControlThreadAndStopsAfterEosAndClose() throws Exception {
        long trackHandle = 6104L;
        long streamHandle = 7130L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalVideoTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        long[] frameHandles = {8131L, 8132L, 8133L, 8134L};
        long[] addresses = {0x230000L, 0x230100L, 0x230200L, 0x230300L};
        for (int i = 0; i < 4; i++) {
            fake.trackHandle(frameHandles[i]);
            fake.preloadMemory(addresses[i], new byte[] {(byte) (i + 1), 0, 0, (byte) 255});
        }
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromTrack(track);
        cleanup.add(stream);
        List<VideoFrame> pushed = new CopyOnWriteArrayList<>();
        List<String> threads = new CopyOnWriteArrayList<>();
        stream.onFrame(event -> {
            pushed.add(event.frame());
            threads.add(Thread.currentThread().getName());
        });

        fake.emit(frameEvent(streamHandle, frameHandles[0], addresses[0], 1, 1,
                1L, VideoRotation.ROTATION_0));
        fake.emit(frameEvent(streamHandle, frameHandles[1], addresses[1], 1, 1,
                2L, VideoRotation.ROTATION_0));
        fake.emit(eosEvent(streamHandle));
        awaitCondition("push frames and EOS processed",
                () -> pushed.size() == 2 && stream.isEnded());

        fake.emit(frameEvent(streamHandle, frameHandles[2], addresses[2], 1, 1,
                3L, VideoRotation.ROTATION_0));
        awaitCondition("post-EOS frame handle dropped",
                () -> !fake.liveHandles.contains(frameHandles[2]));
        assertThat(pushed).hasSize(2);
        assertThat(threads).allMatch(name -> !name.equals("livekit-ffi-control"));
        assertThat(threads).allMatch(name -> name.startsWith("livekit-ffi-app-"));

        stream.onFrame(event -> pushed.add(event.frame()));
        stream.close();
        fake.emit(frameEvent(streamHandle, frameHandles[3], addresses[3], 1, 1,
                4L, VideoRotation.ROTATION_0));
        awaitCondition("post-close frame handle dropped",
                () -> !fake.liveHandles.contains(frameHandles[3]));
        assertThat(pushed).hasSize(2);
    }

    @Test
    void frameMetadataIsPreservedOnVideoFrameEvent() throws Exception {
        long trackHandle = 6105L;
        long streamHandle = 7135L;
        long frameHandle = 8135L;
        long address = 0x235000L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        fake.trackHandle(frameHandle);
        fake.preloadMemory(address, new byte[] {1, 2, 3, 4});
        LocalVideoTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromTrack(track);
        cleanup.add(stream);
        FfiEvent event = FfiEvent.newBuilder()
                .setVideoStreamEvent(VideoStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setFrameReceived(VideoFrameReceived.newBuilder()
                                .setBuffer(OwnedVideoBuffer.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder()
                                                .setId(frameHandle))
                                        .setInfo(VideoBufferInfo.newBuilder()
                                                .setType(io.github.kongweiguang.livekit.rtc
                                                        .internal.proto.VideoBufferType.RGBA)
                                                .setWidth(1)
                                                .setHeight(1)
                                                .setDataPtr(address)
                                                .setStride(4)
                                                .buildPartial())
                                        .buildPartial())
                                .setTimestampUs(777L)
                                .setRotation(io.github.kongweiguang.livekit.rtc.internal.proto
                                        .VideoRotation.VIDEO_ROTATION_90)
                                .setMetadata(io.github.kongweiguang.livekit.rtc.internal.proto
                                        .FrameMetadata.newBuilder()
                                        .setUserTimestamp(999L)
                                        .setFrameId(42)
                                        .setUserData(com.google.protobuf.ByteString
                                                .copyFrom(new byte[] {7, 8}))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
        fake.emit(event);

        Optional<VideoFrameEvent> received = stream.nextFrame(Duration.ofSeconds(1));
        assertThat(received).isPresent();
        FrameMetadata metadata = received.get().metadata();
        assertThat(metadata).isNotNull();
        assertThat(metadata.userTimestamp()).isEqualTo(999L);
        assertThat(metadata.frameId()).isEqualTo(42);
        assertThat(metadata.userData()).containsExactly(7, 8);
        assertThat(received.get().timestampUs()).isEqualTo(777L);
        assertThat(received.get().rotation()).isEqualTo(VideoRotation.ROTATION_90);
        // Backward-compatible 3-arg constructor leaves metadata null.
        VideoFrameEvent legacy = new VideoFrameEvent(
                received.get().frame(), 1L, VideoRotation.ROTATION_0);
        assertThat(legacy.metadata()).isNull();
    }

    @Test
    void pushOnlyFloodKeepsLaneBoundedDropsAllHandlesAndDeliversEos() throws Exception {
        long trackHandle = 6110L;
        long streamHandle = 7136L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalVideoTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        int capacity = 4;
        VideoStream stream = VideoStream.fromTrack(
                track, VideoStream.Options.builder().capacity(capacity).build());
        cleanup.add(stream);
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger pushed = new AtomicInteger();
        stream.onFrame(event -> {
            if (pushed.incrementAndGet() == 1) {
                firstEntered.countDown();
                try {
                    if (!releaseFirst.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("push listener release timed out");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        int frameCount = 500;
        long baseHandle = 86_000L;
        long baseAddress = 0x310000L;
        for (int i = 0; i < frameCount; i++) {
            long handle = baseHandle + i;
            long address = baseAddress + i * 16L;
            fake.trackHandle(handle);
            fake.preloadMemory(address, new byte[] {(byte) i, 0, 0, (byte) 255});
        }
        fake.emit(frameEvent(streamHandle, baseHandle, baseAddress, 1, 1,
                0L, VideoRotation.ROTATION_0));
        assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
        for (int i = 1; i < frameCount; i++) {
            fake.emit(frameEvent(streamHandle, baseHandle + i, baseAddress + i * 16L, 1, 1,
                    i * 1_000L, VideoRotation.ROTATION_0));
        }
        awaitCondition("bounded lane evicts flooded frames", () -> {
            long live = fake.liveHandles.stream()
                    .filter(id -> id >= baseHandle && id < baseHandle + frameCount)
                    .count();
            return live <= capacity;
        });
        releaseFirst.countDown();
        fake.emit(eosEvent(streamHandle));
        awaitCondition("EOS delivered after saturated flood", stream::isEnded);
        awaitCondition("all flooded frame handles dropped", () -> {
            for (int i = 0; i < frameCount; i++) {
                if (countDrops(baseHandle + i) != 1) {
                    return false;
                }
            }
            return true;
        });
        for (int i = 0; i < frameCount; i++) {
            assertThat(fake.liveHandles).doesNotContain(baseHandle + i);
        }
        assertThat(stream.nextFrame(Duration.ofMillis(20))).isEmpty();
        assertThat(pushed.get()).isLessThanOrEqualTo(frameCount);
    }

    @Test
    void fromParticipantSendsFormatAndOptionsAndSupportsIterable() throws Exception {
        long participantHandle = 6201L;
        long streamHandle = 7140L;
        fake.trackHandle(participantHandle);
        fake.trackHandle(streamHandle);
        RemoteParticipant participant = new RemoteParticipant(
                room,
                new ParticipantSnapshot(
                        "psid",
                        "Remote",
                        "remote",
                        "",
                        Map.of(),
                        io.github.kongweiguang.livekit.rtc.participant.ParticipantKind.STANDARD,
                        List.of(),
                        io.github.kongweiguang.livekit.rtc.participant.ParticipantState.JOINED,
                        io.github.kongweiguang.livekit.rtc.DisconnectReason.UNKNOWN),
                participantHandle);
        cleanup.add(() -> DomainInternals.closeParticipantHandle(participant));

        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.VIDEO_STREAM_FROM_PARTICIPANT
                        ? FfiResponse.newBuilder()
                                .setVideoStreamFromParticipant(
                                        VideoStreamFromParticipantResponse.newBuilder()
                                                .setStream(OwnedVideoStream.newBuilder()
                                                        .setHandle(FfiOwnedHandle.newBuilder()
                                                                .setId(streamHandle))
                                                        .setInfo(VideoStreamInfo.newBuilder()
                                                                .setType(VideoStreamType
                                                                        .VIDEO_STREAM_NATIVE)
                                                                .buildPartial())
                                                        .buildPartial())
                                                .buildPartial())
                                .buildPartial()
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromParticipant(
                participant,
                TrackSource.CAMERA,
                VideoStream.Options.builder()
                        .format(VideoBufferType.I420)
                        .capacity(4)
                        .build());
        cleanup.add(stream);

        var participantRequest = fake
                .lastRequest(FfiRequest.MessageCase.VIDEO_STREAM_FROM_PARTICIPANT)
                .getVideoStreamFromParticipant();
        assertThat(participantRequest.getParticipantHandle()).isEqualTo(participantHandle);
        assertThat(participantRequest.getType()).isEqualTo(VideoStreamType.VIDEO_STREAM_NATIVE);
        assertThat(participantRequest.getTrackSource())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource
                        .SOURCE_CAMERA);
        assertThat(participantRequest.getFormat())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoBufferType.I420);
        assertThat(participantRequest.getNormalizeStride()).isTrue();
        assertThat(participantRequest.getQueueSizeFrames()).isEqualTo(4);

        long frameHandle1 = 8141L;
        long frameHandle2 = 8142L;
        long address1 = 0x240000L;
        long address2 = 0x240100L;
        fake.trackHandle(frameHandle1);
        fake.trackHandle(frameHandle2);
        fake.preloadMemory(address1, new byte[] {5, 6, 7, 8});
        fake.preloadMemory(address2, new byte[] {9, 10, 11, 12});
        fake.emit(frameEvent(streamHandle, frameHandle1, address1, 1, 1,
                1L, VideoRotation.ROTATION_0));
        fake.emit(frameEvent(streamHandle, frameHandle2, address2, 1, 1,
                2L, VideoRotation.ROTATION_0));
        fake.emit(eosEvent(streamHandle));

        List<VideoFrame> frames = new ArrayList<>();
        for (VideoFrameEvent event : stream) {
            frames.add(event.frame());
        }
        assertThat(frames).hasSize(2);
        assertThat(frames.get(0).data()).containsExactly(5, 6, 7, 8);
        assertThat(frames.get(1).data()).containsExactly(9, 10, 11, 12);
        assertThat(fake.liveHandles).doesNotContain(frameHandle1, frameHandle2);
    }

    @Test
    void roomCloseCleansUpStreamsAttachedToRemoteTracks() throws Exception {
        long roomHandle = 9301L;
        long localHandle = 9302L;
        long remoteHandle = 9303L;
        long publicationHandle = 9304L;
        long trackHandle = 9305L;
        long streamHandle = 9306L;
        for (long handle : new long[] {
                roomHandle, localHandle, remoteHandle, publicationHandle, trackHandle, streamHandle}) {
            fake.trackHandle(handle);
        }
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case CONNECT -> FfiResponse.newBuilder()
                    .setConnect(ConnectResponse.newBuilder()
                            .setAsyncId(request.getConnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            case READY_FOR_ROOM_EVENT -> FfiResponse.newBuilder()
                    .setReadyForRoomEvent(ReadyForRoomEventResponse.getDefaultInstance())
                    .buildPartial();
            case NEW_VIDEO_STREAM -> newStreamResponse(streamHandle);
            default -> FfiResponse.getDefaultInstance();
        };

        CompletableFuture<Void> connected =
                room.connect("ws://localhost:7880", "token");
        long connectAsyncId = fake.lastRequest(FfiRequest.MessageCase.CONNECT)
                .getConnect().getRequestAsyncId();
        fake.emit(connectResultEvent(connectAsyncId, roomHandle, localHandle, remoteHandle,
                publicationHandle));
        connected.get(5, TimeUnit.SECONDS);
        awaitCondition("room sees remote participant",
                () -> room.remoteParticipants().containsKey("remote"));

        fake.emit(FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder()
                        .setRoomHandle(roomHandle)
                        .setTrackSubscribed(TrackSubscribed.newBuilder()
                                .setParticipantIdentity("remote")
                                .setTrack(ownedTrack(trackHandle, "pub-sid-1", "remote-video"))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        awaitCondition("remote video track subscribed", () -> {
            var publication = room.remoteParticipants().get("remote")
                    .trackPublications().get("pub-sid-1");
            return publication != null && publication.track() instanceof RemoteVideoTrack;
        });
        RemoteVideoTrack track = (RemoteVideoTrack) room.remoteParticipants().get("remote")
                .trackPublications().get("pub-sid-1").track();

        VideoStream stream = VideoStream.fromTrack(track);
        cleanup.add(stream);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        assertThat(stream.isEnded()).isFalse();

        room.close();
        assertThat(fake.liveHandles).doesNotContain(streamHandle);
        assertThat(fake.liveHandles).doesNotContain(trackHandle);
        assertThat(fake.liveHandles).doesNotContain(publicationHandle);
        assertThat(fake.liveHandles).doesNotContain(remoteHandle);
        assertThat(fake.liveHandles).doesNotContain(localHandle);
        assertThat(fake.liveHandles).doesNotContain(roomHandle);
        assertThat(fake.liveHandles).isEmpty();
        assertThat(stream.isEnded()).isTrue();
    }

    @Test
    void isEndedSignalsEosImmediatelyWhilePollFrameDrainsQueuedTailFrames() throws Exception {
        long trackHandle = 6106L;
        long streamHandle = 7103L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalVideoTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        long[] frameHandles = {8161L, 8162L, 8163L};
        long[] addresses = {0x260000L, 0x260100L, 0x260200L};
        for (int i = 0; i < 3; i++) {
            fake.trackHandle(frameHandles[i]);
            fake.preloadMemory(addresses[i], new byte[] {(byte) (i + 1), 0, 0, (byte) 255});
        }
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromTrack(track);
        cleanup.add(stream);

        for (int i = 0; i < 3; i++) {
            fake.emit(frameEvent(streamHandle, frameHandles[i], addresses[i], 1, 1,
                    100L + i, VideoRotation.ROTATION_0));
        }
        fake.emit(eosEvent(streamHandle));
        awaitCondition("eos processed", stream::isEnded);

        // Invariant: isEnded() is true immediately on EOS signaling, even
        // though three frames are still buffered in the pull queue.
        assertThat(stream.isEnded()).isTrue();

        // pollFrame must drain every buffered frame before returning empty.
        List<Byte> drained = new ArrayList<>();
        while (true) {
            Optional<VideoFrameEvent> event = stream.pollFrame(Duration.ofSeconds(1));
            if (event.isPresent()) {
                drained.add(event.get().frame().data()[0]);
                continue;
            }
            assertThat(stream.isEnded()).isTrue();
            break;
        }
        assertThat(drained).containsExactly((byte) 1, (byte) 2, (byte) 3);
    }

    @Test
    void optionsValidateAndDefaults() {
        VideoStream.Options defaults = VideoStream.Options.defaults();
        assertThat(defaults.format()).isNull();
        assertThat(defaults.capacity()).isEqualTo(30).isPositive();
        assertThat(VideoStream.Options.builder().capacity(0).build().capacity())
                .isEqualTo(VideoStream.Options.DEFAULT_CAPACITY);

        VideoStream.Options custom = VideoStream.Options.builder()
                .format(VideoBufferType.BGRA)
                .capacity(6)
                .build();
        assertThat(custom.format()).isEqualTo(VideoBufferType.BGRA);
        assertThat(custom.capacity()).isEqualTo(6);
        assertThatThrownBy(() -> VideoStream.Options.builder().capacity(-1).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    @Test
    void shutdownFromOnFrameCallbackCompletesWithoutSelfDeadlockAndDisposesOnce()
            throws Exception {
        long trackHandle = 6150L;
        long streamHandle = 7150L;
        long frameHandle = 8150L;
        long address = 0x230100L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        fake.trackHandle(frameHandle);
        fake.preloadMemory(address, new byte[] {1, 2, 3, 4});
        LocalVideoTrack track = standaloneTrack(trackHandle);
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_VIDEO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        VideoStream stream = VideoStream.fromTrack(track);
        cleanup.add(stream);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch shutdownReturned = new CountDownLatch(1);
        stream.onFrame(event -> {
            entered.countDown();
            runtime.shutdown();
            shutdownReturned.countDown();
        });

        fake.emit(frameEvent(streamHandle, frameHandle, address, 1, 1, 10L,
                VideoRotation.ROTATION_0));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(shutdownReturned.await(5, TimeUnit.SECONDS)).isTrue();
        awaitCondition("runtime closed after onFrame shutdown",
                () -> runtime.state() == RuntimeState.CLOSED);
        assertThat(fake.disposeCalls.get()).isEqualTo(1);
    }

    private LocalVideoTrack standaloneTrack(long trackHandle) {
        return new LocalVideoTrack(
                room,
                new TrackSnapshot("track-sid-" + trackHandle, "video",
                        TrackKind.VIDEO, StreamState.ACTIVE, false),
                trackHandle);
    }

    private static FfiResponse newStreamResponse(long streamHandle) {
        return FfiResponse.newBuilder()
                .setNewVideoStream(NewVideoStreamResponse.newBuilder()
                        .setStream(OwnedVideoStream.newBuilder()
                                .setHandle(FfiOwnedHandle.newBuilder().setId(streamHandle))
                                .setInfo(VideoStreamInfo.newBuilder()
                                        .setType(VideoStreamType.VIDEO_STREAM_NATIVE)
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent frameEvent(
            long streamHandle,
            long frameHandle,
            long dataPtr,
            int width,
            int height,
            long timestampUs,
            VideoRotation rotation) {
        return FfiEvent.newBuilder()
                .setVideoStreamEvent(VideoStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setFrameReceived(VideoFrameReceived.newBuilder()
                                .setBuffer(OwnedVideoBuffer.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder()
                                                .setId(frameHandle))
                                        .setInfo(VideoBufferInfo.newBuilder()
                                                .setType(io.github.kongweiguang.livekit.rtc
                                                        .internal.proto.VideoBufferType.RGBA)
                                                .setWidth(width)
                                                .setHeight(height)
                                                .setDataPtr(dataPtr)
                                                .setStride(width * 4)
                                                .buildPartial())
                                        .buildPartial())
                                .setTimestampUs(timestampUs)
                                .setRotation(io.github.kongweiguang.livekit.rtc.internal.proto
                                        .VideoRotation.valueOf("VIDEO_" + rotation.name()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent eosEvent(long streamHandle) {
        return FfiEvent.newBuilder()
                .setVideoStreamEvent(VideoStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setEos(io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamEOS
                                .getDefaultInstance())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiOwnedHandle ownedHandle(long id) {
        return FfiOwnedHandle.newBuilder().setId(id).buildPartial();
    }

    private static OwnedParticipant ownedParticipant(long handleId, String identity) {
        return OwnedParticipant.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(ParticipantInfo.newBuilder()
                        .setSid("p-sid-" + handleId)
                        .setName(identity)
                        .setIdentity(identity)
                        .setState(ParticipantState.PARTICIPANT_STATE_JOINED)
                        .setMetadata("")
                        .setKind(ParticipantKind.PARTICIPANT_KIND_STANDARD)
                        .setDisconnectReason(
                                io.github.kongweiguang.livekit.rtc.internal.proto
                                        .DisconnectReason.UNKNOWN_REASON)
                        .setJoinedAt(0L)
                        .setClientProtocol(1)
                        .buildPartial())
                .buildPartial();
    }

    private static OwnedTrackPublication ownedPublication(long handleId, String sid) {
        return OwnedTrackPublication.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublicationInfo
                        .newBuilder()
                        .setSid(sid)
                        .setName("remote-video")
                        .setKind(io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind
                                .KIND_VIDEO)
                        .setSource(io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource
                                .SOURCE_CAMERA)
                        .setSimulcasted(false)
                        .setWidth(320)
                        .setHeight(240)
                        .setMimeType("video/VP8")
                        .setMuted(false)
                        .setRemote(true)
                        .setEncryptionType(EncryptionType.NONE)
                        .buildPartial())
                .buildPartial();
    }

    private static OwnedTrack ownedTrack(long handleId, String sid, String name) {
        return OwnedTrack.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(TrackInfo.newBuilder()
                        .setSid(sid)
                        .setName(name)
                        .setKind(io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind
                                .KIND_VIDEO)
                        .setStreamState(io.github.kongweiguang.livekit.rtc.internal.proto
                                .StreamState.STATE_ACTIVE)
                        .setMuted(false)
                        .setRemote(true)
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent connectResultEvent(
            long asyncId,
            long roomHandle,
            long localHandle,
            long remoteHandle,
            long publicationHandle) {
        RoomInfo info = RoomInfo.newBuilder()
                .setSid("sid-room")
                .setName("room")
                .setMetadata("")
                .setLossyDcBufferedAmountLowThreshold(0L)
                .setReliableDcBufferedAmountLowThreshold(0L)
                .setEmptyTimeout(300)
                .setDepartureTimeout(20)
                .setMaxParticipants(100)
                .setCreationTime(1L)
                .setNumParticipants(2)
                .setNumPublishers(0)
                .setActiveRecording(false)
                .buildPartial();
        ConnectCallback.Result result = ConnectCallback.Result.newBuilder()
                .setRoom(OwnedRoom.newBuilder()
                        .setHandle(ownedHandle(roomHandle))
                        .setInfo(info)
                        .buildPartial())
                .setLocalParticipant(ownedParticipant(localHandle, "local"))
                .addParticipants(ConnectCallback.ParticipantWithTracks.newBuilder()
                        .setParticipant(ownedParticipant(remoteHandle, "remote"))
                        .addPublications(ownedPublication(publicationHandle, "pub-sid-1"))
                        .buildPartial())
                .buildPartial();
        return FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .setResult(result)
                        .buildPartial())
                .buildPartial();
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
