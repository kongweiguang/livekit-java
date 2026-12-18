/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomTestSupport;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioSourceInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioSourceType;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamFromParticipantRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamFromParticipantResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamType;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioStreamRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioFrameBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioStream;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.RuntimeState;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantSnapshot;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class AudioStreamTest {

    private AudioTestFakeTransport fake;
    private FfiRuntime runtime;
    private Room room;
    private final List<AutoCloseable> cleanup = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() {
        fake = new AudioTestFakeTransport();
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
        long trackHandle = 6001L;
        long streamHandle = 7001L;
        long frameHandle = 8001L;
        long dummyStreamHandle = 9999L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        fake.trackHandle(frameHandle);
        LocalAudioTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        byte[] pcm = AudioFrame.fromPcm16(new short[] {11, -22, 33}, 48_000, 1).pcmBytes();
        long address = 0x200000L;
        fake.preloadMemory(address, pcm);

        CountDownLatch dummyHandled = new CountDownLatch(1);
        AutoCloseable dummyRegistration = runtime.registerMediaStream(
                dummyStreamHandle, event -> dummyHandled.countDown(), null);
        cleanup.add(dummyRegistration);

        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.NEW_AUDIO_STREAM) {
                fake.emit(frameEvent(streamHandle, frameHandle, address, 48_000, 1, 3));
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
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case NEW_AUDIO_STREAM -> newStreamResponse(streamHandle);
            default -> FfiResponse.getDefaultInstance();
        };

        AudioStream stream = AudioStream.fromTrack(track);
        cleanup.add(stream);

        Optional<AudioFrameEvent> event = stream.nextFrame(Duration.ofSeconds(5));
        assertThat(event).isPresent();
        assertThat(event.get().frame().pcm16()).containsExactly((short) 11, (short) -22, (short) 33);
        assertThat(fake.liveHandles).doesNotContain(frameHandle);
        assertThat(fake.liveHandles).contains(streamHandle);

        NewAudioStreamRequest request = fake.lastRequest(FfiRequest.MessageCase.NEW_AUDIO_STREAM)
                .getNewAudioStream();
        assertThat(request.getTrackHandle()).isEqualTo(trackHandle);
        assertThat(request.getType()).isEqualTo(AudioStreamType.AUDIO_STREAM_NATIVE);
        assertThat(request.getSampleRate()).isEqualTo(48_000);
        assertThat(request.getNumChannels()).isEqualTo(1);
        assertThat(request.hasQueueSizeFrames()).isTrue();
        assertThat(request.getQueueSizeFrames())
                .isEqualTo(AudioStream.Options.DEFAULT_CAPACITY)
                .isPositive();

        stream.close();
        stream.close();
        assertThat(fake.liveHandles).doesNotContain(streamHandle);
        assertThat(countDrops(streamHandle)).isEqualTo(1);
    }

    @Test
    void boundedQueueEvictsOldestFrameAndNeverDropsEosOrLeaksHandles() throws Exception {
        long trackHandle = 6002L;
        long streamHandle = 7010L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalAudioTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        long[] frameHandles = {8011L, 8012L, 8013L};
        long[] addresses = {0x210000L, 0x210100L, 0x210200L};
        for (int i = 0; i < 3; i++) {
            fake.trackHandle(frameHandles[i]);
            fake.preloadMemory(addresses[i],
                    AudioFrame.fromPcm16(new short[] {(short) (i + 1)}, 48_000, 1).pcmBytes());
        }
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        AudioStream stream = AudioStream.fromTrack(
                track, AudioStream.Options.builder().capacity(2).build());
        cleanup.add(stream);

        for (int i = 0; i < 3; i++) {
            fake.emit(frameEvent(streamHandle, frameHandles[i], addresses[i], 48_000, 1, 1));
        }
        fake.emit(eosEvent(streamHandle));
        awaitCondition("eos processed after frames", stream::isEnded);
        for (long handle : frameHandles) {
            assertThat(fake.liveHandles).doesNotContain(handle);
            assertThat(countDrops(handle)).isEqualTo(1);
        }

        Optional<AudioFrameEvent> second = stream.nextFrame(Duration.ofSeconds(1));
        Optional<AudioFrameEvent> third = stream.nextFrame(Duration.ofSeconds(1));
        assertThat(second).isPresent();
        assertThat(second.get().frame().pcm16()).containsExactly((short) 2);
        assertThat(third).isPresent();
        assertThat(third.get().frame().pcm16()).containsExactly((short) 3);
        assertThat(stream.nextFrame(Duration.ofSeconds(1))).isEmpty();
        assertThat(stream.isEnded()).isTrue();
    }

    @Test
    void fullQueuePreservesQueuedFramesBeforeEos() throws Exception {
        long trackHandle = 6003L;
        long streamHandle = 7011L;
        long frameHandle = 8021L;
        long address = 0x220000L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        fake.trackHandle(frameHandle);
        fake.preloadMemory(address,
                AudioFrame.fromPcm16(new short[] {77}, 48_000, 1).pcmBytes());
        LocalAudioTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        AudioStream stream = AudioStream.fromTrack(
                track, AudioStream.Options.builder().capacity(1).build());
        cleanup.add(stream);
        fake.emit(frameEvent(streamHandle, frameHandle, address, 48_000, 1, 1));
        fake.emit(eosEvent(streamHandle));
        awaitCondition("eos processed", stream::isEnded);

        Optional<AudioFrameEvent> frame = stream.nextFrame(Duration.ofSeconds(1));
        assertThat(frame).isPresent();
        assertThat(frame.get().frame().pcm16()).containsExactly((short) 77);
        assertThat(stream.nextFrame(Duration.ofSeconds(1))).isEmpty();
    }

    @Test
    void pushListenerRunsOffControlThreadAndStopsAfterEosAndClose() throws Exception {
        long trackHandle = 6004L;
        long streamHandle = 7030L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalAudioTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        long[] frameHandles = {8031L, 8032L, 8033L, 8034L};
        long[] addresses = {0x230000L, 0x230100L, 0x230200L, 0x230300L};
        for (int i = 0; i < 4; i++) {
            fake.trackHandle(frameHandles[i]);
            fake.preloadMemory(addresses[i],
                    AudioFrame.fromPcm16(new short[] {(short) (i + 1)}, 48_000, 1).pcmBytes());
        }
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        AudioStream stream = AudioStream.fromTrack(track);
        cleanup.add(stream);
        List<AudioFrame> pushed = new CopyOnWriteArrayList<>();
        List<String> threads = new CopyOnWriteArrayList<>();
        stream.onFrame(event -> {
            pushed.add(event.frame());
            threads.add(Thread.currentThread().getName());
        });

        fake.emit(frameEvent(streamHandle, frameHandles[0], addresses[0], 48_000, 1, 1));
        fake.emit(frameEvent(streamHandle, frameHandles[1], addresses[1], 48_000, 1, 1));
        fake.emit(eosEvent(streamHandle));
        awaitCondition("push frames and EOS processed",
                () -> pushed.size() == 2 && stream.isEnded());

        // Frames arriving after EOS must be dropped cleanly with their handles.
        fake.emit(frameEvent(streamHandle, frameHandles[2], addresses[2], 48_000, 1, 1));
        awaitCondition("post-EOS frame handle dropped",
                () -> !fake.liveHandles.contains(frameHandles[2]));
        assertThat(pushed).hasSize(2);
        assertThat(threads).allMatch(name -> !name.equals("livekit-ffi-control"));
        assertThat(threads).allMatch(name -> name.startsWith("livekit-ffi-app-"));

        stream.onFrame(event -> pushed.add(event.frame()));
        stream.close();
        fake.emit(frameEvent(streamHandle, frameHandles[3], addresses[3], 48_000, 1, 1));
        awaitCondition("post-close frame handle dropped",
                () -> !fake.liveHandles.contains(frameHandles[3]));
        assertThat(pushed).hasSize(2);
    }

    @Test
    void pushOnlyFloodKeepsLaneBoundedDropsAllHandlesAndDeliversEos() throws Exception {
        long trackHandle = 6010L;
        long streamHandle = 7035L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalAudioTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        int capacity = 4;
        AudioStream stream = AudioStream.fromTrack(
                track, AudioStream.Options.builder().capacity(capacity).build());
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
        long baseHandle = 85_000L;
        long baseAddress = 0x300000L;
        for (int i = 0; i < frameCount; i++) {
            long handle = baseHandle + i;
            long address = baseAddress + i * 16L;
            fake.trackHandle(handle);
            fake.preloadMemory(address,
                    AudioFrame.fromPcm16(new short[] {(short) i}, 48_000, 1).pcmBytes());
        }
        // Emit the first frame and wait until the listener blocks the lane.
        fake.emit(frameEvent(streamHandle, baseHandle, baseAddress, 48_000, 1, 1));
        assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
        for (int i = 1; i < frameCount; i++) {
            fake.emit(frameEvent(
                    streamHandle, baseHandle + i, baseAddress + i * 16L, 48_000, 1, 1));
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
        // Push-only mode did not retain frames in the pull ring.
        assertThat(stream.nextFrame(Duration.ofMillis(20))).isEmpty();
        assertThat(pushed.get()).isLessThanOrEqualTo(frameCount);
    }

    @Test
    void fromParticipantSendsOptionsNoiseCancellationJsonAndSupportsIterable() throws Exception {
        long participantHandle = 6101L;
        long streamHandle = 7040L;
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

        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case AUDIO_STREAM_FROM_PARTICIPANT -> FfiResponse.newBuilder()
                    .setAudioStreamFromParticipant(
                            AudioStreamFromParticipantResponse.newBuilder()
                                    .setStream(OwnedAudioStream.newBuilder()
                                            .setHandle(FfiOwnedHandle.newBuilder()
                                                    .setId(streamHandle))
                                            .setInfo(AudioStreamInfo.newBuilder()
                                                    .setType(AudioStreamType
                                                            .AUDIO_STREAM_NATIVE)
                                                    .buildPartial())
                                            .buildPartial())
                                    .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };

        AudioStream stream = AudioStream.fromParticipant(
                participant,
                io.github.kongweiguang.livekit.rtc.track.TrackSource.MICROPHONE,
                AudioStream.Options.builder()
                        .sampleRate(24_000)
                        .numChannels(2)
                        .frameSizeMs(20)
                        .capacity(4)
                        .noiseCancellation(new NoiseCancellationOptions(
                                "rnnoise", Map.of("level", 2, "enabled", true)))
                        .build());
        cleanup.add(stream);

        AudioStreamFromParticipantRequest request = fake
                .lastRequest(FfiRequest.MessageCase.AUDIO_STREAM_FROM_PARTICIPANT)
                .getAudioStreamFromParticipant();
        assertThat(request.getParticipantHandle()).isEqualTo(participantHandle);
        assertThat(request.getType()).isEqualTo(AudioStreamType.AUDIO_STREAM_NATIVE);
        assertThat(request.getTrackSource()).isEqualTo(TrackSource.SOURCE_MICROPHONE);
        assertThat(request.getSampleRate()).isEqualTo(24_000);
        assertThat(request.getNumChannels()).isEqualTo(2);
        assertThat(request.getFrameSizeMs()).isEqualTo(20);
        assertThat(request.getQueueSizeFrames()).isEqualTo(4);
        assertThat(request.getAudioFilterModuleId()).isEqualTo("rnnoise");
        assertThat(request.getAudioFilterOptions())
                .contains("\"level\":2")
                .contains("\"enabled\":true");

        long frameHandle1 = 8041L;
        long frameHandle2 = 8042L;
        long address1 = 0x240000L;
        long address2 = 0x240100L;
        fake.trackHandle(frameHandle1);
        fake.trackHandle(frameHandle2);
        fake.preloadMemory(address1,
                AudioFrame.fromPcm16(new short[] {5, 8}, 24_000, 2).pcmBytes());
        fake.preloadMemory(address2,
                AudioFrame.fromPcm16(new short[] {6, 7, 9, 10}, 24_000, 2).pcmBytes());
        fake.emit(frameEvent(streamHandle, frameHandle1, address1, 24_000, 2, 1));
        fake.emit(frameEvent(streamHandle, frameHandle2, address2, 24_000, 2, 2));
        fake.emit(eosEvent(streamHandle));

        List<AudioFrame> frames = new ArrayList<>();
        for (AudioFrameEvent event : stream) {
            frames.add(event.frame());
        }
        assertThat(frames).hasSize(2);
        assertThat(frames.get(0).sampleRate()).isEqualTo(24_000);
        assertThat(frames.get(0).numChannels()).isEqualTo(2);
        assertThat(frames.get(1).pcm16())
                .containsExactly((short) 6, (short) 7, (short) 9, (short) 10);
        assertThat(fake.liveHandles).doesNotContain(frameHandle1, frameHandle2);
    }

    @Test
    void roomCloseCleansUpStreamsAttachedToRemoteTracks() throws Exception {
        long roomHandle = 9001L;
        long localHandle = 9002L;
        long remoteHandle = 9003L;
        long publicationHandle = 9004L;
        long trackHandle = 9005L;
        long streamHandle = 9006L;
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
            case NEW_AUDIO_STREAM -> newStreamResponse(streamHandle);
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
                                .setTrack(ownedTrack(trackHandle, "pub-sid-1", "remote-mic"))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        awaitCondition("remote audio track subscribed", () -> {
            var publication = room.remoteParticipants().get("remote")
                    .trackPublications().get("pub-sid-1");
            return publication != null && publication.track() instanceof RemoteAudioTrack;
        });
        RemoteAudioTrack track = (RemoteAudioTrack) room.remoteParticipants().get("remote")
                .trackPublications().get("pub-sid-1").track();

        AudioStream stream = AudioStream.fromTrack(track);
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
    void streamOpenedWhileTrackDetachesLosesRaceAndClosesNativeStream() throws Exception {
        long trackHandle = 6005L;
        long streamHandle = 7002L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalAudioTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch releaseRequest = new CountDownLatch(1);
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.NEW_AUDIO_STREAM) {
                requestStarted.countDown();
                try {
                    if (!releaseRequest.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("open release timed out");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        };
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        AtomicReference<AudioStream> opened = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread opener = new Thread(() -> {
            try {
                opened.set(AudioStream.fromTrack(track));
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "audio-stream-opener");
        opener.start();
        assertThat(requestStarted.await(5, TimeUnit.SECONDS)).isTrue();
        DomainInternals.detachTrackFromRoom(track);
        releaseRequest.countDown();
        opener.join(5_000);

        assertThat(opener.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(opened.get()).isNotNull();
        assertThat(DomainInternals.trackAttachedRoom(track)).isNull();
        assertThat(fake.liveHandles).doesNotContain(streamHandle);
        assertThat(countDrops(streamHandle)).isEqualTo(1);
        opened.get().close();
        assertThat(countDrops(streamHandle)).isEqualTo(1);
    }

    @Test
    void isEndedSignalsEosImmediatelyWhilePollFrameDrainsQueuedTailFrames() throws Exception {
        long trackHandle = 6006L;
        long streamHandle = 7003L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalAudioTrack track = standaloneTrack(trackHandle);
        cleanup.add(() -> DomainInternals.closeTrackHandle(track));

        long[] frameHandles = {8061L, 8062L, 8063L};
        long[] addresses = {0x250000L, 0x250100L, 0x250200L};
        for (int i = 0; i < 3; i++) {
            fake.trackHandle(frameHandles[i]);
            fake.preloadMemory(addresses[i],
                    AudioFrame.fromPcm16(new short[] {(short) (i + 1)}, 48_000, 1).pcmBytes());
        }
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        AudioStream stream = AudioStream.fromTrack(track);
        cleanup.add(stream);

        for (int i = 0; i < 3; i++) {
            fake.emit(frameEvent(streamHandle, frameHandles[i], addresses[i], 48_000, 1, 1));
        }
        fake.emit(eosEvent(streamHandle));
        awaitCondition("eos processed", stream::isEnded);

        // Invariant: isEnded() is true immediately on EOS signaling, even
        // though three frames are still buffered in the pull queue.
        assertThat(stream.isEnded()).isTrue();

        // pollFrame must drain every buffered frame before returning empty.
        List<Short> drained = new ArrayList<>();
        while (true) {
            Optional<AudioFrameEvent> event = stream.pollFrame(Duration.ofSeconds(1));
            if (event.isPresent()) {
                drained.add(event.get().frame().pcm16()[0]);
                continue;
            }
            // Empty poll + isEnded()=true means the queue is fully drained.
            assertThat(stream.isEnded()).isTrue();
            break;
        }
        assertThat(drained).containsExactly((short) 1, (short) 2, (short) 3);
    }

    @Test
    void optionsValidateAndDefaultsMatchPython() {
        AudioStream.Options defaults = AudioStream.Options.defaults();
        assertThat(defaults.sampleRate()).isEqualTo(48_000);
        assertThat(defaults.numChannels()).isEqualTo(1);
        assertThat(defaults.capacity()).isEqualTo(100).isPositive();
        assertThat(AudioStream.Options.builder().capacity(0).build().capacity())
                .isEqualTo(AudioStream.Options.DEFAULT_CAPACITY);
        assertThat(defaults.frameSizeMs()).isNull();
        assertThat(defaults.noiseCancellation()).isNull();

        assertThatThrownBy(() -> AudioStream.Options.builder().sampleRate(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AudioStream.Options.builder().numChannels(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AudioStream.Options.builder().capacity(-1).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AudioStream.Options.builder().frameSizeMs(0).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    @Test
    void shutdownFromOnFrameCallbackCompletesWithoutSelfDeadlockAndDisposesOnce()
            throws Exception {
        long trackHandle = 6050L;
        long streamHandle = 7050L;
        long frameHandle = 8050L;
        long address = 0x230000L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        fake.trackHandle(frameHandle);
        fake.preloadMemory(address,
                AudioFrame.fromPcm16(new short[] {5, 6}, 48_000, 1).pcmBytes());
        LocalAudioTrack track = standaloneTrack(trackHandle);
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();

        AudioStream stream = AudioStream.fromTrack(track);
        cleanup.add(stream);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch shutdownReturned = new CountDownLatch(1);
        stream.onFrame(event -> {
            entered.countDown();
            runtime.shutdown();
            shutdownReturned.countDown();
        });

        fake.emit(frameEvent(streamHandle, frameHandle, address, 48_000, 1, 2));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(shutdownReturned.await(5, TimeUnit.SECONDS)).isTrue();
        awaitCondition("runtime closed after onFrame shutdown",
                () -> runtime.state() == RuntimeState.CLOSED);
        assertThat(fake.disposeCalls.get()).isEqualTo(1);
    }

    @Test
    void processorContextRegistrationIsReleasedWhenCloseWinsRace() throws Exception {
        long trackHandle = 6051L;
        long streamHandle = 7051L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(streamHandle);
        LocalAudioTrack track = standaloneTrack(trackHandle);
        fake.requestHandler = request -> request.getMessageCase()
                == FfiRequest.MessageCase.NEW_AUDIO_STREAM
                        ? newStreamResponse(streamHandle)
                        : FfiResponse.getDefaultInstance();
        AudioStream stream = AudioStream.fromTrack(track);
        cleanup.add(stream);
        stream.close();

        AtomicBoolean tokenClosed = new AtomicBoolean();
        stream.installProcessorContextToken(() -> tokenClosed.set(true));
        assertThat(tokenClosed).isTrue();
        assertThat(stream.isEnded()).isTrue();
    }

    private LocalAudioTrack standaloneTrack(long trackHandle) {
        return new LocalAudioTrack(
                room,
                new TrackSnapshot("track-sid-" + trackHandle, "track",
                        io.github.kongweiguang.livekit.rtc.track.TrackKind.AUDIO,
                        StreamState.ACTIVE, false),
                trackHandle);
    }

    private static FfiResponse newStreamResponse(long streamHandle) {
        return FfiResponse.newBuilder()
                .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                        .setStream(OwnedAudioStream.newBuilder()
                                .setHandle(FfiOwnedHandle.newBuilder().setId(streamHandle))
                                .setInfo(AudioStreamInfo.newBuilder()
                                        .setType(AudioStreamType.AUDIO_STREAM_NATIVE)
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent frameEvent(
            long streamHandle,
            long frameHandle,
            long dataPtr,
            int sampleRate,
            int channels,
            int samplesPerChannel) {
        return FfiEvent.newBuilder()
                .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setFrameReceived(AudioFrameReceived.newBuilder()
                                .setFrame(OwnedAudioFrameBuffer.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder()
                                                .setId(frameHandle))
                                        .setInfo(AudioFrameBufferInfo.newBuilder()
                                                .setDataPtr(dataPtr)
                                                .setNumChannels(channels)
                                                .setSampleRate(sampleRate)
                                                .setSamplesPerChannel(samplesPerChannel))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent eosEvent(long streamHandle) {
        return FfiEvent.newBuilder()
                .setAudioStreamEvent(AudioStreamEvent.newBuilder()
                        .setStreamHandle(streamHandle)
                        .setEos(AudioStreamEOS.getDefaultInstance())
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
                        .setName("remote-mic")
                        .setKind(TrackKind.KIND_AUDIO)
                        .setSource(TrackSource.SOURCE_MICROPHONE)
                        .setSimulcasted(false)
                        .setWidth(0)
                        .setHeight(0)
                        .setMimeType("audio/opus")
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
                        .setKind(TrackKind.KIND_AUDIO)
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
