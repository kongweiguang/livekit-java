/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.RoomTestSupport;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmProcessReverseStreamRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmProcessReverseStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmProcessStreamRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmProcessStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmSetStreamDelayRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmSetStreamDelayResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioFrameReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamFromParticipantResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamType;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LoadAudioFilterPluginRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.LoadAudioFilterPluginResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewApmResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioStreamResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioFrameBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedAudioStream;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedApm;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomSidChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.TokenRefreshed;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class AudioProcessingAndProcessorTest {

    private AudioTestFakeTransport fake;
    private FfiRuntime runtime;
    private Room room;

    @AfterEach
    void tearDown() {
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        if (fake != null) {
            assertThat(fake.dropsAfterDispose).as("drops after dispose").isEmpty();
            assertThat(fake.openBufferCount()).as("unclosed buffers").isZero();
            assertThat(fake.allDrops).as("duplicate drops").doesNotHaveDuplicates();
        }
    }

    @Test
    void apmProcessesInPlaceBufferRoundtripAndReleasesHandle() {
        fake = new AudioTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        long apmHandle = 7100L;
        fake.trackHandle(apmHandle);
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case NEW_APM -> FfiResponse.newBuilder()
                    .setNewApm(NewApmResponse.newBuilder()
                            .setApm(OwnedApm.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder().setId(apmHandle))
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            case APM_PROCESS_STREAM -> FfiResponse.newBuilder()
                    .setApmProcessStream(ApmProcessStreamResponse.getDefaultInstance())
                    .buildPartial();
            case APM_PROCESS_REVERSE_STREAM -> FfiResponse.newBuilder()
                    .setApmProcessReverseStream(
                            ApmProcessReverseStreamResponse.getDefaultInstance())
                    .buildPartial();
            case APM_SET_STREAM_DELAY -> FfiResponse.newBuilder()
                    .setApmSetStreamDelay(ApmSetStreamDelayResponse.getDefaultInstance())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.APM_PROCESS_STREAM) {
                ApmProcessStreamRequest apm = request.getApmProcessStream();
                mutateBuffer(fake, apm.getDataPtr(), 1);
            } else if (request.getMessageCase()
                    == FfiRequest.MessageCase.APM_PROCESS_REVERSE_STREAM) {
                ApmProcessReverseStreamRequest apm = request.getApmProcessReverseStream();
                mutateBuffer(fake, apm.getDataPtr(), 2);
            }
        };

        AudioProcessingModule module = new AudioProcessingModule(runtime, true, true, false, true);
        var newApm = fake.lastRequest(FfiRequest.MessageCase.NEW_APM).getNewApm();
        assertThat(newApm.getEchoCancellerEnabled()).isTrue();
        assertThat(newApm.getNoiseSuppressionEnabled()).isTrue();
        assertThat(newApm.getHighPassFilterEnabled()).isFalse();
        assertThat(newApm.getGainControllerEnabled()).isTrue();

        AudioFrame input = AudioFrame.fromPcm16(new short[] {10, 20, 30}, 48_000, 1);
        AudioFrame processed = module.processStream(input);
        assertThat(input.pcm16()).containsExactly((short) 10, (short) 20, (short) 30);
        assertThat(processed.pcm16()).containsExactly((short) 11, (short) 21, (short) 31);
        ApmProcessStreamRequest processRequest = fake
                .lastRequest(FfiRequest.MessageCase.APM_PROCESS_STREAM)
                .getApmProcessStream();
        assertThat(processRequest.getApmHandle()).isEqualTo(apmHandle);
        assertThat(processRequest.getSampleRate()).isEqualTo(48_000);
        assertThat(processRequest.getNumChannels()).isEqualTo(1);
        assertThat(processRequest.getSize()).isEqualTo(6);
        assertThat(processRequest.getDataPtr()).isNotZero();
        assertThat(fake.openBufferCount()).isZero();

        AudioFrame reversed = module.processReverseStream(input);
        assertThat(reversed.pcm16()).containsExactly((short) 12, (short) 22, (short) 32);
        ApmProcessReverseStreamRequest reverseRequest = fake
                .lastRequest(FfiRequest.MessageCase.APM_PROCESS_REVERSE_STREAM)
                .getApmProcessReverseStream();
        assertThat(reverseRequest.getApmHandle()).isEqualTo(apmHandle);
        assertThat(reverseRequest.getDataPtr()).isNotZero();

        module.setStreamDelayMs(120);
        ApmSetStreamDelayRequest delay = fake
                .lastRequest(FfiRequest.MessageCase.APM_SET_STREAM_DELAY)
                .getApmSetStreamDelay();
        assertThat(delay.getApmHandle()).isEqualTo(apmHandle);
        assertThat(delay.getDelayMs()).isEqualTo(120);

        module.close();
        module.close();
        assertThat(fake.liveHandles).doesNotContain(apmHandle);
        assertThat(fake.allDrops.stream().filter(id -> id == apmHandle).count()).isEqualTo(1);
        assertThatThrownBy(() -> module.processStream(input))
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("closed");
    }

    @Test
    void apmErrorResponseFailsAndStillClosesBuffer() {
        fake = new AudioTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        long apmHandle = 7101L;
        fake.trackHandle(apmHandle);
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case NEW_APM -> FfiResponse.newBuilder()
                    .setNewApm(NewApmResponse.newBuilder()
                            .setApm(OwnedApm.newBuilder()
                                    .setHandle(FfiOwnedHandle.newBuilder().setId(apmHandle))
                                    .buildPartial())
                            .buildPartial())
                    .buildPartial();
            case APM_PROCESS_STREAM -> FfiResponse.newBuilder()
                    .setApmProcessStream(ApmProcessStreamResponse.newBuilder()
                            .setError("bad-frame")
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
        AudioProcessingModule module = new AudioProcessingModule(runtime, false, false, true, false);
        assertThatThrownBy(() -> module.processStream(
                AudioFrame.fromPcm16(new short[] {1}, 48_000, 1)))
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("bad-frame");
        assertThat(fake.openBufferCount()).isZero();
        module.close();
    }

    @Test
    void audioFilterSendsPluginRequestAndPropagatesErrors() {
        fake = new AudioTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        fake.requestHandler = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.LOAD_AUDIO_FILTER_PLUGIN) {
                return FfiResponse.newBuilder()
                        .setLoadAudioFilterPlugin(
                                LoadAudioFilterPluginResponse.getDefaultInstance())
                        .buildPartial();
            }
            return FfiResponse.getDefaultInstance();
        };
        AudioFilter filter = new AudioFilter(runtime, "rnnoise", "/plugins/rnnoise.so",
                List.of("libdep.so"));
        LoadAudioFilterPluginRequest pluginRequest = fake
                .lastRequest(FfiRequest.MessageCase.LOAD_AUDIO_FILTER_PLUGIN)
                .getLoadAudioFilterPlugin();
        assertThat(pluginRequest.getModuleId()).isEqualTo("rnnoise");
        assertThat(pluginRequest.getPluginPath()).isEqualTo("/plugins/rnnoise.so");
        assertThat(pluginRequest.getDependenciesList()).containsExactly("libdep.so");
        assertThat(filter.moduleId()).isEqualTo("rnnoise");
        assertThat(filter.path()).isEqualTo("/plugins/rnnoise.so");
        assertThat(filter.dependencies()).containsExactly("libdep.so");
        filter.close();
        filter.close();

        fake.requestHandler = request -> FfiResponse.newBuilder()
                .setLoadAudioFilterPlugin(LoadAudioFilterPluginResponse.newBuilder()
                        .setError("missing-library")
                        .buildPartial())
                .buildPartial();
        assertThatThrownBy(() -> new AudioFilter(runtime, "bad", "/missing.so", List.of()))
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("missing-library");
    }

    @Test
    void frameProcessorProcessesFramesIsolatesExceptionsAndSyncsMetadata() throws Exception {
        fake = new AudioTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        long roomHandle = 7200L;
        long localHandle = 7201L;
        long trackHandle = 7202L;
        long streamHandle = 7203L;
        for (long handle : new long[] {
                roomHandle, localHandle, trackHandle, streamHandle}) {
            fake.trackHandle(handle);
        }
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case CONNECT -> FfiResponse.newBuilder()
                    .setConnect(ConnectResponse.newBuilder()
                            .setAsyncId(request.getConnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            case NEW_AUDIO_STREAM -> FfiResponse.newBuilder()
                    .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                            .setStream(ownedStream(streamHandle))
                            .buildPartial())
                    .buildPartial();
            case AUDIO_STREAM_FROM_PARTICIPANT -> FfiResponse.newBuilder()
                    .setAudioStreamFromParticipant(
                            AudioStreamFromParticipantResponse.newBuilder()
                                    .setStream(ownedStream(streamHandle + 10))
                                    .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
        room = RoomTestSupport.room(runtime);
        CompletableFuture<Void> connected = room.connect("ws://example", "token-1");
        ConnectRequest connect = fake.lastRequest(FfiRequest.MessageCase.CONNECT).getConnect();
        fake.trackHandle(streamHandle + 10);
        fake.emit(FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(connect.getRequestAsyncId())
                        .setResult(ConnectCallback.Result.newBuilder()
                                .setRoom(OwnedRoom.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder()
                                                .setId(roomHandle))
                                        .setInfo(RoomInfo.newBuilder()
                                                .setSid("sid-1")
                                                .setName("room-1")
                                                .setMetadata("")
                                                .setLossyDcBufferedAmountLowThreshold(0L)
                                                .setReliableDcBufferedAmountLowThreshold(0L)
                                                .setEmptyTimeout(0)
                                                .setDepartureTimeout(0)
                                                .setMaxParticipants(100)
                                                .setCreationTime(0L)
                                                .setNumParticipants(1)
                                                .setNumPublishers(0)
                                                .setActiveRecording(false)
                                                .buildPartial())
                                        .buildPartial())
                                .setLocalParticipant(ownedParticipant(localHandle))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        connected.get(5, TimeUnit.SECONDS);

        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("track-sid-1", "mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        DomainInternals.attachTrackToRoom(track, room);

        RecordingProcessor processor = new RecordingProcessor();
        AudioStream stream = AudioStream.fromTrack(
                track,
                AudioStream.Options.builder()
                        .frameProcessor(processor)
                        .capacity(8)
                        .build());
        awaitCondition("processor initial lifecycle callbacks",
                () -> !processor.streamInfoUpdates.isEmpty()
                        && !processor.credentialsUpdates.isEmpty());
        assertThat(processor.streamInfoUpdates.get(0)[0]).isEqualTo("room-1");
        assertThat(processor.credentialsUpdates)
                .containsExactly(List.of("token-1", "ws://example"));
        assertThat(AudioStream.Options.builder().frameProcessor(processor).build()
                .resolveAutoCloseFrameProcessor(false)).isFalse();
        assertThat(AudioStream.Options.builder().frameProcessor(processor).build()
                .resolveAutoCloseFrameProcessor(true)).isTrue();

        // Processed frame is transformed.
        long frameHandle1 = 7301L;
        long frameHandle2 = 7302L;
        long frameHandle3 = 7303L;
        for (long handle : new long[] {frameHandle1, frameHandle2, frameHandle3}) {
            fake.trackHandle(handle);
        }
        long address1 = 0x300000L;
        long address2 = 0x300100L;
        long address3 = 0x300200L;
        fake.preloadMemory(address1,
                AudioFrame.fromPcm16(new short[] {1, 2}, 48_000, 1).pcmBytes());
        fake.preloadMemory(address2,
                AudioFrame.fromPcm16(new short[] {3, 4}, 48_000, 1).pcmBytes());
        fake.preloadMemory(address3,
                AudioFrame.fromPcm16(new short[] {5, 6}, 48_000, 1).pcmBytes());
        fake.emit(frameEvent(streamHandle, frameHandle1, address1, 48_000, 1, 2));
        AudioFrame processed = stream.nextFrame(java.time.Duration.ofSeconds(5))
                .orElseThrow().frame();
        assertThat(processed.pcm16()).containsExactly((short) 2, (short) 3);

        // Processor exception is isolated and original frame is passed through.
        processor.failNext = true;
        fake.emit(frameEvent(streamHandle, frameHandle2, address2, 48_000, 1, 2));
        AudioFrame fallback = stream.nextFrame(java.time.Duration.ofSeconds(5))
                .orElseThrow().frame();
        assertThat(fallback.pcm16()).containsExactly((short) 3, (short) 4);

        // Disabled processor passes frame through unchanged.
        processor.setEnabled(false);
        fake.emit(frameEvent(streamHandle, frameHandle3, address3, 48_000, 1, 2));
        AudioFrame disabled = stream.nextFrame(java.time.Duration.ofSeconds(5))
                .orElseThrow().frame();
        assertThat(disabled.pcm16()).containsExactly((short) 5, (short) 6);
        assertThat(processor.processCount).isEqualTo(2);

        // Token refresh reaches processor credentials hook.
        fake.emit(FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder()
                        .setRoomHandle(roomHandle)
                        .setTokenRefreshed(TokenRefreshed.newBuilder().setToken("token-2"))
                        .buildPartial())
                .buildPartial());
        awaitCondition("processor credentials updated",
                () -> processor.credentialsUpdates.stream()
                        .anyMatch(entry -> "token-2".equals(entry.get(0))));
        assertThat(processor.credentialsUpdates)
                .contains(List.of("token-2", "ws://example"));

        DomainInternals.detachTrackFromRoom(track);
        awaitCondition("processor metadata cleared",
                () -> processor.streamInfoCleared >= 1 && processor.credentialsCleared >= 1);
        assertThat(stream.isEnded()).isTrue();
        assertThat(processor.closed).isFalse();

        // fromParticipant default auto-closes the processor.
        RecordingProcessor participantProcessor = new RecordingProcessor();
        AudioStream participantStream = AudioStream.fromParticipant(
                room.localParticipant(),
                TrackSource.MICROPHONE,
                AudioStream.Options.builder()
                        .frameProcessor(participantProcessor)
                        .build());
        participantStream.close();
        assertThat(participantProcessor.closed).isTrue();
        DomainInternals.closeTrackHandle(track);
    }

    @Test
    void frameProcessorLifecycleCallbackBlockingOnRoomSidDoesNotDeadlockStateLane()
            throws Exception {
        fake = new AudioTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        long roomHandle = 7400L;
        long localHandle = 7401L;
        long trackHandle = 7402L;
        long streamHandle = 7403L;
        for (long handle : new long[] {roomHandle, localHandle, trackHandle, streamHandle}) {
            fake.trackHandle(handle);
        }
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case CONNECT -> FfiResponse.newBuilder()
                    .setConnect(ConnectResponse.newBuilder()
                            .setAsyncId(request.getConnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            case NEW_AUDIO_STREAM -> FfiResponse.newBuilder()
                    .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                            .setStream(ownedStream(streamHandle))
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
        room = RoomTestSupport.room(runtime);
        CompletableFuture<Void> connected = room.connect("ws://example", "token-1");
        ConnectRequest connect = fake.lastRequest(FfiRequest.MessageCase.CONNECT).getConnect();
        fake.emit(FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(connect.getRequestAsyncId())
                        .setResult(ConnectCallback.Result.newBuilder()
                                .setRoom(OwnedRoom.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder().setId(roomHandle))
                                        .setInfo(RoomInfo.newBuilder()
                                                .setName("room-nosid")
                                                .setMetadata("")
                                                .setLossyDcBufferedAmountLowThreshold(0L)
                                                .setReliableDcBufferedAmountLowThreshold(0L)
                                                .setEmptyTimeout(0)
                                                .setDepartureTimeout(0)
                                                .setMaxParticipants(100)
                                                .setCreationTime(0L)
                                                .setNumParticipants(1)
                                                .setNumPublishers(0)
                                                .setActiveRecording(false)
                                                .buildPartial())
                                        .buildPartial())
                                .setLocalParticipant(ownedParticipant(localHandle))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        connected.get(5, TimeUnit.SECONDS);

        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("track-nosid", "mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        FrameProcessor<AudioFrame> processor = new FrameProcessor<>() {
            @Override
            public AudioFrame process(AudioFrame frame) {
                return frame;
            }

            @Override
            public void onStreamInfoUpdated(
                    String roomName, String participantIdentity, String publicationSid) {
                entered.countDown();
                room.sid().join();
                finished.countDown();
            }
        };
        AudioStream stream = AudioStream.fromTrack(
                track, AudioStream.Options.builder().frameProcessor(processor).build());
        // Old Track implementation invoked the processor listener synchronously
        // on this state-lane task, deadlocking when the listener awaited SID.
        RoomInternals.stateMachine(room).executeOnLane(
                () -> DomainInternals.attachTrackToRoom(track, room));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        fake.emit(FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder()
                        .setRoomHandle(roomHandle)
                        .setRoomSidChanged(RoomSidChanged.newBuilder()
                                .setSid("sid-late")
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(finished.await(5, TimeUnit.SECONDS)).isTrue();
        stream.close();
        DomainInternals.detachTrackFromRoom(track);
        DomainInternals.closeTrackHandle(track);
    }

    @Test
    void autoClosedProcessorCloseCallingRoomDisconnectJoinDoesNotDeadlockStateLane()
            throws Exception {
        fake = new AudioTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        long roomHandle = 7500L;
        long localHandle = 7501L;
        long trackHandle = 7502L;
        long streamHandle = 7503L;
        for (long handle : new long[] {roomHandle, localHandle, trackHandle, streamHandle}) {
            fake.trackHandle(handle);
        }
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case CONNECT -> FfiResponse.newBuilder()
                    .setConnect(ConnectResponse.newBuilder()
                            .setAsyncId(request.getConnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            case NEW_AUDIO_STREAM -> FfiResponse.newBuilder()
                    .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                            .setStream(ownedStream(streamHandle))
                            .buildPartial())
                    .buildPartial();
            case DISCONNECT -> FfiResponse.newBuilder()
                    .setDisconnect(DisconnectResponse.newBuilder()
                            .setAsyncId(request.getDisconnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.DISCONNECT) {
                long asyncId = request.getDisconnect().getRequestAsyncId();
                fake.emit(FfiEvent.newBuilder()
                        .setDisconnect(DisconnectCallback.newBuilder()
                                .setAsyncId(asyncId)
                                .buildPartial())
                        .buildPartial());
            }
        };
        room = RoomTestSupport.room(runtime);
        CompletableFuture<Void> connected = room.connect("ws://example", "token-1");
        ConnectRequest connect = fake.lastRequest(FfiRequest.MessageCase.CONNECT).getConnect();
        fake.emit(FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(connect.getRequestAsyncId())
                        .setResult(ConnectCallback.Result.newBuilder()
                                .setRoom(OwnedRoom.newBuilder()
                                        .setHandle(FfiOwnedHandle.newBuilder().setId(roomHandle))
                                        .setInfo(RoomInfo.newBuilder()
                                                .setSid("sid-close")
                                                .setName("room-close")
                                                .setMetadata("")
                                                .setLossyDcBufferedAmountLowThreshold(0L)
                                                .setReliableDcBufferedAmountLowThreshold(0L)
                                                .setEmptyTimeout(0)
                                                .setDepartureTimeout(0)
                                                .setMaxParticipants(100)
                                                .setCreationTime(0L)
                                                .setNumParticipants(1)
                                                .setNumPublishers(0)
                                                .setActiveRecording(false)
                                                .buildPartial())
                                        .buildPartial())
                                .setLocalParticipant(ownedParticipant(localHandle))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        connected.get(5, TimeUnit.SECONDS);

        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("track-close", "mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        CompletableFuture<Void> attached = new CompletableFuture<>();
        RoomInternals.stateMachine(room).executeOnLane(() -> {
            DomainInternals.attachTrackToRoom(track, room);
            attached.complete(null);
        });
        attached.get(5, TimeUnit.SECONDS);

        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        FrameProcessor<AudioFrame> processor = new FrameProcessor<>() {
            @Override
            public AudioFrame process(AudioFrame frame) {
                return frame;
            }

            @Override
            public void onStreamInfoUpdated(
                    String roomName, String participantIdentity, String publicationSid) {
                entered.countDown();
            }

            @Override
            public void onStreamInfoCleared() {
                events.add("stream-info-cleared");
            }

            @Override
            public void onCredentialsCleared() {
                events.add("credentials-cleared");
            }

            @Override
            public void close() {
                room.disconnect().join();
                events.add("closed");
                closed.countDown();
            }
        };
        AudioStream stream = AudioStream.fromTrack(track,
                AudioStream.Options.builder()
                        .frameProcessor(processor)
                        .autoCloseFrameProcessor(true)
                        .build());
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> detachDone = new CompletableFuture<>();
        RoomInternals.stateMachine(room).executeOnLane(() -> {
            DomainInternals.detachTrackFromRoom(track);
            DomainInternals.closeTrackHandle(track);
            detachDone.complete(null);
        });
        detachDone.get(5, TimeUnit.SECONDS);
        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(events).containsSequence(
                "stream-info-cleared", "credentials-cleared", "closed");
        assertThat(stream.isEnded()).isTrue();
    }

    @Test
    void processorContextSnapshotsNeverLeakNextSessionCredentialsOrMetadata()
            throws Exception {
        fake = new AudioTestFakeTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        long roomHandleA = 7600L;
        long localHandleA = 7601L;
        long trackHandleA = 7602L;
        long streamHandleA = 7603L;
        long roomHandleB = 7610L;
        long localHandleB = 7611L;
        for (long handle : new long[] {
                roomHandleA, localHandleA, trackHandleA, streamHandleA,
                roomHandleB, localHandleB}) {
            fake.trackHandle(handle);
        }
        fake.requestHandler = request -> switch (request.getMessageCase()) {
            case CONNECT -> FfiResponse.newBuilder()
                    .setConnect(ConnectResponse.newBuilder()
                            .setAsyncId(request.getConnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            case NEW_AUDIO_STREAM -> FfiResponse.newBuilder()
                    .setNewAudioStream(NewAudioStreamResponse.newBuilder()
                            .setStream(ownedStream(streamHandleA))
                            .buildPartial())
                    .buildPartial();
            case DISCONNECT -> FfiResponse.newBuilder()
                    .setDisconnect(DisconnectResponse.newBuilder()
                            .setAsyncId(request.getDisconnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial();
            default -> FfiResponse.getDefaultInstance();
        };
        room = RoomTestSupport.room(runtime);

        // Session A connect.
        CompletableFuture<Void> connectedA = room.connect("ws://session-a", "session-a-secret-token");
        ConnectRequest connectA = fake.lastRequest(FfiRequest.MessageCase.CONNECT).getConnect();
        fake.emit(FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(connectA.getRequestAsyncId())
                        .setResult(connectCallbackResult(
                                roomHandleA, localHandleA, "room-a", "sid-a"))
                        .buildPartial())
                .buildPartial());
        connectedA.get(5, TimeUnit.SECONDS);

        LocalAudioTrack trackA = new LocalAudioTrack(
                room,
                new TrackSnapshot("track-a", "mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandleA);
        CompletableFuture<Void> attached = new CompletableFuture<>();
        RoomInternals.stateMachine(room).executeOnLane(() -> {
            DomainInternals.attachTrackToRoom(trackA, room);
            attached.complete(null);
        });
        attached.get(5, TimeUnit.SECONDS);

        CountDownLatch processorEntered = new CountDownLatch(1);
        CountDownLatch releaseProcessor = new CountDownLatch(1);
        CountDownLatch processorClosed = new CountDownLatch(1);
        List<String> credentials = new CopyOnWriteArrayList<>();
        List<String> streamInfos = new CopyOnWriteArrayList<>();
        FrameProcessor<AudioFrame> processorA = new FrameProcessor<>() {
            @Override
            public AudioFrame process(AudioFrame frame) {
                return frame;
            }

            @Override
            public void onStreamInfoUpdated(
                    String roomName, String participantIdentity, String publicationSid) {
                streamInfos.add(roomName + ":" + participantIdentity + ":" + publicationSid);
                processorEntered.countDown();
                try {
                    releaseProcessor.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void onCredentialsUpdated(String token, String url) {
                credentials.add(token + "@" + url);
            }

            @Override
            public void close() {
                processorClosed.countDown();
            }
        };
        AudioStream streamA = AudioStream.fromTrack(trackA,
                AudioStream.Options.builder()
                        .frameProcessor(processorA)
                        .autoCloseFrameProcessor(true)
                        .build());
        assertThat(processorEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch refreshSeen = new CountDownLatch(1);
        AutoCloseable refreshRegistration = room.addListener(new RoomListener() {
            @Override
            public void onTokenRefreshed(Room r) {
                refreshSeen.countDown();
            }
        });
        fake.emit(FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder()
                        .setRoomHandle(roomHandleA)
                        .setTokenRefreshed(TokenRefreshed.newBuilder()
                                .setToken("session-a-refreshed-token")
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(refreshSeen.await(5, TimeUnit.SECONDS)).isTrue();
        refreshRegistration.close();

        try {
            // Disconnect Session A and detach its track while the processor lane is blocked.
            CompletableFuture<Void> disconnectedA = room.disconnect();
            long disconnectId = fake.lastRequest(FfiRequest.MessageCase.DISCONNECT)
                    .getDisconnect().getRequestAsyncId();
            fake.emit(FfiEvent.newBuilder()
                    .setDisconnect(DisconnectCallback.newBuilder()
                            .setAsyncId(disconnectId)
                            .buildPartial())
                    .buildPartial());
            disconnectedA.get(5, TimeUnit.SECONDS);
            CompletableFuture<Void> detached = new CompletableFuture<>();
            RoomInternals.stateMachine(room).executeOnLane(() -> {
                DomainInternals.detachTrackFromRoom(trackA);
                DomainInternals.closeTrackHandle(trackA);
                detached.complete(null);
            });
            detached.get(5, TimeUnit.SECONDS);

            // Reuse the same Room for Session B with different URL and token.
            CompletableFuture<Void> connectedB =
                    room.connect("ws://session-b", "session-b-secret-token");
            ConnectRequest connectB = fake.lastRequest(FfiRequest.MessageCase.CONNECT).getConnect();
            fake.emit(FfiEvent.newBuilder()
                    .setConnect(ConnectCallback.newBuilder()
                            .setAsyncId(connectB.getRequestAsyncId())
                            .setResult(connectCallbackResult(
                                    roomHandleB, localHandleB, "room-b", "sid-b"))
                            .buildPartial())
                    .buildPartial());
            connectedB.get(5, TimeUnit.SECONDS);
        } finally {
            releaseProcessor.countDown();
        }
        assertThat(processorClosed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(streamA.isEnded()).isTrue();
        assertThat(credentials)
                .noneMatch(entry -> entry.contains("session-b-secret-token")
                        || entry.contains("ws://session-b"));
        assertThat(streamInfos).noneMatch(entry -> entry.contains("room-b"));
    }

    private static ConnectCallback.Result connectCallbackResult(
            long roomHandle,
            long localHandle,
            String roomName,
            String sid) {
        return ConnectCallback.Result.newBuilder()
                .setRoom(OwnedRoom.newBuilder()
                        .setHandle(FfiOwnedHandle.newBuilder().setId(roomHandle))
                        .setInfo(RoomInfo.newBuilder()
                                .setSid(sid)
                                .setName(roomName)
                                .setMetadata("")
                                .setLossyDcBufferedAmountLowThreshold(0L)
                                .setReliableDcBufferedAmountLowThreshold(0L)
                                .setEmptyTimeout(0)
                                .setDepartureTimeout(0)
                                .setMaxParticipants(100)
                                .setCreationTime(0L)
                                .setNumParticipants(1)
                                .setNumPublishers(0)
                                .setActiveRecording(false)
                                .buildPartial())
                        .buildPartial())
                .setLocalParticipant(ownedParticipant(localHandle))
                .buildPartial();
    }

    private static OwnedAudioStream ownedStream(long handleId) {
        return OwnedAudioStream.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                .setInfo(AudioStreamInfo.newBuilder()
                        .setType(AudioStreamType.AUDIO_STREAM_NATIVE)
                        .buildPartial())
                .buildPartial();
    }

    private static OwnedParticipant ownedParticipant(long handleId) {
        return OwnedParticipant.newBuilder()
                .setHandle(FfiOwnedHandle.newBuilder().setId(handleId))
                .setInfo(ParticipantInfo.newBuilder()
                        .setSid("p-sid")
                        .setName("local")
                        .setIdentity("local")
                        .setState(ParticipantState.PARTICIPANT_STATE_JOINED)
                        .setMetadata("")
                        .setKind(ParticipantKind.PARTICIPANT_KIND_STANDARD)
                        .setDisconnectReason(io.github.kongweiguang.livekit.rtc.internal.proto
                                .DisconnectReason.UNKNOWN_REASON)
                        .setJoinedAt(0L)
                        .setClientProtocol(1)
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

    private static void mutateBuffer(AudioTestFakeTransport fake, long address, int delta) {
        byte[] current = fake.memory.get(address);
        byte[] mutated = new byte[current.length];
        for (int i = 0; i + 1 < current.length; i += 2) {
            int low = current[i] & 0xFF;
            int high = current[i + 1] << 8;
            short sample = (short) ((low | high) + delta);
            mutated[i] = (byte) (sample & 0xFF);
            mutated[i + 1] = (byte) ((sample >> 8) & 0xFF);
        }
        fake.memory.put(address, mutated);
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            java.util.concurrent.locks.LockSupport.parkNanos(
                    TimeUnit.MILLISECONDS.toNanos(2));
        }
    }

    private static final class RecordingProcessor extends FrameProcessor<AudioFrame> {

        final List<String[]> streamInfoUpdates = new CopyOnWriteArrayList<>();
        final List<List<String>> credentialsUpdates = new CopyOnWriteArrayList<>();
        final List<String> events = new CopyOnWriteArrayList<>();
        int streamInfoCleared;
        int credentialsCleared;
        int processCount;
        boolean failNext;
        boolean closed;

        @Override
        public AudioFrame process(AudioFrame frame) {
            processCount++;
            if (failNext) {
                failNext = false;
                throw new IllegalStateException("processor boom");
            }
            short[] samples = frame.pcm16();
            for (int i = 0; i < samples.length; i++) {
                samples[i] = (short) (samples[i] + 1);
            }
            return AudioFrame.fromPcm16(samples, frame.sampleRate(), frame.numChannels());
        }

        @Override
        public void onStreamInfoUpdated(
                String roomName, String participantIdentity, String publicationSid) {
            streamInfoUpdates.add(new String[] {roomName, participantIdentity, publicationSid});
            events.add("stream-info");
        }

        @Override
        public void onStreamInfoCleared() {
            streamInfoCleared++;
            events.add("stream-info-cleared");
        }

        @Override
        public void onCredentialsUpdated(String token, String url) {
            credentialsUpdates.add(List.of(token, url));
            events.add("credentials");
        }

        @Override
        public void onCredentialsCleared() {
            credentialsCleared++;
            events.add("credentials-cleared");
        }

        @Override
        public void close() {
            closed = true;
            events.add("closed");
        }
    }
}
