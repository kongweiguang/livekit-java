/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.Phase5TestSupport.FakeFfiTransport;
import io.github.kongweiguang.livekit.rtc.data.SipDTMF;
import io.github.kongweiguang.livekit.rtc.data.Transcription;
import io.github.kongweiguang.livekit.rtc.data.TranscriptionSegment;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishSipDtmfCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTranscriptionCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublicationInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.TranscriptionReceived;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class TranscriptionAndDtmfTest {

    private static final long ROOM_HANDLE = 1201L;
    private static final long LOCAL_HANDLE = 1202L;
    private static final long REMOTE_HANDLE = 1203L;
    private static final long PUBLICATION_HANDLE = 1204L;

    private FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;

    @BeforeEach
    void setUp() throws Exception {
        fake = new FakeFfiTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        Phase5TestSupport.emitRemoteParticipant(fake, ROOM_HANDLE, REMOTE_HANDLE, "remote");
        Phase5TestSupport.awaitCondition("remote connected",
                () -> room.remoteParticipants().containsKey("remote"));
    }

    @AfterEach
    void tearDown() {
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.unexpectedDrops).as("unexpected handle drops").isEmpty();
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
    }

    @Test
    void publishTranscriptionAndDtmfSendRequestsAndSurfaceErrors() throws Exception {
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.PUBLISH_TRANSCRIPTION) {
                var publish = request.getPublishTranscription();
                if ("bad".equals(publish.getParticipantIdentity())) {
                    fake.emit(FfiEvent.newBuilder()
                            .setPublishTranscription(PublishTranscriptionCallback.newBuilder()
                                    .setAsyncId(publish.getRequestAsyncId())
                                    .setError("transcription rejected")
                                    .buildPartial())
                            .buildPartial());
                } else {
                    fake.emit(FfiEvent.newBuilder()
                            .setPublishTranscription(PublishTranscriptionCallback.newBuilder()
                                    .setAsyncId(publish.getRequestAsyncId())
                                    .buildPartial())
                            .buildPartial());
                }
            } else if (request.getMessageCase()
                    == FfiRequest.MessageCase.PUBLISH_SIP_DTMF) {
                var dtmf = request.getPublishSipDtmf();
                if ("bad".equals(dtmf.getDigit())) {
                    fake.emit(FfiEvent.newBuilder()
                            .setPublishSipDtmf(PublishSipDtmfCallback.newBuilder()
                                    .setAsyncId(dtmf.getRequestAsyncId())
                                    .setError("dtmf rejected")
                                    .buildPartial())
                            .buildPartial());
                } else {
                    fake.emit(FfiEvent.newBuilder()
                            .setPublishSipDtmf(PublishSipDtmfCallback.newBuilder()
                                    .setAsyncId(dtmf.getRequestAsyncId())
                                    .buildPartial())
                            .buildPartial());
                }
            }
        };

        Transcription transcription = new Transcription(
                "remote",
                "track-sid-1",
                List.of(new TranscriptionSegment("seg-1", "hello world", 100, 900, true, "en")));
        room.localParticipant().publishTranscription(transcription).get(5, TimeUnit.SECONDS);

        FfiRequest transcriptionRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.PUBLISH_TRANSCRIPTION);
        var published = transcriptionRequest.getPublishTranscription();
        assertThat(published.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(published.getParticipantIdentity()).isEqualTo("remote");
        assertThat(published.getTrackId()).isEqualTo("track-sid-1");
        assertThat(published.getSegmentsCount()).isEqualTo(1);
        assertThat(published.getSegments(0).getId()).isEqualTo("seg-1");
        assertThat(published.getSegments(0).getText()).isEqualTo("hello world");
        assertThat(published.getSegments(0).getStartTime()).isEqualTo(100);
        assertThat(published.getSegments(0).getEndTime()).isEqualTo(900);
        assertThat(published.getSegments(0).getFinal()).isTrue();
        assertThat(published.getSegments(0).getLanguage()).isEqualTo("en");

        assertThatThrownBy(() -> room.localParticipant()
                .publishTranscription(new Transcription("bad", "t", List.of()))
                .get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class)
                .hasMessageContaining("transcription rejected");

        room.localParticipant().publishDtmf(5, "9").get(5, TimeUnit.SECONDS);
        FfiRequest dtmfRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.PUBLISH_SIP_DTMF);
        assertThat(dtmfRequest.getPublishSipDtmf().getLocalParticipantHandle())
                .isEqualTo(LOCAL_HANDLE);
        assertThat(dtmfRequest.getPublishSipDtmf().getCode()).isEqualTo(5);
        assertThat(dtmfRequest.getPublishSipDtmf().getDigit()).isEqualTo("9");

        assertThatThrownBy(() -> room.localParticipant().publishDtmf(1, "bad")
                .get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class)
                .hasMessageContaining("dtmf rejected");
    }

    @Test
    void incomingTranscriptionRoutesSegmentsParticipantAndPublication() throws Exception {
        fake.trackHandle(PUBLICATION_HANDLE);
        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setTrackPublished(TrackPublished.newBuilder()
                        .setParticipantIdentity("remote")
                        .setPublication(OwnedTrackPublication.newBuilder()
                                .setHandle(Phase5TestSupport.handle(PUBLICATION_HANDLE))
                                .setInfo(TrackPublicationInfo.newBuilder()
                                        .setSid("pub-track-1")
                                        .setName("mic")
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
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("remote publication added",
                () -> room.remoteParticipants().get("remote").trackPublications()
                        .containsKey("pub-track-1"));

        CountDownLatch listenerLatch = new CountDownLatch(1);
        CountDownLatch lambdaLatch = new CountDownLatch(1);
        AtomicReference<List<TranscriptionSegment>> listenerSegments = new AtomicReference<>();
        AtomicReference<Participant> listenerParticipant = new AtomicReference<>();
        AtomicReference<TrackPublication> listenerPublication = new AtomicReference<>();
        AtomicReference<List<TranscriptionSegment>> lambdaSegments = new AtomicReference<>();

        room.addListener(new RoomListener() {
            @Override
            public void onTranscriptionReceived(
                    Room room,
                    List<TranscriptionSegment> segments,
                    Participant participant,
                    TrackPublication publication) {
                listenerSegments.set(segments);
                listenerParticipant.set(participant);
                listenerPublication.set(publication);
                listenerLatch.countDown();
            }
        });
        room.onTranscriptionReceived((r, segments, participant, publication) -> {
            lambdaSegments.set(segments);
            lambdaLatch.countDown();
        });

        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setTranscriptionReceived(TranscriptionReceived.newBuilder()
                        .setParticipantIdentity("remote")
                        .setTrackSid("pub-track-1")
                        .addSegments(io.github.kongweiguang.livekit.rtc.internal.proto
                                .TranscriptionSegment.newBuilder()
                                .setId("seg-a")
                                .setText("spoken words")
                                .setStartTime(10)
                                .setEndTime(20)
                                .setFinal(true)
                                .setLanguage("en-US")
                                .buildPartial())
                        .buildPartial())
                .buildPartial());

        assertThat(listenerLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(lambdaLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(listenerSegments.get()).hasSize(1);
        assertThat(listenerSegments.get().get(0))
                .isEqualTo(new TranscriptionSegment(
                        "seg-a", "spoken words", 10, 20, true, "en-US"));
        assertThat(lambdaSegments.get()).hasSize(1);
        assertThat(listenerParticipant.get()).isNotNull();
        assertThat(listenerParticipant.get().identity()).isEqualTo("remote");
        assertThat(listenerPublication.get()).isNotNull();
        assertThat(listenerPublication.get().sid()).isEqualTo("pub-track-1");
    }

    @Test
    void incomingSipDtmfRoutesWithoutInvokingDataPacketListener() throws Exception {
        CountDownLatch dtmfLatch = new CountDownLatch(1);
        CountDownLatch lambdaLatch = new CountDownLatch(1);
        AtomicReference<SipDTMF> received = new AtomicReference<>();
        AtomicInteger dataPackets = new AtomicInteger();

        room.addListener(new RoomListener() {
            @Override
            public void onDataReceived(Room room, io.github.kongweiguang.livekit.rtc.data.DataPacket packet) {
                dataPackets.incrementAndGet();
            }

            @Override
            public void onSipDtmfReceived(Room room, SipDTMF dtmf) {
                received.set(dtmf);
                dtmfLatch.countDown();
            }
        });
        room.onSipDtmfReceived(dtmf -> lambdaLatch.countDown());

        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setDataPacketReceived(DataPacketReceived.newBuilder()
                        .setKind(DataPacketKind.KIND_RELIABLE)
                        .setParticipantIdentity("remote")
                        .setSipDtmf(io.github.kongweiguang.livekit.rtc.internal.proto.SipDTMF
                                .newBuilder()
                                .setCode(7)
                                .setDigit("*")
                                .buildPartial())
                        .buildPartial())
                .buildPartial());

        assertThat(dtmfLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(lambdaLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(dataPackets).hasValue(0);
        assertThat(received.get()).isNotNull();
        assertThat(received.get().code()).isEqualTo(7);
        assertThat(received.get().digit()).isEqualTo("*");
        assertThat(received.get().participant()).isNotNull();
        assertThat(received.get().participant().identity()).isEqualTo("remote");
    }
}
