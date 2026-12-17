/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.ActiveSpeakersChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.AttributesEntry;
import io.github.kongweiguang.livekit.rtc.internal.proto.BufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionQualityChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.Disconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.EnableRemoteTrackPublicationRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.EnableRemoteTrackPublicationResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackMuteRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackMuteResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackRepublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantActive;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantAttributesChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantDisconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantNameChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantPermissionChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantsUpdated;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalAttributesCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalAttributesRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalAttributesResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalMetadataCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalMetadataRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalMetadataResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalNameCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalNameRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalNameResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetRemoteTrackPublicationQualityRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetRemoteTrackPublicationQualityResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetSubscribedRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetSubscribedResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetTrackSubscriptionPermissionsRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetTrackSubscriptionPermissionsResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackMuted;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublicationInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscriptionFailed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnmuted;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnsubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.UnpublishTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.UnpublishTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.UnpublishTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.UserPacket;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.participant.ConnectionQuality;
import io.github.kongweiguang.livekit.rtc.participant.LocalParticipant;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKindDetail;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantState;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.AudioEncoding;
import io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature;
import io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.ParticipantTrackPermission;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.Track;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackPublicationSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import io.github.kongweiguang.livekit.rtc.track.VideoEncoding;
import io.github.kongweiguang.livekit.rtc.track.VideoQuality;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class RoomParticipantsAndTracksTest {

    private static final long ROOM_HANDLE = 1001L;
    private static final long LOCAL_HANDLE = 1002L;
    private static final long REMOTE_HANDLE = 1003L;
    private static final long REMOTE_PUB_HANDLE = 1004L;

    private FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;

    @BeforeEach
    void setUp() {
        fake = new FakeFfiTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = new Room(runtime);
    }

    @AfterEach
    void tearDown() {
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
        assertThat(fake.dropsAfterDispose).as("drops after dispose").isEmpty();
        assertThat(fake.allDrops).as("duplicate handle drops").doesNotHaveDuplicates();
        assertThat(fake.openBufferCount()).as("unclosed native buffers").isZero();
    }

    @Test
    void initialSnapshotInstalledBeforeReadinessAndExposesUnmodifiableViews() throws Exception {
        AtomicReference<String> localAtReady = new AtomicReference<>();
        AtomicReference<Set<String>> remotesAtReady = new AtomicReference<>();
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.READY_FOR_ROOM_EVENT) {
                try {
                    localAtReady.set(room.localParticipant().identity());
                    remotesAtReady.set(Set.copyOf(room.remoteParticipants().keySet()));
                } catch (Throwable t) {
                    localAtReady.set("ERR:" + t);
                }
            }
        };
        fake.trackHandle(ROOM_HANDLE);
        fake.trackHandle(LOCAL_HANDLE);
        fake.trackHandle(REMOTE_HANDLE);
        fake.trackHandle(REMOTE_PUB_HANDLE);

        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastRequest(FfiRequest.MessageCase.CONNECT).getConnect().getRequestAsyncId();
        OwnedParticipant local = ownedParticipant(
                LOCAL_HANDLE,
                "sid-local",
                "local",
                "Local Name",
                "local-metadata",
                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind.PARTICIPANT_KIND_AGENT,
                List.of(io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKindDetail
                        .PARTICIPANT_KIND_DETAIL_CLOUD_AGENT),
                Map.of("role", "host"),
                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                        .PARTICIPANT_STATE_JOINED,
                io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.UNKNOWN_REASON);
        OwnedParticipant remote = ownedParticipant(
                REMOTE_HANDLE,
                "sid-remote",
                "remote",
                "Remote Name",
                "remote-metadata",
                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                        .PARTICIPANT_KIND_STANDARD,
                List.of(),
                Map.of("team", "core"),
                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                        .PARTICIPANT_STATE_ACTIVE,
                io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.UNKNOWN_REASON);
        OwnedTrackPublication publication = ownedTrackPublication(
                REMOTE_PUB_HANDLE,
                "pub-1",
                "remote-mic",
                TrackKind.AUDIO,
                TrackSource.MICROPHONE,
                false,
                0,
                0,
                "audio/opus",
                false,
                List.of(AudioTrackFeature.STEREO),
                List.of(FrameMetadataFeature.FRAME_ID));
        fake.emit(connectResultEvent(
                asyncId,
                ROOM_HANDLE,
                roomInfo("sid-room", "demo"),
                local,
                List.of(new ParticipantWithTracks(remote, List.of(publication)))));
        connectFuture.get(5, TimeUnit.SECONDS);

        assertThat(localAtReady.get()).isEqualTo("local");
        assertThat(remotesAtReady.get()).containsExactly("remote");
        assertThat(lastRequest(FfiRequest.MessageCase.READY_FOR_ROOM_EVENT)
                .getReadyForRoomEvent().getRoomHandle()).isEqualTo(ROOM_HANDLE);

        LocalParticipant localParticipant = room.localParticipant();
        assertThat(localParticipant.sid()).isEqualTo("sid-local");
        assertThat(localParticipant.identity()).isEqualTo("local");
        assertThat(localParticipant.name()).isEqualTo("Local Name");
        assertThat(localParticipant.metadata()).isEqualTo("local-metadata");
        assertThat(localParticipant.attributes()).containsEntry("role", "host");
        assertThat(localParticipant.kind()).isEqualTo(ParticipantKind.AGENT);
        assertThat(localParticipant.kindDetails())
                .containsExactly(ParticipantKindDetail.CLOUD_AGENT);
        assertThat(localParticipant.state()).isEqualTo(ParticipantState.JOINED);
        assertThat(localParticipant.disconnectReason()).isEqualTo(DisconnectReason.UNKNOWN);
        assertThat(localParticipant.connectionQuality()).isEqualTo(ConnectionQuality.UNKNOWN);
        assertThat(localParticipant.trackPublications()).isEmpty();
        assertThatThrownBy(() -> localParticipant.attributes().put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> localParticipant.kindDetails().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> localParticipant.trackPublications().clear())
                .isInstanceOf(UnsupportedOperationException.class);

        Map<String, RemoteParticipant> remotes = room.remoteParticipants();
        assertThat(remotes).containsOnlyKeys("remote");
        RemoteParticipant remoteParticipant = remotes.get("remote");
        assertThat(remoteParticipant.sid()).isEqualTo("sid-remote");
        assertThat(remoteParticipant.name()).isEqualTo("Remote Name");
        assertThat(remoteParticipant.metadata()).isEqualTo("remote-metadata");
        assertThat(remoteParticipant.attributes()).containsEntry("team", "core");
        assertThat(remoteParticipant.state()).isEqualTo(ParticipantState.ACTIVE);
        assertThatThrownBy(() -> remotes.put("x", remoteParticipant))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> remoteParticipant.trackPublications().clear())
                .isInstanceOf(UnsupportedOperationException.class);

        RemoteTrackPublication remotePub = remoteParticipant.trackPublications().get("pub-1");
        assertThat(remotePub).isNotNull();
        assertThat(remotePub.name()).isEqualTo("remote-mic");
        assertThat(remotePub.kind()).isEqualTo(TrackKind.AUDIO);
        assertThat(remotePub.source()).isEqualTo(TrackSource.MICROPHONE);
        assertThat(remotePub.simulcasted()).isFalse();
        assertThat(remotePub.mimeType()).isEqualTo("audio/opus");
        assertThat(remotePub.muted()).isFalse();
        assertThat(remotePub.audioFeatures()).containsExactly(AudioTrackFeature.STEREO);
        assertThat(remotePub.frameMetadataFeatures())
                .containsExactly(FrameMetadataFeature.FRAME_ID);
        assertThat(remotePub.track()).isNull();
        assertThat(remotePub.isSubscribed()).isFalse();
        assertThat(remotePub.isEnabled()).isFalse();
        assertThat(fake.liveHandles).containsExactlyInAnyOrder(
                ROOM_HANDLE, LOCAL_HANDLE, REMOTE_HANDLE, REMOTE_PUB_HANDLE);

        assertThatThrownBy(() -> new Room(runtime).localParticipant())
                .isInstanceOf(IllegalStateException.class);
        room.close();
        assertThat(fake.liveHandles).isEmpty();
    }

    @Test
    void publishUnpublishOrderingRepublishAndSubscriptionWakeAreConsistentAndIdempotent()
            throws Exception {
        connectMinimal();
        long trackHandle = 6001L;
        fake.trackHandle(trackHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);

        List<LocalTrackPublication> published = new CopyOnWriteArrayList<>();
        List<LocalTrack> publishedTracks = new CopyOnWriteArrayList<>();
        List<String> republishedPreviousSids = new CopyOnWriteArrayList<>();
        List<LocalTrack> subscribedTracks = new CopyOnWriteArrayList<>();
        List<LocalTrackPublication> unpublished = new CopyOnWriteArrayList<>();
        List<LocalTrack> trackAtUnpublish = new CopyOnWriteArrayList<>();
        CountDownLatch publishedLatch = new CountDownLatch(1);
        CountDownLatch republishedLatch = new CountDownLatch(1);
        CountDownLatch subscribedLatch = new CountDownLatch(1);
        CountDownLatch unpublishedLatch = new CountDownLatch(1);
        room.addListener(new RoomListener() {
            @Override
            public void onLocalTrackPublished(
                    Room r, LocalTrackPublication pub, LocalTrack t) {
                published.add(pub);
                publishedTracks.add(t);
                publishedLatch.countDown();
            }

            @Override
            public void onLocalTrackRepublished(
                    Room r, LocalTrackPublication pub, String previousSid) {
                republishedPreviousSids.add(previousSid);
                republishedLatch.countDown();
            }

            @Override
            public void onLocalTrackSubscribed(Room r, LocalTrack t) {
                subscribedTracks.add(t);
                subscribedLatch.countDown();
            }

            @Override
            public void onLocalTrackUnpublished(Room r, LocalTrackPublication pub) {
                unpublished.add(pub);
                trackAtUnpublish.add(pub.track());
                unpublishedLatch.countDown();
            }
        });

        TrackPublishOptions options = TrackPublishOptions.builder()
                .dtx(true)
                .red(true)
                .simulcast(true)
                .source(TrackSource.MICROPHONE)
                .stream("stream-1")
                .videoCodec(VideoCodec.H264)
                .videoEncoding(new VideoEncoding(1_000_000L, 30.0))
                .audioEncoding(new AudioEncoding(32_000L))
                .preconnectBuffer(true)
                .scalabilityMode("L3T3_KEY")
                .addFrameMetadataFeature(FrameMetadataFeature.USER_TIMESTAMP)
                .build();
        CompletableFuture<LocalTrackPublication> publishFuture =
                room.localParticipant().publishTrack(track, options);
        FfiRequest publishRequest = lastRequest(FfiRequest.MessageCase.PUBLISH_TRACK);
        PublishTrackRequest publish = publishRequest.getPublishTrack();
        assertThat(publish.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(publish.getTrackHandle()).isEqualTo(trackHandle);
        assertThat(publish.hasRequestAsyncId()).isTrue();
        assertThat(publish.getOptions().getDtx()).isTrue();
        assertThat(publish.getOptions().getRed()).isTrue();
        assertThat(publish.getOptions().getSimulcast()).isTrue();
        assertThat(publish.getOptions().getSource())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource
                        .SOURCE_MICROPHONE);
        assertThat(publish.getOptions().getStream()).isEqualTo("stream-1");
        assertThat(publish.getOptions().getVideoCodec())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.H264);
        assertThat(publish.getOptions().getVideoEncoding().getMaxBitrate())
                .isEqualTo(1_000_000L);
        assertThat(publish.getOptions().getVideoEncoding().getMaxFramerate())
                .isEqualTo(30.0);
        assertThat(publish.getOptions().getAudioEncoding().getMaxBitrate())
                .isEqualTo(32_000L);
        assertThat(publish.getOptions().getPreconnectBuffer()).isTrue();
        assertThat(publish.getOptions().getScalabilityMode()).isEqualTo("L3T3_KEY");
        assertThat(publish.getOptions().getFrameMetadataFeaturesList())
                .containsExactly(io.github.kongweiguang.livekit.rtc.internal.proto
                        .FrameMetadataFeature.FMF_USER_TIMESTAMP);

        long pubHandle = 6100L;
        fake.trackHandle(pubHandle);
        fake.emit(publishTrackCallback(
                publish.getRequestAsyncId(),
                ownedTrackPublication(
                        pubHandle,
                        "pub-1",
                        "mic",
                        TrackKind.AUDIO,
                        TrackSource.MICROPHONE,
                        false,
                        0,
                        0,
                        "audio/opus",
                        false,
                        List.of(),
                        List.of())));
        LocalTrackPublication publication = publishFuture.get(5, TimeUnit.SECONDS);
        assertThat(publication.sid()).isEqualTo("pub-1");
        assertThat(publication.track()).isSameAs(track);
        assertThat(track.sid()).isEqualTo("pub-1");
        assertThat(room.localParticipant().trackPublications()).containsEntry("pub-1", publication);
        assertThat(published).isEmpty();

        fake.emit(roomEvent(LocalTrackPublished.newBuilder()
                .setTrackSid("pub-1")
                .buildPartial()));
        assertThat(publishedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(published).containsExactly(publication);
        assertThat(publishedTracks).containsExactly(track);
        assertThat(DomainInternals.trackAttachedRoom(track)).isSameAs(room);

        // Duplicate publish event is idempotent.
        fake.emit(roomEvent(LocalTrackPublished.newBuilder()
                .setTrackSid("pub-1")
                .buildPartial()));
        barrier();
        assertThat(published).hasSize(1);

        // waitForSubscription returns shielded copies.
        CompletableFuture<Void> firstWait = publication.waitForSubscription();
        CompletableFuture<Void> secondWait = publication.waitForSubscription();
        assertThat(firstWait.cancel(true)).isTrue();
        assertThat(secondWait).isNotDone();
        fake.emit(roomEvent(LocalTrackSubscribed.newBuilder()
                .setTrackSid("pub-1")
                .buildPartial()));
        assertThat(subscribedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(secondWait.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(publication.waitForSubscription()).isCompleted();
        assertThat(subscribedTracks).containsExactly(track);
        fake.emit(roomEvent(LocalTrackSubscribed.newBuilder()
                .setTrackSid("pub-1")
                .buildPartial()));
        barrier();
        assertThat(subscribedTracks).hasSize(1);

        // Republish preserves the publication object and handle, rekeys by SID.
        fake.emit(roomEvent(LocalTrackRepublished.newBuilder()
                .setPublicationHandle(pubHandle)
                .setPreviousSid("pub-1")
                .setInfo(trackPublicationInfo(
                        "pub-2",
                        "mic-v2",
                        TrackKind.AUDIO,
                        TrackSource.MICROPHONE,
                        false,
                        0,
                        0,
                        "audio/opus",
                        false,
                        List.of(AudioTrackFeature.NO_DTX),
                        List.of()))
                .buildPartial()));
        assertThat(republishedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(republishedPreviousSids).containsExactly("pub-1");
        assertThat(publication.sid()).isEqualTo("pub-2");
        assertThat(publication.name()).isEqualTo("mic-v2");
        assertThat(publication.audioFeatures()).containsExactly(AudioTrackFeature.NO_DTX);
        assertThat(room.localParticipant().trackPublications()).containsOnlyKeys("pub-2");
        assertThat(room.localParticipant().trackPublications().get("pub-2"))
                .isSameAs(publication);
        assertThat(track.sid()).isEqualTo("pub-2");
        assertThat(fake.liveHandles).contains(pubHandle);

        // Unpublish event arrives BEFORE the unpublish callback.
        CompletableFuture<Void> unpublishFuture =
                room.localParticipant().unpublishTrack("pub-2");
        FfiRequest unpublishRequest = lastRequest(FfiRequest.MessageCase.UNPUBLISH_TRACK);
        UnpublishTrackRequest unpublish = unpublishRequest.getUnpublishTrack();
        assertThat(unpublish.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(unpublish.getTrackSid()).isEqualTo("pub-2");
        assertThat(unpublish.getStopOnUnpublish()).isTrue();
        assertThat(unpublish.hasRequestAsyncId()).isTrue();

        fake.emit(roomEvent(LocalTrackUnpublished.newBuilder()
                .setPublicationSid("pub-2")
                .buildPartial()));
        assertThat(unpublishedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(unpublished).containsExactly(publication);
        assertThat(trackAtUnpublish).containsExactly(track);
        assertThat(room.localParticipant().trackPublications()).isEmpty();
        assertThat(publication.track()).isNull();
        assertThat(DomainInternals.trackAttachedRoom(track)).isNull();
        assertThat(fake.liveHandles).doesNotContain(pubHandle, trackHandle);

        fake.emit(unpublishTrackCallback(unpublish.getRequestAsyncId(), null));
        unpublishFuture.get(5, TimeUnit.SECONDS);
        // Duplicate event/callback remain idempotent.
        fake.emit(roomEvent(LocalTrackUnpublished.newBuilder()
                .setPublicationSid("pub-2")
                .buildPartial()));
        fake.emit(unpublishTrackCallback(unpublish.getRequestAsyncId(), null));
        barrier();
        assertThat(unpublished).hasSize(1);
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void localTrackPublishedBeforePublishCallbackIsHandledIdempotentlyAndPublishErrorsFail()
            throws Exception {
        connectMinimal();
        long trackHandle = 6201L;
        fake.trackHandle(trackHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "late-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        List<LocalTrackPublication> published = new CopyOnWriteArrayList<>();
        CountDownLatch publishedLatch = new CountDownLatch(1);
        room.addListener(new RoomListener() {
            @Override
            public void onLocalTrackPublished(
                    Room r, LocalTrackPublication pub, LocalTrack t) {
                published.add(pub);
                publishedLatch.countDown();
            }
        });

        CompletableFuture<LocalTrackPublication> publishFuture =
                room.localParticipant().publishTrack(track);
        long asyncId = lastRequest(FfiRequest.MessageCase.PUBLISH_TRACK)
                .getPublishTrack().getRequestAsyncId();
        // Simulate scheduling reorder: event reaches the lane before callback.
        fake.emit(roomEvent(LocalTrackPublished.newBuilder()
                .setTrackSid("pub-late")
                .buildPartial()));
        barrier();
        assertThat(published).isEmpty();

        long pubHandle = 6202L;
        fake.trackHandle(pubHandle);
        fake.emit(publishTrackCallback(asyncId, ownedTrackPublication(
                pubHandle,
                "pub-late",
                "late-mic",
                TrackKind.AUDIO,
                TrackSource.MICROPHONE,
                false,
                0,
                0,
                "audio/opus",
                false,
                List.of(),
                List.of())));
        LocalTrackPublication publication = publishFuture.get(5, TimeUnit.SECONDS);
        assertThat(publishedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(published).containsExactly(publication);
        assertThat(DomainInternals.trackAttachedRoom(track)).isSameAs(room);
        assertThat(track.sid()).isEqualTo("pub-late");
        fake.emit(roomEvent(LocalTrackPublished.newBuilder()
                .setTrackSid("pub-late")
                .buildPartial()));
        barrier();
        assertThat(published).hasSize(1);

        // Publish error callback fails the future without creating a publication.
        long trackHandle2 = 6203L;
        fake.trackHandle(trackHandle2);
        LocalAudioTrack track2 = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "bad-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle2);
        CompletableFuture<LocalTrackPublication> failingPublish =
                room.localParticipant().publishTrack(track2);
        long errorAsyncId = lastRequest(FfiRequest.MessageCase.PUBLISH_TRACK)
                .getPublishTrack().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setPublishTrack(PublishTrackCallback.newBuilder()
                        .setAsyncId(errorAsyncId)
                        .setError("publish denied")
                        .buildPartial())
                .buildPartial());
        assertThatThrownBy(() -> failingPublish.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class)
                .hasMessageContaining("publish denied");
        assertThat(room.localParticipant().trackPublications())
                .containsOnlyKeys("pub-late");
        DomainInternals.closeTrackHandle(track2);
        assertThat(fake.liveHandles).doesNotContain(trackHandle2);
    }

    @Test
    void publishDataKeepsNativeBufferAliveUntilCallbackIncludingCancellation() throws Exception {
        connectMinimal();
        byte[] payload = new byte[] {1, 2, 3};
        CompletableFuture<Void> publishFuture = room.localParticipant().publishData(
                payload,
                DataPublishOptions.builder()
                        .kind(DataPacketKind.RELIABLE)
                        .destinationIdentities(List.of("bob"))
                        .topic("chat")
                        .build());
        FfiRequest request = lastRequest(FfiRequest.MessageCase.PUBLISH_DATA);
        PublishDataRequest dataRequest = request.getPublishData();
        assertThat(dataRequest.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(dataRequest.getDataPtr()).isNotZero();
        assertThat(dataRequest.getDataLen()).isEqualTo(3L);
        assertThat(dataRequest.getReliable()).isTrue();
        assertThat(dataRequest.getTopic()).isEqualTo("chat");
        assertThat(dataRequest.getDestinationIdentitiesList()).containsExactly("bob");
        assertThat(dataRequest.hasRequestAsyncId()).isTrue();
        FakeNativeBuffer buffer = fake.lastBuffer();
        assertThat(buffer.address()).isEqualTo(dataRequest.getDataPtr());
        assertThat(buffer.length()).isEqualTo(3);
        assertThat(buffer.isClosed()).isFalse();
        assertThat(fake.memoryAt(buffer.address())).containsExactly(1, 2, 3);

        fake.emit(publishDataCallback(dataRequest.getRequestAsyncId(), null));
        publishFuture.get(5, TimeUnit.SECONDS);
        assertThat(buffer.isClosed()).isTrue();
        assertThat(buffer.closeCount()).isEqualTo(1);

        // LOSSY with no topic/options defaults.
        CompletableFuture<Void> lossyFuture = room.localParticipant().publishData(
                new byte[] {9},
                DataPublishOptions.builder().kind(DataPacketKind.LOSSY).build());
        PublishDataRequest lossy = lastRequest(FfiRequest.MessageCase.PUBLISH_DATA)
                .getPublishData();
        assertThat(lossy.getReliable()).isFalse();
        assertThat(lossy.hasTopic()).isFalse();
        assertThat(lossy.getDestinationIdentitiesList()).isEmpty();
        FakeNativeBuffer lossyBuffer = fake.lastBuffer();
        fake.emit(publishDataCallback(lossy.getRequestAsyncId(), "too large"));
        assertThatThrownBy(() -> lossyFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class)
                .hasMessageContaining("too large");
        assertThat(lossyBuffer.isClosed()).isTrue();

        // Empty payload still allocates a non-null native buffer.
        CompletableFuture<Void> emptyFuture =
                room.localParticipant().publishData(new byte[0]);
        PublishDataRequest empty = lastRequest(FfiRequest.MessageCase.PUBLISH_DATA)
                .getPublishData();
        assertThat(empty.getDataPtr()).isNotZero();
        assertThat(empty.getDataLen()).isZero();
        FakeNativeBuffer emptyBuffer = fake.lastBuffer();
        assertThat(emptyBuffer.length()).isZero();
        fake.emit(publishDataCallback(empty.getRequestAsyncId(), null));
        emptyFuture.get(5, TimeUnit.SECONDS);
        assertThat(emptyBuffer.isClosed()).isTrue();

        // Cancellation keeps the buffer alive until the native callback and
        // lateCancelCleanup closes it.
        CompletableFuture<Void> cancelled =
                room.localParticipant().publishData(new byte[] {4, 5});
        PublishDataRequest cancelledRequest =
                lastRequest(FfiRequest.MessageCase.PUBLISH_DATA).getPublishData();
        FakeNativeBuffer cancelledBuffer = fake.lastBuffer();
        assertThat(cancelled.cancel(true)).isTrue();
        flushLane();
        assertThat(cancelledBuffer.isClosed()).isFalse();
        assertThat(fake.openBufferCount()).isEqualTo(1);
        fake.emit(publishDataCallback(cancelledRequest.getRequestAsyncId(), null));
        assertThat(cancelledBuffer.awaitClosed(5, TimeUnit.SECONDS)).isTrue();
        assertThat(cancelledBuffer.isClosed()).isTrue();
        awaitCondition("pending operation removed",
                () -> runtime.pendingOperationCount() == 0);
    }

    @Test
    void publishDataCallerTimeoutAndExternalFailureKeepNativeBufferUntilCallback() throws Exception {
        connectMinimal();
        CompletableFuture<Void> timed =
                room.localParticipant().publishData(new byte[] {1, 2});
        PublishDataRequest timedRequest =
                lastRequest(FfiRequest.MessageCase.PUBLISH_DATA).getPublishData();
        FakeNativeBuffer timedBuffer = fake.lastBuffer();

        timed.orTimeout(10, TimeUnit.MILLISECONDS);
        awaitCondition("caller future times out", timed::isCompletedExceptionally);
        assertThat(timedBuffer.isClosed()).isFalse();
        assertThat(fake.openBufferCount()).isEqualTo(1);
        assertThat(fake.memoryAt(timedBuffer.address())).containsExactly(1, 2);

        fake.emit(publishDataCallback(timedRequest.getRequestAsyncId(), null));
        assertThat(timedBuffer.awaitClosed(5, TimeUnit.SECONDS)).isTrue();
        assertThat(timedBuffer.closeCount()).isEqualTo(1);
        assertThat(fake.openBufferCount()).isZero();

        CompletableFuture<Void> externallyCompleted =
                room.localParticipant().publishData(new byte[] {3, 4, 5});
        PublishDataRequest externalRequest =
                lastRequest(FfiRequest.MessageCase.PUBLISH_DATA).getPublishData();
        FakeNativeBuffer externalBuffer = fake.lastBuffer();
        assertThat(externallyCompleted.completeExceptionally(
                new IllegalStateException("caller completed"))).isTrue();
        assertThat(externalBuffer.isClosed()).isFalse();
        assertThat(fake.openBufferCount()).isEqualTo(1);

        fake.emit(publishDataCallback(externalRequest.getRequestAsyncId(), null));
        assertThat(externalBuffer.awaitClosed(5, TimeUnit.SECONDS)).isTrue();
        assertThat(externalBuffer.closeCount()).isEqualTo(1);
        awaitCondition("pending operation removed",
                () -> runtime.pendingOperationCount() == 0);
    }

    @Test
    void dataPacketReceivedCopiesBytesAndAlwaysDropsOwnedHandle() throws Exception {
        connectWithRemoteParticipant();
        BlockingQueue<DataPacket> packets = new LinkedBlockingQueue<>();
        room.onDataReceived(packets::add);

        long memoryAddr = 0x9001L;
        fake.preloadMemory(memoryAddr, new byte[] {10, 20, 30});
        long handle1 = 7001L;
        fake.trackHandle(handle1);
        fake.emit(roomEvent(dataPacketReceived(
                io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind.KIND_RELIABLE,
                "remote",
                handle1,
                memoryAddr,
                3L,
                "chat")));
        DataPacket packet = packets.poll(5, TimeUnit.SECONDS);
        assertThat(packet).isNotNull();
        assertThat(packet.data()).containsExactly(10, 20, 30);
        assertThat(packet.kind()).isEqualTo(DataPacketKind.RELIABLE);
        assertThat(packet.topic()).isEqualTo("chat");
        assertThat(packet.participant()).isNotNull();
        assertThat(packet.participant().identity()).isEqualTo("remote");
        awaitCondition("remote data handle dropped", () -> !fake.liveHandles.contains(handle1));
        byte[] mutable = packet.data();
        mutable[0] = 99;
        assertThat(packet.data()).containsExactly(10, 20, 30);

        // Server SDK packet: empty participant identity -> nullable participant.
        long memoryAddr2 = 0x9002L;
        fake.preloadMemory(memoryAddr2, new byte[] {7, 8});
        long handle2 = 7002L;
        fake.trackHandle(handle2);
        fake.emit(roomEvent(dataPacketReceived(
                io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind.KIND_LOSSY,
                "",
                handle2,
                memoryAddr2,
                2L,
                null)));
        DataPacket serverPacket = packets.poll(5, TimeUnit.SECONDS);
        assertThat(serverPacket).isNotNull();
        assertThat(serverPacket.data()).containsExactly(7, 8);
        assertThat(serverPacket.kind()).isEqualTo(DataPacketKind.LOSSY);
        assertThat(serverPacket.topic()).isNull();
        assertThat(serverPacket.participant()).isNull();
        awaitCondition("server data handle dropped", () -> !fake.liveHandles.contains(handle2));

        // Unknown identity also yields null participant and still drops handle.
        long handle3 = 7003L;
        fake.trackHandle(handle3);
        fake.emit(roomEvent(dataPacketReceived(
                io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind.KIND_RELIABLE,
                "ghost",
                handle3,
                memoryAddr2,
                2L,
                "t")));
        DataPacket ghostPacket = packets.poll(5, TimeUnit.SECONDS);
        assertThat(ghostPacket).isNotNull();
        assertThat(ghostPacket.participant()).isNull();
        awaitCondition("ghost data handle dropped", () -> !fake.liveHandles.contains(handle3));

        // Read failure still drops the owned handle.
        long handle4 = 7004L;
        long badAddress = 0xDEADL;
        fake.trackHandle(handle4);
        fake.emit(roomEvent(dataPacketReceived(
                io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind.KIND_RELIABLE,
                "",
                handle4,
                badAddress,
                2L,
                null)));
        awaitCondition("handle dropped after read failure",
                () -> !fake.liveHandles.contains(handle4));
        assertThat(packets.poll(150, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test
    void remoteParticipantAndTrackLifecycleRoutesAllEventsWithMissingParticipantGuards()
            throws Exception {
        connectMinimal();
        List<RemoteParticipant> connected = new CopyOnWriteArrayList<>();
        List<RemoteTrackPublication> publishedPubs = new CopyOnWriteArrayList<>();
        List<RemoteTrack> subscribedTracks = new CopyOnWriteArrayList<>();
        List<RemoteTrack> unsubscribedTracks = new CopyOnWriteArrayList<>();
        List<RemoteTrackPublication> unpublishedPubs = new CopyOnWriteArrayList<>();
        List<RemoteParticipant> disconnected = new CopyOnWriteArrayList<>();
        List<TrackPublication> mutedPubs = new CopyOnWriteArrayList<>();
        List<TrackPublication> unmutedPubs = new CopyOnWriteArrayList<>();
        List<String> subscriptionFailures = new CopyOnWriteArrayList<>();
        List<List<Participant>> speakerLists = new CopyOnWriteArrayList<>();
        List<String> metadataChanges = new CopyOnWriteArrayList<>();
        List<String> nameChanges = new CopyOnWriteArrayList<>();
        List<Map<String, String>> attributeChanges = new CopyOnWriteArrayList<>();
        List<Participant> permissionChanges = new CopyOnWriteArrayList<>();
        List<ConnectionQuality> qualities = new CopyOnWriteArrayList<>();
        CountDownLatch connectedLatch = new CountDownLatch(1);
        CountDownLatch publishedLatch = new CountDownLatch(1);
        CountDownLatch subscribedLatch = new CountDownLatch(1);
        CountDownLatch unsubscribedLatch = new CountDownLatch(1);
        CountDownLatch unpublishedLatch = new CountDownLatch(1);
        CountDownLatch disconnectedLatch = new CountDownLatch(1);
        CountDownLatch mutedLatch = new CountDownLatch(1);
        CountDownLatch unmutedLatch = new CountDownLatch(1);
        CountDownLatch failureLatch = new CountDownLatch(1);
        CountDownLatch speakersLatch = new CountDownLatch(1);
        CountDownLatch metadataLatch = new CountDownLatch(1);
        CountDownLatch nameLatch = new CountDownLatch(1);
        CountDownLatch attrsLatch = new CountDownLatch(1);
        CountDownLatch permissionLatch = new CountDownLatch(1);
        CountDownLatch qualityLatch = new CountDownLatch(1);
        CountDownLatch activeLatch = new CountDownLatch(1);

        room.addListener(new RoomListener() {
            @Override
            public void onParticipantConnected(Room r, RemoteParticipant p) {
                connected.add(p);
                connectedLatch.countDown();
            }

            @Override
            public void onParticipantDisconnected(Room r, RemoteParticipant p) {
                disconnected.add(p);
                disconnectedLatch.countDown();
            }

            @Override
            public void onParticipantActive(Room r, RemoteParticipant p) {
                activeLatch.countDown();
            }

            @Override
            public void onTrackPublished(
                    Room r, RemoteTrackPublication publication, RemoteParticipant p) {
                publishedPubs.add(publication);
                publishedLatch.countDown();
            }

            @Override
            public void onTrackUnpublished(
                    Room r, RemoteTrackPublication publication, RemoteParticipant p) {
                unpublishedPubs.add(publication);
                unpublishedLatch.countDown();
            }

            @Override
            public void onTrackSubscribed(
                    Room r,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant p) {
                subscribedTracks.add(track);
                subscribedLatch.countDown();
            }

            @Override
            public void onTrackUnsubscribed(
                    Room r,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant p) {
                unsubscribedTracks.add(track);
                unsubscribedLatch.countDown();
            }

            @Override
            public void onTrackSubscriptionFailed(
                    Room r, RemoteParticipant p, String trackSid, String error) {
                subscriptionFailures.add(p.identity() + ":" + trackSid + ":" + error);
                failureLatch.countDown();
            }

            @Override
            public void onTrackMuted(
                    Room r, Participant p, TrackPublication publication) {
                mutedPubs.add(publication);
                mutedLatch.countDown();
            }

            @Override
            public void onTrackUnmuted(
                    Room r, Participant p, TrackPublication publication) {
                unmutedPubs.add(publication);
                unmutedLatch.countDown();
            }

            @Override
            public void onActiveSpeakersChanged(Room r, List<Participant> speakers) {
                speakerLists.add(speakers);
                speakersLatch.countDown();
            }

            @Override
            public void onParticipantMetadataChanged(
                    Room r, Participant p, String oldMetadata, String newMetadata) {
                metadataChanges.add(oldMetadata + "->" + newMetadata);
                metadataLatch.countDown();
            }

            @Override
            public void onParticipantNameChanged(
                    Room r, Participant p, String oldName, String newName) {
                nameChanges.add(oldName + "->" + newName);
                nameLatch.countDown();
            }

            @Override
            public void onParticipantAttributesChanged(
                    Room r, Participant p, Map<String, String> changed) {
                attributeChanges.add(changed);
                attrsLatch.countDown();
            }

            @Override
            public void onParticipantPermissionsChanged(Room r, Participant p) {
                permissionChanges.add(p);
                permissionLatch.countDown();
            }

            @Override
            public void onConnectionQualityChanged(
                    Room r, Participant p, ConnectionQuality quality) {
                qualities.add(quality);
                qualityLatch.countDown();
            }
        });

        long remoteHandle = 8001L;
        fake.trackHandle(remoteHandle);
        fake.emit(roomEvent(ParticipantConnected.newBuilder()
                .setInfo(ownedParticipant(
                        remoteHandle,
                        "sid-remote",
                        "remote",
                        "Remote",
                        "m0",
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                .PARTICIPANT_KIND_AGENT,
                        List.of(io.github.kongweiguang.livekit.rtc.internal.proto
                                .ParticipantKindDetail.PARTICIPANT_KIND_DETAIL_CLOUD_AGENT),
                        Map.of("a", "b"),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                .PARTICIPANT_STATE_JOINED,
                        io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .UNKNOWN_REASON))
                .buildPartial()));
        assertThat(connectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        RemoteParticipant remote = room.remoteParticipants().get("remote");
        assertThat(remote).isNotNull();
        assertThat(connected).containsExactly(remote);
        assertThat(remote.attributes()).containsEntry("a", "b");

        long audioPubHandle = 8100L;
        fake.trackHandle(audioPubHandle);
        fake.emit(roomEvent(TrackPublished.newBuilder()
                .setParticipantIdentity("remote")
                .setPublication(ownedTrackPublication(
                        audioPubHandle,
                        "pub-audio",
                        "audio",
                        TrackKind.AUDIO,
                        TrackSource.MICROPHONE,
                        false,
                        0,
                        0,
                        "audio/opus",
                        false,
                        List.of(AudioTrackFeature.STEREO),
                        List.of()))
                .buildPartial()));
        assertThat(publishedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        RemoteTrackPublication audioPub = remote.trackPublications().get("pub-audio");
        assertThat(audioPub).isNotNull();
        assertThat(publishedPubs).containsExactly(audioPub);
        assertThat(audioPub.isSubscribed()).isFalse();
        assertThat(audioPub.isEnabled()).isFalse();

        long audioTrackHandle = 8200L;
        fake.trackHandle(audioTrackHandle);
        fake.emit(roomEvent(TrackSubscribed.newBuilder()
                .setParticipantIdentity("remote")
                .setTrack(ownedTrack(
                        audioTrackHandle,
                        "pub-audio",
                        "audio",
                        TrackKind.AUDIO,
                        StreamState.ACTIVE,
                        false))
                .buildPartial()));
        assertThat(subscribedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        RemoteAudioTrack audioTrack = (RemoteAudioTrack) audioPub.track();
        assertThat(audioTrack).isNotNull();
        assertThat(audioTrack.sid()).isEqualTo("pub-audio");
        assertThat(audioTrack.kind()).isEqualTo(TrackKind.AUDIO);
        assertThat(audioTrack.streamState()).isEqualTo(StreamState.ACTIVE);
        assertThat(DomainInternals.trackAttachedRoom(audioTrack)).isSameAs(room);
        assertThat(audioPub.isSubscribed()).isTrue();
        assertThat(audioPub.isEnabled()).isTrue();
        assertThat(subscribedTracks).containsExactly(audioTrack);

        fake.emit(roomEvent(TrackMuted.newBuilder()
                .setParticipantIdentity("remote").setTrackSid("pub-audio").buildPartial()));
        assertThat(mutedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(audioPub.muted()).isTrue();
        assertThat(audioTrack.muted()).isTrue();
        assertThat(mutedPubs).containsExactly(audioPub);
        fake.emit(roomEvent(TrackUnmuted.newBuilder()
                .setParticipantIdentity("remote").setTrackSid("pub-audio").buildPartial()));
        assertThat(unmutedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(audioPub.muted()).isFalse();
        assertThat(audioTrack.muted()).isFalse();

        // Enable/disable and subscription requests.
        audioPub.setEnabled(false);
        EnableRemoteTrackPublicationRequest enableRequest = lastRequest(
                FfiRequest.MessageCase.ENABLE_REMOTE_TRACK_PUBLICATION)
                .getEnableRemoteTrackPublication();
        assertThat(enableRequest.getTrackPublicationHandle()).isEqualTo(audioPubHandle);
        assertThat(enableRequest.getEnabled()).isFalse();
        assertThat(audioPub.isSubscribed()).isTrue();
        assertThat(audioPub.isEnabled()).isFalse();
        audioPub.setEnabled(true);
        assertThat(audioPub.isEnabled()).isTrue();
        audioPub.setSubscribed(false);
        SetSubscribedRequest subscribedRequest = lastRequest(
                FfiRequest.MessageCase.SET_SUBSCRIBED).getSetSubscribed();
        assertThat(subscribedRequest.getSubscribe()).isFalse();
        assertThat(subscribedRequest.getPublicationHandle()).isEqualTo(audioPubHandle);
        assertThat(audioPub.isSubscribed()).isTrue(); // awaits server event

        // Video quality validation and request.
        long videoPubHandle = 8101L;
        fake.trackHandle(videoPubHandle);
        fake.emit(roomEvent(TrackPublished.newBuilder()
                .setParticipantIdentity("remote")
                .setPublication(ownedTrackPublication(
                        videoPubHandle,
                        "pub-video",
                        "video",
                        TrackKind.VIDEO,
                        TrackSource.CAMERA,
                        true,
                        1280,
                        720,
                        "video/vp8",
                        false,
                        List.of(),
                        List.of()))
                .buildPartial()));
        barrier();
        RemoteTrackPublication videoPub = remote.trackPublications().get("pub-video");
        assertThat(videoPub).isNotNull();
        assertThat(videoPub.width()).isEqualTo(1280);
        assertThat(videoPub.height()).isEqualTo(720);
        assertThat(videoPub.simulcasted()).isTrue();
        assertThatThrownBy(() -> audioPub.setVideoQuality(VideoQuality.HIGH))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("video");
        videoPub.setVideoQuality(VideoQuality.HIGH);
        SetRemoteTrackPublicationQualityRequest qualityRequest = lastRequest(
                FfiRequest.MessageCase.SET_REMOTE_TRACK_PUBLICATION_QUALITY)
                .getSetRemoteTrackPublicationQuality();
        assertThat(qualityRequest.getTrackPublicationHandle()).isEqualTo(videoPubHandle);
        assertThat(qualityRequest.getQuality())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.VideoQuality
                        .VIDEO_QUALITY_HIGH);

        long nonSimulcastPubHandle = 8102L;
        fake.trackHandle(nonSimulcastPubHandle);
        fake.emit(roomEvent(TrackPublished.newBuilder()
                .setParticipantIdentity("remote")
                .setPublication(ownedTrackPublication(
                        nonSimulcastPubHandle,
                        "pub-video-ns",
                        "video-ns",
                        TrackKind.VIDEO,
                        TrackSource.CAMERA,
                        false,
                        640,
                        360,
                        "video/vp8",
                        false,
                        List.of(),
                        List.of()))
                .buildPartial()));
        barrier();
        RemoteTrackPublication nonSimulcastPub =
                remote.trackPublications().get("pub-video-ns");
        assertThatThrownBy(() -> nonSimulcastPub.setVideoQuality(VideoQuality.LOW))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("simulcasted");

        // Unsubscribe drops track handle and clears publication state.
        fake.emit(roomEvent(TrackUnsubscribed.newBuilder()
                .setParticipantIdentity("remote")
                .setTrackSid("pub-audio")
                .buildPartial()));
        assertThat(unsubscribedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(unsubscribedTracks).containsExactly(audioTrack);
        assertThat(audioPub.track()).isNull();
        assertThat(audioPub.isSubscribed()).isFalse();
        assertThat(audioPub.isEnabled()).isFalse();
        assertThat(fake.liveHandles).doesNotContain(audioTrackHandle);
        assertThatThrownBy(() -> audioPub.setEnabled(false))
                .isInstanceOf(IllegalStateException.class);

        // Resubscribe with a new track handle.
        long audioTrackHandle2 = 8201L;
        fake.trackHandle(audioTrackHandle2);
        fake.emit(roomEvent(TrackSubscribed.newBuilder()
                .setParticipantIdentity("remote")
                .setTrack(ownedTrack(
                        audioTrackHandle2,
                        "pub-audio",
                        "audio",
                        TrackKind.AUDIO,
                        StreamState.ACTIVE,
                        false))
                .buildPartial()));
        awaitCondition("resubscribed", () -> audioPub.track() != null);
        assertThat(audioPub.track().sid()).isEqualTo("pub-audio");
        assertThat(audioPub.isSubscribed()).isTrue();

        fake.emit(roomEvent(TrackSubscriptionFailed.newBuilder()
                .setParticipantIdentity("remote")
                .setTrackSid("pub-x")
                .setError("not found")
                .buildPartial()));
        assertThat(failureLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(subscriptionFailures).containsExactly("remote:pub-x:not found");

        fake.emit(roomEvent(ActiveSpeakersChanged.newBuilder()
                .addParticipantIdentities("local")
                .addParticipantIdentities("remote")
                .addParticipantIdentities("missing")
                .buildPartial()));
        assertThat(speakersLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(speakerLists.get(0)).containsExactly(room.localParticipant(), remote);

        fake.emit(roomEvent(ParticipantMetadataChanged.newBuilder()
                .setParticipantIdentity("remote").setMetadata("m1").buildPartial()));
        assertThat(metadataLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(remote.metadata()).isEqualTo("m1");
        assertThat(metadataChanges).containsExactly("m0->m1");

        fake.emit(roomEvent(ParticipantNameChanged.newBuilder()
                .setParticipantIdentity("remote").setName("Remote V2").buildPartial()));
        assertThat(nameLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(remote.name()).isEqualTo("Remote V2");
        assertThat(nameChanges).containsExactly("Remote->Remote V2");

        fake.emit(roomEvent(ParticipantAttributesChanged.newBuilder()
                .setParticipantIdentity("remote")
                .addAttributes(AttributesEntry.newBuilder().setKey("role").setValue("tester").buildPartial())
                .addAttributes(AttributesEntry.newBuilder().setKey("team").setValue("e2e").buildPartial())
                .addChangedAttributes(AttributesEntry.newBuilder().setKey("role").setValue("tester").buildPartial())
                .buildPartial()));
        assertThat(attrsLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(remote.attributes()).containsExactlyInAnyOrderEntriesOf(
                Map.of("role", "tester", "team", "e2e"));
        assertThat(attributeChanges.get(0)).containsExactlyEntriesOf(Map.of("role", "tester"));

        fake.emit(roomEvent(ParticipantPermissionChanged.newBuilder()
                .setParticipantIdentity("remote").buildPartial()));
        assertThat(permissionLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(permissionChanges).containsExactly(remote);

        fake.emit(roomEvent(ConnectionQualityChanged.newBuilder()
                .setParticipantIdentity("remote")
                .setQuality(io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionQuality
                        .QUALITY_EXCELLENT)
                .buildPartial()));
        assertThat(qualityLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(qualities).containsExactly(ConnectionQuality.EXCELLENT);
        assertThat(remote.connectionQuality()).isEqualTo(ConnectionQuality.EXCELLENT);

        fake.emit(roomEvent(ParticipantActive.newBuilder()
                .setParticipantIdentity("remote").buildPartial()));
        assertThat(activeLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(remote.state()).isEqualTo(ParticipantState.ACTIVE);

        fake.emit(roomEvent(ParticipantsUpdated.newBuilder()
                .addParticipants(participantInfo(
                        "sid-remote",
                        "Updated Name",
                        "remote",
                        "m2",
                        Map.of("updated", "yes"),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                .PARTICIPANT_KIND_STANDARD,
                        List.of(),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                .PARTICIPANT_STATE_ACTIVE,
                        io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .UNKNOWN_REASON))
                .buildPartial()));
        barrier();
        assertThat(remote.name()).isEqualTo("Updated Name");
        assertThat(remote.metadata()).isEqualTo("m2");
        assertThat(remote.attributes()).containsEntry("updated", "yes");

        // Missing-participant / missing-publication guards and owned handle drops.
        long orphanPubHandle = 8300L;
        fake.trackHandle(orphanPubHandle);
        fake.emit(roomEvent(TrackPublished.newBuilder()
                .setParticipantIdentity("nobody")
                .setPublication(ownedTrackPublication(
                        orphanPubHandle, "orphan", "orphan", TrackKind.AUDIO,
                        TrackSource.MICROPHONE, false, 0, 0, "audio/opus", false,
                        List.of(), List.of()))
                .buildPartial()));
        awaitCondition("orphan publication handle dropped",
                () -> !fake.liveHandles.contains(orphanPubHandle));

        long orphanTrackHandle1 = 8301L;
        fake.trackHandle(orphanTrackHandle1);
        fake.emit(roomEvent(TrackSubscribed.newBuilder()
                .setParticipantIdentity("nobody")
                .setTrack(ownedTrack(
                        orphanTrackHandle1, "whatever", "whatever", TrackKind.AUDIO,
                        StreamState.ACTIVE, false))
                .buildPartial()));
        awaitCondition("orphan track handle dropped (no participant)",
                () -> !fake.liveHandles.contains(orphanTrackHandle1));

        long orphanTrackHandle2 = 8302L;
        fake.trackHandle(orphanTrackHandle2);
        fake.emit(roomEvent(TrackSubscribed.newBuilder()
                .setParticipantIdentity("remote")
                .setTrack(ownedTrack(
                        orphanTrackHandle2, "unknown-pub", "x", TrackKind.AUDIO,
                        StreamState.ACTIVE, false))
                .buildPartial()));
        awaitCondition("orphan track handle dropped (no publication)",
                () -> !fake.liveHandles.contains(orphanTrackHandle2));

        long duplicateParticipantHandle = 8304L;
        fake.trackHandle(duplicateParticipantHandle);
        fake.emit(roomEvent(ParticipantConnected.newBuilder()
                .setInfo(ownedParticipant(
                        duplicateParticipantHandle, "sid-dup", "remote", "Dup", "",
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                .PARTICIPANT_KIND_STANDARD,
                        List.of(), Map.of(),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                .PARTICIPANT_STATE_JOINED,
                        io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .UNKNOWN_REASON))
                .buildPartial()));
        awaitCondition("duplicate participant handle dropped",
                () -> !fake.liveHandles.contains(duplicateParticipantHandle));
        barrier();
        assertThat(connected).hasSize(1);

        // Events for missing participants/publications are ignored without errors.
        fake.emit(roomEvent(ParticipantDisconnected.newBuilder()
                .setParticipantIdentity("ghost")
                .setDisconnectReason(io.github.kongweiguang.livekit.rtc.internal.proto
                        .DisconnectReason.CLIENT_INITIATED)
                .buildPartial()));
        fake.emit(roomEvent(TrackUnpublished.newBuilder()
                .setParticipantIdentity("ghost").setPublicationSid("nope").buildPartial()));
        fake.emit(roomEvent(TrackUnsubscribed.newBuilder()
                .setParticipantIdentity("ghost").setTrackSid("nope").buildPartial()));
        fake.emit(roomEvent(TrackMuted.newBuilder()
                .setParticipantIdentity("ghost").setTrackSid("nope").buildPartial()));
        fake.emit(roomEvent(ParticipantMetadataChanged.newBuilder()
                .setParticipantIdentity("ghost").setMetadata("x").buildPartial()));
        fake.emit(roomEvent(ConnectionQualityChanged.newBuilder()
                .setParticipantIdentity("ghost")
                .setQuality(io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionQuality
                        .QUALITY_GOOD)
                .buildPartial()));
        barrier();
        assertThat(room.remoteParticipants()).containsKey("remote");

        fake.emit(roomEvent(TrackUnpublished.newBuilder()
                .setParticipantIdentity("remote")
                .setPublicationSid("pub-video-ns")
                .buildPartial()));
        assertThat(unpublishedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(remote.trackPublications()).doesNotContainKey("pub-video-ns");
        assertThat(fake.liveHandles).doesNotContain(nonSimulcastPubHandle);
        assertThat(unpublishedPubs).containsExactly(nonSimulcastPub);

        fake.emit(roomEvent(TrackUnpublished.newBuilder()
                .setParticipantIdentity("remote")
                .setPublicationSid("pub-audio")
                .buildPartial()));
        awaitCondition("audio publication removed",
                () -> !remote.trackPublications().containsKey("pub-audio"));
        assertThat(fake.liveHandles)
                .doesNotContain(audioPubHandle, audioTrackHandle2);

        fake.emit(roomEvent(ParticipantDisconnected.newBuilder()
                .setParticipantIdentity("remote")
                .setDisconnectReason(io.github.kongweiguang.livekit.rtc.internal.proto
                        .DisconnectReason.PARTICIPANT_REMOVED)
                .buildPartial()));
        assertThat(disconnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(disconnected).containsExactly(remote);
        assertThat(room.remoteParticipants()).isEmpty();
        assertThat(remote.disconnectReason()).isEqualTo(DisconnectReason.PARTICIPANT_REMOVED);
        assertThat(fake.liveHandles).doesNotContain(remoteHandle, videoPubHandle);
    }

    @Test
    void localParticipantSetMetadataNameAttributesPermissionsAndTrackMute() throws Exception {
        connectMinimal();
        long trackHandle = 9001L;
        fake.trackHandle(trackHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("sid-t", "local-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        track.mute();
        LocalTrackMuteRequest muteRequest =
                lastRequest(FfiRequest.MessageCase.LOCAL_TRACK_MUTE).getLocalTrackMute();
        assertThat(muteRequest.getTrackHandle()).isEqualTo(trackHandle);
        assertThat(muteRequest.getMute()).isTrue();
        assertThat(track.muted()).isTrue();
        track.unmute();
        assertThat(track.muted()).isFalse();

        CompletableFuture<Void> metadataFuture =
                room.localParticipant().setMetadata("new-metadata");
        SetLocalMetadataRequest metadataRequest =
                lastRequest(FfiRequest.MessageCase.SET_LOCAL_METADATA).getSetLocalMetadata();
        assertThat(metadataRequest.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(metadataRequest.getMetadata()).isEqualTo("new-metadata");
        assertThat(metadataRequest.hasRequestAsyncId()).isTrue();
        fake.emit(FfiEvent.newBuilder()
                .setSetLocalMetadata(SetLocalMetadataCallback.newBuilder()
                        .setAsyncId(metadataRequest.getRequestAsyncId()).buildPartial())
                .buildPartial());
        metadataFuture.get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> badMetadata =
                room.localParticipant().setMetadata("denied");
        long badMetadataId = lastRequest(FfiRequest.MessageCase.SET_LOCAL_METADATA)
                .getSetLocalMetadata().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setSetLocalMetadata(SetLocalMetadataCallback.newBuilder()
                        .setAsyncId(badMetadataId).setError("no permission").buildPartial())
                .buildPartial());
        assertThatThrownBy(() -> badMetadata.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class)
                .hasMessageContaining("no permission");

        CompletableFuture<Void> nameFuture = room.localParticipant().setName("Alice");
        SetLocalNameRequest nameRequest =
                lastRequest(FfiRequest.MessageCase.SET_LOCAL_NAME).getSetLocalName();
        assertThat(nameRequest.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(nameRequest.getName()).isEqualTo("Alice");
        fake.emit(FfiEvent.newBuilder()
                .setSetLocalName(SetLocalNameCallback.newBuilder()
                        .setAsyncId(nameRequest.getRequestAsyncId()).buildPartial())
                .buildPartial());
        nameFuture.get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> attributesFuture =
                room.localParticipant().setAttributes(Map.of("a", "1", "b", "2"));
        SetLocalAttributesRequest attributesRequest =
                lastRequest(FfiRequest.MessageCase.SET_LOCAL_ATTRIBUTES)
                        .getSetLocalAttributes();
        assertThat(attributesRequest.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(attributesRequest.getAttributesList())
                .extracting(AttributesEntry::getKey, AttributesEntry::getValue)
                .containsExactlyInAnyOrder(
                        org.assertj.core.groups.Tuple.tuple("a", "1"),
                        org.assertj.core.groups.Tuple.tuple("b", "2"));
        fake.emit(FfiEvent.newBuilder()
                .setSetLocalAttributes(SetLocalAttributesCallback.newBuilder()
                        .setAsyncId(attributesRequest.getRequestAsyncId()).buildPartial())
                .buildPartial());
        attributesFuture.get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> permissionsFuture =
                room.localParticipant().setTrackSubscriptionPermissions(
                        false,
                        List.of(
                                new ParticipantTrackPermission(
                                        "bob", false, List.of("p1", "p2")),
                                new ParticipantTrackPermission("carol", true)));
        SetTrackSubscriptionPermissionsRequest permissionsRequest = lastRequest(
                FfiRequest.MessageCase.SET_TRACK_SUBSCRIPTION_PERMISSIONS)
                .getSetTrackSubscriptionPermissions();
        assertThat(permissionsRequest.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(permissionsRequest.getAllParticipantsAllowed()).isFalse();
        assertThat(permissionsRequest.getPermissionsList()).hasSize(2);
        assertThat(permissionsRequest.getPermissions(0).getParticipantIdentity())
                .isEqualTo("bob");
        assertThat(permissionsRequest.getPermissions(0).getAllowAll()).isFalse();
        assertThat(permissionsRequest.getPermissions(0).getAllowedTrackSidsList())
                .containsExactly("p1", "p2");
        assertThat(permissionsRequest.getPermissions(1).getParticipantIdentity())
                .isEqualTo("carol");
        assertThat(permissionsRequest.getPermissions(1).getAllowAll()).isTrue();
        permissionsFuture.get(5, TimeUnit.SECONDS);

        // Cancelling a set operation still cleans up its pending callback slot.
        CompletableFuture<Void> cancelled = room.localParticipant().setName("cancelled");
        assertThat(cancelled.cancel(true)).isTrue();
        long cancelledId = lastRequest(FfiRequest.MessageCase.SET_LOCAL_NAME)
                .getSetLocalName().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setSetLocalName(SetLocalNameCallback.newBuilder()
                        .setAsyncId(cancelledId).buildPartial())
                .buildPartial());
        awaitCondition("cancelled set operation removed",
                () -> runtime.pendingOperationCount() == 0);
        DomainInternals.closeTrackHandle(track);
    }

    @Test
    void trackRoomAttachmentContextHookNotifiesOnAttachTokenRefreshAndGuardedDetach()
            throws Exception {
        connectMinimal();
        long trackHandle = 9401L;
        fake.trackHandle(trackHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "hook-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        List<Room> contexts = new CopyOnWriteArrayList<>();
        List<String> credentials = new CopyOnWriteArrayList<>();
        CountDownLatch attachLatch = new CountDownLatch(1);
        CountDownLatch detachLatch = new CountDownLatch(1);
        CountDownLatch refreshLatch = new CountDownLatch(1);
        AutoCloseable registration = DomainInternals.addTrackRoomContextListener(track, new Track.RoomContextListener() {
            @Override
            public void onRoomContextChanged(Room r) {
                contexts.add(r);
                if (r != null) {
                    attachLatch.countDown();
                } else {
                    detachLatch.countDown();
                }
            }

            @Override
            public void onCredentialsUpdated(String token, String url) {
                credentials.add(token + "@" + url);
                if ("tok-refreshed@ws://localhost:7880".equals(token + "@" + url)) {
                    refreshLatch.countDown();
                }
            }
        });
        assertThat(contexts).isEmpty();

        DomainInternals.attachTrackToRoom(track, room);
        assertThat(attachLatch.await(5, TimeUnit.SECONDS)).isTrue();
        awaitCondition("credentials delivered on track context lane",
                () -> credentials.contains("tok@ws://localhost:7880"));
        assertThat(contexts).containsExactly(room);
        assertThat(credentials).contains("tok@ws://localhost:7880");

        fake.emit(roomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setTokenRefreshed(io.github.kongweiguang.livekit.rtc.internal.proto
                        .TokenRefreshed.newBuilder().setToken("tok-refreshed").buildPartial())
                .buildPartial()));
        assertThat(refreshLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(credentials).contains("tok-refreshed@ws://localhost:7880");

        int contextsBeforeDetach = contexts.size();
        DomainInternals.detachTrackFromRoom(track);
        assertThat(detachLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(contexts).hasSize(contextsBeforeDetach + 1);
        assertThat(contexts.get(contexts.size() - 1)).isNull();
        int afterDetach = contexts.size();
        DomainInternals.detachTrackFromRoom(track);
        barrier();
        assertThat(contexts).hasSize(afterDetach);

        DomainInternals.attachTrackToRoom(track, room);
        assertThat(DomainInternals.trackAttachedRoom(track)).isSameAs(room);
        registration.close();
        DomainInternals.detachTrackFromRoom(track);
        DomainInternals.closeTrackHandle(track);
    }

    @Test
    void disconnectAndEosCloseAllOwnedHandlesAndClearViews() throws Exception {
        fake.trackHandle(ROOM_HANDLE);
        fake.trackHandle(LOCAL_HANDLE);
        fake.trackHandle(REMOTE_HANDLE);
        fake.trackHandle(REMOTE_PUB_HANDLE);
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastRequest(FfiRequest.MessageCase.CONNECT).getConnect().getRequestAsyncId();
        fake.emit(connectResultEvent(
                asyncId,
                ROOM_HANDLE,
                roomInfo("sid-close", "close-room"),
                ownedParticipant(
                        LOCAL_HANDLE, "sid-local", "local", "Local", "",
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                .PARTICIPANT_KIND_STANDARD,
                        List.of(), Map.of(),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                .PARTICIPANT_STATE_JOINED,
                        io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .UNKNOWN_REASON),
                List.of(new ParticipantWithTracks(
                        ownedParticipant(
                                REMOTE_HANDLE, "sid-remote", "remote", "Remote", "",
                                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                        .PARTICIPANT_KIND_STANDARD,
                                List.of(), Map.of(),
                                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                        .PARTICIPANT_STATE_JOINED,
                                io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                        .UNKNOWN_REASON),
                        List.of(ownedTrackPublication(
                                REMOTE_PUB_HANDLE,
                                "pub-r",
                                "r-mic",
                                TrackKind.AUDIO,
                                TrackSource.MICROPHONE,
                                false, 0, 0, "audio/opus", false,
                                List.of(), List.of()))))));
        connectFuture.get(5, TimeUnit.SECONDS);

        long remoteTrackHandle = 8701L;
        fake.trackHandle(remoteTrackHandle);
        fake.emit(roomEvent(TrackSubscribed.newBuilder()
                .setParticipantIdentity("remote")
                .setTrack(ownedTrack(
                        remoteTrackHandle, "pub-r", "r-mic", TrackKind.AUDIO,
                        StreamState.ACTIVE, false))
                .buildPartial()));
        awaitCondition("remote track subscribed", () -> room.remoteParticipants()
                .get("remote").trackPublications().get("pub-r").track() != null);

        long localTrackHandle = 8702L;
        fake.trackHandle(localTrackHandle);
        LocalAudioTrack localTrack = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "local-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                localTrackHandle);
        CompletableFuture<LocalTrackPublication> publishFuture =
                room.localParticipant().publishTrack(localTrack);
        long publishAsyncId = lastRequest(FfiRequest.MessageCase.PUBLISH_TRACK)
                .getPublishTrack().getRequestAsyncId();
        long localPubHandle = 8703L;
        fake.trackHandle(localPubHandle);
        fake.emit(publishTrackCallback(publishAsyncId, ownedTrackPublication(
                localPubHandle,
                "pub-l",
                "local-mic",
                TrackKind.AUDIO,
                TrackSource.MICROPHONE,
                false, 0, 0, "audio/opus", false,
                List.of(), List.of())));
        publishFuture.get(5, TimeUnit.SECONDS);

        CountDownLatch disconnectedLatch = new CountDownLatch(1);
        room.onDisconnected(reason -> disconnectedLatch.countDown());
        fake.emit(roomEvent(Disconnected.newBuilder()
                .setReason(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                        .CLIENT_INITIATED)
                .buildPartial()));
        assertThat(disconnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        awaitCondition("all handles closed on disconnect", () -> fake.liveHandles.isEmpty());
        assertThat(room.remoteParticipants()).isEmpty();
        assertThatThrownBy(() -> room.localParticipant())
                .isInstanceOf(IllegalStateException.class);

        // EOS on a fresh connection also cleans up everything.
        CompletableFuture<Void> secondConnect = room.connect("ws://localhost:7880", "tok2");
        long secondAsyncId = lastRequest(FfiRequest.MessageCase.CONNECT)
                .getConnect().getRequestAsyncId();
        long roomHandle2 = 1100L;
        long localHandle2 = 1101L;
        long remoteHandle2 = 1102L;
        fake.trackHandle(roomHandle2);
        fake.trackHandle(localHandle2);
        fake.trackHandle(remoteHandle2);
        fake.emit(connectResultEvent(
                secondAsyncId,
                roomHandle2,
                roomInfo("sid-2", "eos-room"),
                ownedParticipant(
                        localHandle2, "sid-l2", "local", "Local", "",
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                .PARTICIPANT_KIND_STANDARD,
                        List.of(), Map.of(),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                .PARTICIPANT_STATE_JOINED,
                        io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .UNKNOWN_REASON),
                List.of(new ParticipantWithTracks(
                        ownedParticipant(
                                remoteHandle2, "sid-r2", "remote2", "Remote2", "",
                                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                        .PARTICIPANT_KIND_STANDARD,
                                List.of(), Map.of(),
                                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                        .PARTICIPANT_STATE_JOINED,
                                io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                        .UNKNOWN_REASON),
                        List.of()))));
        secondConnect.get(5, TimeUnit.SECONDS);
        assertThat(room.remoteParticipants()).containsKey("remote2");
        fake.emit(roomEvent(roomHandle2, RoomEvent.newBuilder()
                .setEos(RoomEOS.getDefaultInstance())
                .buildPartial()));
        awaitCondition("all handles closed on EOS", () -> fake.liveHandles.isEmpty());
        assertThat(room.remoteParticipants()).isEmpty();
        assertThat(room.isConnected()).isFalse();
    }

    @Test
    void firstSubscriptionTerminalOutcomeIsClaimedAtomicallyBeforeOffLaneDelivery()
            throws Exception {
        connectMinimal();
        long trackHandle = 6320L;
        long pubHandle = 6321L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(pubHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "claim-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        CompletableFuture<LocalTrackPublication> publishFuture =
                room.localParticipant().publishTrack(track);
        long asyncId = lastRequest(FfiRequest.MessageCase.PUBLISH_TRACK)
                .getPublishTrack().getRequestAsyncId();
        fake.emit(publishTrackCallback(
                asyncId,
                ownedTrackPublication(
                        pubHandle,
                        "pub-claim",
                        "claim-mic",
                        TrackKind.AUDIO,
                        TrackSource.MICROPHONE,
                        false,
                        0,
                        0,
                        "audio/opus",
                        false,
                        List.of(),
                        List.of())));
        LocalTrackPublication publication = publishFuture.get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> wait = publication.waitForSubscription();

        // First subscribed outcome wins synchronously on the state lane even
        // before its off-lane completion task runs; later failure is a no-op.
        assertThat(DomainInternals.completeFirstSubscription(publication)).isTrue();
        assertThat(DomainInternals.completeFirstSubscription(publication)).isFalse();
        DomainInternals.failFirstSubscription(
                publication, new io.github.kongweiguang.livekit.rtc.LiveKitException(
                        "late disconnect"));
        assertThat(wait.get(5, TimeUnit.SECONDS)).isNull();
        DomainInternals.closeTrackHandle(track);
    }

    @Test
    void cancelledPublishTrackCompensatesLateSuccessAndReleasesHandles() throws Exception {
        connectMinimal();
        long trackHandle = 6301L;
        long pubHandle = 6302L;
        fake.trackHandle(trackHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "cancel-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        CompletableFuture<LocalTrackPublication> publishFuture =
                room.localParticipant().publishTrack(track);
        long asyncId = lastRequest(FfiRequest.MessageCase.PUBLISH_TRACK)
                .getPublishTrack().getRequestAsyncId();
        assertThat(publishFuture.cancel(true)).isTrue();

        fake.trackHandle(pubHandle);
        fake.emit(publishTrackCallback(
                asyncId,
                ownedTrackPublication(
                        pubHandle,
                        "pub-cancelled",
                        "cancel-mic",
                        TrackKind.AUDIO,
                        TrackSource.MICROPHONE,
                        false,
                        0,
                        0,
                        "audio/opus",
                        false,
                        List.of(),
                        List.of())));
        awaitCondition("compensating unpublish request",
                () -> fake.requests.stream().anyMatch(
                        r -> r.getMessageCase() == FfiRequest.MessageCase.UNPUBLISH_TRACK));
        awaitCondition("abandoned publish handles released",
                () -> !fake.liveHandles.contains(trackHandle)
                        && !fake.liveHandles.contains(pubHandle));
        UnpublishTrackRequest unpublish = lastRequest(FfiRequest.MessageCase.UNPUBLISH_TRACK)
                .getUnpublishTrack();
        assertThat(unpublish.getLocalParticipantHandle()).isEqualTo(LOCAL_HANDLE);
        assertThat(unpublish.getTrackSid()).isEqualTo("pub-cancelled");
        assertThat(unpublish.getStopOnUnpublish()).isTrue();
        assertThat(unpublish.hasRequestAsyncId()).isTrue();
        assertThat(unpublish.getRequestAsyncId()).isPositive();
        assertThat(fake.allDrops).contains(trackHandle, pubHandle);
        assertThat(room.localParticipant().trackPublications()).isEmpty();
    }

    @Test
    void publishTrackCallbackImmediatelyFollowedByRepublishedPreservesOrder() throws Exception {
        connectMinimal();
        long trackHandle = 6310L;
        long pubHandle = 6311L;
        fake.trackHandle(trackHandle);
        fake.trackHandle(pubHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("", "fifo-mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        CompletableFuture<LocalTrackPublication> publishFuture =
                room.localParticipant().publishTrack(track);
        long asyncId = lastRequest(FfiRequest.MessageCase.PUBLISH_TRACK)
                .getPublishTrack().getRequestAsyncId();

        fake.emit(publishTrackCallback(
                asyncId,
                ownedTrackPublication(
                        pubHandle,
                        "pub-1",
                        "fifo-mic",
                        TrackKind.AUDIO,
                        TrackSource.MICROPHONE,
                        false,
                        0,
                        0,
                        "audio/opus",
                        false,
                        List.of(),
                        List.of())));
        fake.emit(roomEvent(LocalTrackRepublished.newBuilder()
                .setPublicationHandle(pubHandle)
                .setPreviousSid("pub-1")
                .setInfo(trackPublicationInfo(
                        "pub-2",
                        "fifo-mic-v2",
                        TrackKind.AUDIO,
                        TrackSource.MICROPHONE,
                        false,
                        0,
                        0,
                        "audio/opus",
                        false,
                        List.of(),
                        List.of()))
                .buildPartial()));
        LocalTrackPublication publication = publishFuture.get(5, TimeUnit.SECONDS);
        flushLane();
        assertThat(publication.sid()).isEqualTo("pub-2");
        assertThat(publication.track()).isSameAs(track);
        assertThat(track.sid()).isEqualTo("pub-2");
        assertThat(room.localParticipant().trackPublications()).containsOnlyKeys("pub-2");
        assertThat(room.localParticipant().trackPublications().get("pub-2"))
                .isSameAs(publication);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private void connectMinimal() throws Exception {
        fake.trackHandle(ROOM_HANDLE);
        fake.trackHandle(LOCAL_HANDLE);
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastRequest(FfiRequest.MessageCase.CONNECT).getConnect().getRequestAsyncId();
        fake.emit(connectResultEvent(
                asyncId,
                ROOM_HANDLE,
                roomInfo("sid-room", "demo"),
                ownedParticipant(
                        LOCAL_HANDLE, "sid-local", "local", "Local", "",
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                .PARTICIPANT_KIND_STANDARD,
                        List.of(), Map.of(),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                .PARTICIPANT_STATE_JOINED,
                        io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .UNKNOWN_REASON),
                List.of()));
        connectFuture.get(5, TimeUnit.SECONDS);
    }

    private void connectWithRemoteParticipant() throws Exception {
        fake.trackHandle(ROOM_HANDLE);
        fake.trackHandle(LOCAL_HANDLE);
        fake.trackHandle(REMOTE_HANDLE);
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastRequest(FfiRequest.MessageCase.CONNECT).getConnect().getRequestAsyncId();
        fake.emit(connectResultEvent(
                asyncId,
                ROOM_HANDLE,
                roomInfo("sid-room", "demo"),
                ownedParticipant(
                        LOCAL_HANDLE, "sid-local", "local", "Local", "",
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                .PARTICIPANT_KIND_STANDARD,
                        List.of(), Map.of(),
                        io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                .PARTICIPANT_STATE_JOINED,
                        io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .UNKNOWN_REASON),
                List.of(new ParticipantWithTracks(
                        ownedParticipant(
                                REMOTE_HANDLE, "sid-remote", "remote", "Remote", "",
                                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind
                                        .PARTICIPANT_KIND_STANDARD,
                                List.of(), Map.of(),
                                io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState
                                        .PARTICIPANT_STATE_JOINED,
                                io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                        .UNKNOWN_REASON),
                        List.of()))));
        connectFuture.get(5, TimeUnit.SECONDS);
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            Thread.onSpinWait();
        }
    }

    private void flushLane() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        room.stateMachine().executeOnLane(latch::countDown);
        assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
    }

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
            fake.emit(roomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                    .setRoomMetadataChanged(RoomMetadataChanged.newBuilder()
                            .setMetadata("barrier")
                            .buildPartial())
                    .buildPartial()));
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            registration.close();
        }
    }

    private FfiRequest lastRequest(FfiRequest.MessageCase messageCase) {
        for (int i = fake.requests.size() - 1; i >= 0; i--) {
            FfiRequest request = fake.requests.get(i);
            if (request.getMessageCase() == messageCase) {
                return request;
            }
        }
        throw new AssertionError("No request of case " + messageCase);
    }

    private static FfiEvent roomEvent(RoomEvent.Builder builder) {
        return roomEvent(ROOM_HANDLE, builder.buildPartial());
    }

    private static FfiEvent roomEvent(RoomEvent roomEvent) {
        return roomEvent(ROOM_HANDLE, roomEvent);
    }

    private static FfiEvent roomEvent(LocalTrackPublished.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackPublished(builder).buildPartial());
    }

    private static FfiEvent roomEvent(LocalTrackSubscribed.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackSubscribed(builder).buildPartial());
    }

    private static FfiEvent roomEvent(LocalTrackRepublished.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackRepublished(builder).buildPartial());
    }

    private static FfiEvent roomEvent(LocalTrackUnpublished.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackUnpublished(builder).buildPartial());
    }

    private static FfiEvent roomEvent(DataPacketReceived.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setDataPacketReceived(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantConnected.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantConnected(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantDisconnected.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantDisconnected(builder).buildPartial());
    }

    private static FfiEvent roomEvent(TrackPublished.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setTrackPublished(builder).buildPartial());
    }

    private static FfiEvent roomEvent(TrackUnpublished.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setTrackUnpublished(builder).buildPartial());
    }

    private static FfiEvent roomEvent(TrackSubscribed.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setTrackSubscribed(builder).buildPartial());
    }

    private static FfiEvent roomEvent(TrackUnsubscribed.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setTrackUnsubscribed(builder).buildPartial());
    }

    private static FfiEvent roomEvent(TrackSubscriptionFailed.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setTrackSubscriptionFailed(builder).buildPartial());
    }

    private static FfiEvent roomEvent(TrackMuted.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setTrackMuted(builder).buildPartial());
    }

    private static FfiEvent roomEvent(TrackUnmuted.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setTrackUnmuted(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ActiveSpeakersChanged.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setActiveSpeakersChanged(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantMetadataChanged.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantMetadataChanged(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantNameChanged.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantNameChanged(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantAttributesChanged.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantAttributesChanged(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantPermissionChanged.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantPermissionChanged(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantActive.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantActive(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ConnectionQualityChanged.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setConnectionQualityChanged(builder).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantsUpdated.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setParticipantsUpdated(builder).buildPartial());
    }

    private static FfiEvent roomEvent(Disconnected.Builder builder) {
        return roomEvent(RoomEvent.newBuilder().setDisconnected(builder).buildPartial());
    }

    private static FfiEvent roomEvent(LocalTrackPublished event) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackPublished(event).buildPartial());
    }

    private static FfiEvent roomEvent(LocalTrackSubscribed event) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackSubscribed(event).buildPartial());
    }

    private static FfiEvent roomEvent(LocalTrackRepublished event) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackRepublished(event).buildPartial());
    }

    private static FfiEvent roomEvent(LocalTrackUnpublished event) {
        return roomEvent(RoomEvent.newBuilder().setLocalTrackUnpublished(event).buildPartial());
    }

    private static FfiEvent roomEvent(DataPacketReceived event) {
        return roomEvent(RoomEvent.newBuilder().setDataPacketReceived(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantConnected event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantConnected(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantDisconnected event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantDisconnected(event).buildPartial());
    }

    private static FfiEvent roomEvent(TrackPublished event) {
        return roomEvent(RoomEvent.newBuilder().setTrackPublished(event).buildPartial());
    }

    private static FfiEvent roomEvent(TrackUnpublished event) {
        return roomEvent(RoomEvent.newBuilder().setTrackUnpublished(event).buildPartial());
    }

    private static FfiEvent roomEvent(TrackSubscribed event) {
        return roomEvent(RoomEvent.newBuilder().setTrackSubscribed(event).buildPartial());
    }

    private static FfiEvent roomEvent(TrackUnsubscribed event) {
        return roomEvent(RoomEvent.newBuilder().setTrackUnsubscribed(event).buildPartial());
    }

    private static FfiEvent roomEvent(TrackSubscriptionFailed event) {
        return roomEvent(RoomEvent.newBuilder().setTrackSubscriptionFailed(event).buildPartial());
    }

    private static FfiEvent roomEvent(TrackMuted event) {
        return roomEvent(RoomEvent.newBuilder().setTrackMuted(event).buildPartial());
    }

    private static FfiEvent roomEvent(TrackUnmuted event) {
        return roomEvent(RoomEvent.newBuilder().setTrackUnmuted(event).buildPartial());
    }

    private static FfiEvent roomEvent(ActiveSpeakersChanged event) {
        return roomEvent(RoomEvent.newBuilder().setActiveSpeakersChanged(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantMetadataChanged event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantMetadataChanged(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantNameChanged event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantNameChanged(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantAttributesChanged event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantAttributesChanged(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantPermissionChanged event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantPermissionChanged(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantActive event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantActive(event).buildPartial());
    }

    private static FfiEvent roomEvent(ConnectionQualityChanged event) {
        return roomEvent(RoomEvent.newBuilder().setConnectionQualityChanged(event).buildPartial());
    }

    private static FfiEvent roomEvent(ParticipantsUpdated event) {
        return roomEvent(RoomEvent.newBuilder().setParticipantsUpdated(event).buildPartial());
    }

    private static FfiEvent roomEvent(Disconnected event) {
        return roomEvent(RoomEvent.newBuilder().setDisconnected(event).buildPartial());
    }

    private static FfiEvent roomEvent(long roomHandle, RoomEvent roomEvent) {
        return FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder(roomEvent)
                        .setRoomHandle(roomHandle)
                        .buildPartial())
                .buildPartial();
    }

    private static FfiOwnedHandle ownedHandle(long id) {
        return FfiOwnedHandle.newBuilder().setId(id).buildPartial();
    }

    private static OwnedParticipant ownedParticipant(
            long handleId,
            String sid,
            String identity,
            String name,
            String metadata,
            io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind kind,
            List<io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKindDetail>
                    kindDetails,
            Map<String, String> attributes,
            io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState state,
            io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason reason) {
        return OwnedParticipant.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(participantInfo(
                        sid, name, identity, metadata, attributes, kind, kindDetails,
                        state, reason))
                .buildPartial();
    }

    private static ParticipantInfo participantInfo(
            String sid,
            String name,
            String identity,
            String metadata,
            Map<String, String> attributes,
            io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind kind,
            List<io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKindDetail>
                    kindDetails,
            io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState state,
            io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason reason) {
        return ParticipantInfo.newBuilder()
                .setSid(sid)
                .setName(name)
                .setIdentity(identity)
                .setState(state)
                .setMetadata(metadata)
                .putAllAttributes(attributes)
                .setKind(kind)
                .setDisconnectReason(reason)
                .setJoinedAt(1_700_000_000_000L)
                .addAllKindDetails(kindDetails)
                .setClientProtocol(1)
                .buildPartial();
    }

    private static OwnedTrackPublication ownedTrackPublication(
            long handleId,
            String sid,
            String name,
            TrackKind kind,
            TrackSource source,
            boolean simulcasted,
            int width,
            int height,
            String mimeType,
            boolean muted,
            List<AudioTrackFeature> audioFeatures,
            List<FrameMetadataFeature> frameMetadataFeatures) {
        return OwnedTrackPublication.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(trackPublicationInfo(
                        sid, name, kind, source, simulcasted, width, height, mimeType,
                        muted, audioFeatures, frameMetadataFeatures))
                .buildPartial();
    }

    private static TrackPublicationInfo trackPublicationInfo(
            String sid,
            String name,
            TrackKind kind,
            TrackSource source,
            boolean simulcasted,
            int width,
            int height,
            String mimeType,
            boolean muted,
            List<AudioTrackFeature> audioFeatures,
            List<FrameMetadataFeature> frameMetadataFeatures) {
        TrackPublicationInfo.Builder builder = TrackPublicationInfo.newBuilder()
                .setSid(sid)
                .setName(name)
                .setKind(io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind.valueOf(
                        kind.name().equals("AUDIO") ? "KIND_AUDIO"
                                : kind.name().equals("VIDEO") ? "KIND_VIDEO" : "KIND_UNKNOWN"))
                .setSource(source == TrackSource.CAMERA
                        ? io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_CAMERA
                        : source == TrackSource.MICROPHONE
                                ? io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_MICROPHONE
                                : source == TrackSource.SCREENSHARE
                                        ? io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_SCREENSHARE
                                        : source == TrackSource.SCREENSHARE_AUDIO
                                                ? io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_SCREENSHARE_AUDIO
                                                : io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_UNKNOWN)
                .setSimulcasted(simulcasted)
                .setWidth(width)
                .setHeight(height)
                .setMimeType(mimeType)
                .setMuted(muted)
                .setRemote(true)
                .setEncryptionType(io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType.NONE);
        for (AudioTrackFeature feature : audioFeatures) {
            builder.addAudioFeatures(switch (feature) {
                case STEREO -> io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature.TF_STEREO;
                case NO_DTX -> io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature.TF_NO_DTX;
                case AUTO_GAIN_CONTROL -> io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature.TF_AUTO_GAIN_CONTROL;
                case ECHO_CANCELLATION -> io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature.TF_ECHO_CANCELLATION;
                case NOISE_SUPPRESSION -> io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature.TF_NOISE_SUPPRESSION;
                case ENHANCED_NOISE_CANCELLATION -> io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature.TF_ENHANCED_NOISE_CANCELLATION;
                case PRECONNECT_BUFFER -> io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature.TF_PRECONNECT_BUFFER;
            });
        }
        for (FrameMetadataFeature feature : frameMetadataFeatures) {
            builder.addFrameMetadataFeatures(switch (feature) {
                case USER_TIMESTAMP -> io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadataFeature.FMF_USER_TIMESTAMP;
                case FRAME_ID -> io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadataFeature.FMF_FRAME_ID;
                case USER_DATA -> io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadataFeature.FMF_USER_DATA;
            });
        }
        return builder.buildPartial();
    }

    private static OwnedTrack ownedTrack(
            long handleId,
            String sid,
            String name,
            TrackKind kind,
            StreamState streamState,
            boolean muted) {
        return OwnedTrack.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(TrackInfo.newBuilder()
                        .setSid(sid)
                        .setName(name)
                        .setKind(kind == TrackKind.AUDIO
                                ? io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind.KIND_AUDIO
                                : kind == TrackKind.VIDEO
                                        ? io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind.KIND_VIDEO
                                        : io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind.KIND_UNKNOWN)
                        .setStreamState(streamState == StreamState.ACTIVE
                                ? io.github.kongweiguang.livekit.rtc.internal.proto.StreamState.STATE_ACTIVE
                                : streamState == StreamState.PAUSED
                                        ? io.github.kongweiguang.livekit.rtc.internal.proto.StreamState.STATE_PAUSED
                                        : io.github.kongweiguang.livekit.rtc.internal.proto.StreamState.STATE_UNKNOWN)
                        .setMuted(muted)
                        .setRemote(true)
                        .buildPartial())
                .buildPartial();
    }

    private static RoomInfo roomInfo(String sid, String name) {
        return RoomInfo.newBuilder()
                .setSid(sid)
                .setName(name)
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
                .buildPartial();
    }

    private static FfiEvent connectResultEvent(
            long asyncId,
            long roomHandle,
            RoomInfo info,
            OwnedParticipant localParticipant,
            List<ParticipantWithTracks> participants) {
        ConnectCallback.Result.Builder result = ConnectCallback.Result.newBuilder()
                .setRoom(OwnedRoom.newBuilder()
                        .setHandle(ownedHandle(roomHandle))
                        .setInfo(info)
                        .buildPartial());
        if (localParticipant != null) {
            result.setLocalParticipant(localParticipant);
        }
        for (ParticipantWithTracks participant : participants) {
            ConnectCallback.ParticipantWithTracks.Builder builder =
                    ConnectCallback.ParticipantWithTracks.newBuilder()
                            .setParticipant(participant.participant());
            for (OwnedTrackPublication publication : participant.publications()) {
                builder.addPublications(publication);
            }
            result.addParticipants(builder.buildPartial());
        }
        return FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .setResult(result.buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent publishTrackCallback(
            long asyncId, OwnedTrackPublication publication) {
        return FfiEvent.newBuilder()
                .setPublishTrack(PublishTrackCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .setPublication(publication)
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent unpublishTrackCallback(long asyncId, String error) {
        UnpublishTrackCallback.Builder builder = UnpublishTrackCallback.newBuilder()
                .setAsyncId(asyncId);
        if (error != null) {
            builder.setError(error);
        }
        return FfiEvent.newBuilder()
                .setUnpublishTrack(builder.buildPartial())
                .buildPartial();
    }

    private static FfiEvent publishDataCallback(long asyncId, String error) {
        PublishDataCallback.Builder builder = PublishDataCallback.newBuilder()
                .setAsyncId(asyncId);
        if (error != null) {
            builder.setError(error);
        }
        return FfiEvent.newBuilder()
                .setPublishData(builder.buildPartial())
                .buildPartial();
    }

    private static DataPacketReceived.Builder dataPacketReceived(
            io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind kind,
            String identity,
            long handleId,
            long dataPtr,
            long dataLen,
            String topic) {
        UserPacket.Builder user = UserPacket.newBuilder()
                .setData(OwnedBuffer.newBuilder()
                        .setHandle(ownedHandle(handleId))
                        .setData(BufferInfo.newBuilder()
                                .setDataPtr(dataPtr)
                                .setDataLen(dataLen)
                                .buildPartial())
                        .buildPartial());
        if (topic != null) {
            user.setTopic(topic);
        }
        return DataPacketReceived.newBuilder()
                .setKind(kind)
                .setParticipantIdentity(identity)
                .setUser(user.buildPartial());
    }

    private record ParticipantWithTracks(
            OwnedParticipant participant, List<OwnedTrackPublication> publications) {
    }

    private static final class FakeNativeBuffer implements NativeBuffer {

        private final long address;
        private final byte[] bytes;
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicInteger closeCount = new AtomicInteger();
        private final CountDownLatch closedLatch = new CountDownLatch(1);

        private FakeNativeBuffer(long address, byte[] bytes) {
            this.address = address;
            this.bytes = bytes.clone();
        }

        @Override
        public long address() {
            if (closed.get()) {
                throw new IllegalStateException("NativeBuffer is already closed");
            }
            return address;
        }

        @Override
        public int length() {
            return bytes.length;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
            if (closed.compareAndSet(false, true)) {
                closedLatch.countDown();
            }
        }

        private boolean isClosed() {
            return closed.get();
        }

        private int closeCount() {
            return closeCount.get();
        }

        private boolean awaitClosed(long timeout, TimeUnit unit) throws InterruptedException {
            return closedLatch.await(timeout, unit);
        }
    }

    private static final class FakeFfiTransport implements FfiTransport {

        private volatile Consumer<byte[]> callback;
        private volatile Consumer<FfiRequest> requestHook;
        private final List<FfiRequest> requests = new CopyOnWriteArrayList<>();
        private final List<Long> allDrops = new CopyOnWriteArrayList<>();
        private final List<Long> dropsAfterDispose = new CopyOnWriteArrayList<>();
        private final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();
        private final Map<Long, FakeNativeBuffer> buffers = new ConcurrentHashMap<>();
        private final Map<Long, byte[]> memory = new ConcurrentHashMap<>();
        private final List<FakeNativeBuffer> allocatedBuffers = new CopyOnWriteArrayList<>();
        private final AtomicLong nextAddress = new AtomicLong(0x100000L);
        private volatile boolean disposed;

        private void trackHandle(long handleId) {
            liveHandles.add(handleId);
        }

        private void preloadMemory(long address, byte[] bytes) {
            memory.put(address, bytes.clone());
        }

        private byte[] memoryAt(long address) {
            byte[] value = memory.get(address);
            return value == null ? null : value.clone();
        }

        private FakeNativeBuffer lastBuffer() {
            return allocatedBuffers.get(allocatedBuffers.size() - 1);
        }

        private int openBufferCount() {
            int open = 0;
            for (FakeNativeBuffer buffer : allocatedBuffers) {
                if (!buffer.isClosed()) {
                    open++;
                }
            }
            return open;
        }

        private void emit(FfiEvent event) {
            Consumer<byte[]> current = callback;
            if (current == null) {
                throw new IllegalStateException("transport not initialized");
            }
            current.accept(event.toByteArray());
        }

        @Override
        public void initialize(
                Consumer<byte[]> eventCallback,
                boolean captureLogs,
                String sdk,
                String sdkVersion) {
            this.callback = eventCallback;
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            FfiRequest request;
            try {
                request = FfiRequest.parseFrom(requestBytes);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("malformed request", e);
            }
            requests.add(request);
            Consumer<FfiRequest> hook = requestHook;
            if (hook != null) {
                hook.accept(request);
            }
            FfiResponse response = switch (request.getMessageCase()) {
                case CONNECT -> FfiResponse.newBuilder()
                        .setConnect(ConnectResponse.newBuilder()
                                .setAsyncId(request.getConnect().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case DISCONNECT -> FfiResponse.newBuilder()
                        .setDisconnect(DisconnectResponse.newBuilder()
                                .setAsyncId(request.getDisconnect().hasRequestAsyncId()
                                        ? request.getDisconnect().getRequestAsyncId()
                                        : 0L)
                                .buildPartial())
                        .buildPartial();
                case READY_FOR_ROOM_EVENT -> FfiResponse.newBuilder()
                        .setReadyForRoomEvent(ReadyForRoomEventResponse.getDefaultInstance())
                        .buildPartial();
                case PUBLISH_TRACK -> FfiResponse.newBuilder()
                        .setPublishTrack(PublishTrackResponse.newBuilder()
                                .setAsyncId(request.getPublishTrack().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case UNPUBLISH_TRACK -> FfiResponse.newBuilder()
                        .setUnpublishTrack(UnpublishTrackResponse.newBuilder()
                                .setAsyncId(request.getUnpublishTrack().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case PUBLISH_DATA -> FfiResponse.newBuilder()
                        .setPublishData(PublishDataResponse.newBuilder()
                                .setAsyncId(request.getPublishData().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case SET_LOCAL_METADATA -> FfiResponse.newBuilder()
                        .setSetLocalMetadata(SetLocalMetadataResponse.newBuilder()
                                .setAsyncId(request.getSetLocalMetadata().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case SET_LOCAL_NAME -> FfiResponse.newBuilder()
                        .setSetLocalName(SetLocalNameResponse.newBuilder()
                                .setAsyncId(request.getSetLocalName().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case SET_LOCAL_ATTRIBUTES -> FfiResponse.newBuilder()
                        .setSetLocalAttributes(SetLocalAttributesResponse.newBuilder()
                                .setAsyncId(request.getSetLocalAttributes().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case LOCAL_TRACK_MUTE -> FfiResponse.newBuilder()
                        .setLocalTrackMute(LocalTrackMuteResponse.newBuilder()
                                .setMuted(request.getLocalTrackMute().getMute())
                                .buildPartial())
                        .buildPartial();
                case SET_SUBSCRIBED -> FfiResponse.newBuilder()
                        .setSetSubscribed(SetSubscribedResponse.getDefaultInstance())
                        .buildPartial();
                case ENABLE_REMOTE_TRACK_PUBLICATION -> FfiResponse.newBuilder()
                        .setEnableRemoteTrackPublication(
                                EnableRemoteTrackPublicationResponse.getDefaultInstance())
                        .buildPartial();
                case SET_REMOTE_TRACK_PUBLICATION_QUALITY -> FfiResponse.newBuilder()
                        .setSetRemoteTrackPublicationQuality(
                                SetRemoteTrackPublicationQualityResponse.getDefaultInstance())
                        .buildPartial();
                case SET_TRACK_SUBSCRIPTION_PERMISSIONS -> FfiResponse.newBuilder()
                        .setSetTrackSubscriptionPermissions(
                                SetTrackSubscriptionPermissionsResponse.getDefaultInstance())
                        .buildPartial();
                default -> FfiResponse.getDefaultInstance();
            };
            return response.toByteArray();
        }

        @Override
        public NativeBuffer allocateBuffer(byte[] bytes) {
            long address = nextAddress.addAndGet(64L);
            FakeNativeBuffer buffer = new FakeNativeBuffer(address, bytes);
            buffers.put(address, buffer);
            memory.put(address, bytes.clone());
            allocatedBuffers.add(buffer);
            return new NativeBuffer() {
                @Override
                public long address() {
                    return buffer.address();
                }

                @Override
                public int length() {
                    return buffer.length();
                }

                @Override
                public void close() {
                    buffers.remove(address, buffer);
                    memory.remove(address);
                    buffer.close();
                }
            };
        }

        @Override
        public byte[] readMemory(long address, int length) {
            if (length < 0) {
                throw new IllegalArgumentException("negative length");
            }
            if (length == 0) {
                return new byte[0];
            }
            byte[] value = memory.get(address);
            if (value == null) {
                throw new IllegalArgumentException("unmapped native address " + address);
            }
            if (length > value.length) {
                throw new IllegalArgumentException("read past end of native buffer");
            }
            return Arrays.copyOf(value, length);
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
            boolean removed = liveHandles.remove(handleId);
            allDrops.add(handleId);
            return removed;
        }

        @Override
        public void dispose() {
            disposed = true;
        }
    }
}
