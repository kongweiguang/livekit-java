/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.ActiveSpeakersChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ChatMessageReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionStateChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataStreamChunkReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataStreamHeaderReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataStreamTrailerReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.Disconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeStateChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackRepublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.Panic;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantAttributesChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantDisconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantEncryptionStatusChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantNameChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantPermissionChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantsUpdated;
import io.github.kongweiguang.livekit.rtc.internal.proto.Reconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.Reconnecting;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamState;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublicationInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomSidChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TokenRefreshed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomEventSink;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomStateAccess;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEManager;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProvider;
import io.github.kongweiguang.livekit.rtc.participant.LocalParticipant;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.RuntimeState;
import java.time.Duration;
import java.time.Instant;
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
import java.util.concurrent.TimeoutException;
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
class RoomLifecycleTest {

    private static final long ROOM_HANDLE_A = 1001L;
    private static final long ROOM_HANDLE_B = 2002L;
    private static final long LOCAL_PARTICIPANT_HANDLE = 1002L;
    private static final long REMOTE_PARTICIPANT_HANDLE = 1003L;
    private static final long REMOTE_PUBLICATION_HANDLE = 1004L;

    private FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;
    private final AtomicLong handleSequence = new AtomicLong(50_000L);

    @BeforeEach
    void setUp() {
        fake = new FakeFfiTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = new Room(runtime);
    }

    @AfterEach
    void tearDown() {
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
        assertThat(fake.dropsAfterDispose).as("drops attempted after dispose").isEmpty();
        assertThat(fake.allDrops).as("duplicate handle drops").doesNotHaveDuplicates();
    }

    @Test
    void fullConnectSequenceCompletesHandshakeBeforeFutureAndEmitsListenersOffControlThread()
            throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        List<String> threads = new CopyOnWriteArrayList<>();
        CountDownLatch connectedLatch = new CountDownLatch(1);
        CountDownLatch stateConnectedLatch = new CountDownLatch(1);
        CountDownLatch metadataLatch = new CountDownLatch(1);
        room.addListener(new RoomListener() {
            @Override
            public void onConnected(Room r) {
                events.add("connected");
                threads.add(Thread.currentThread().getName());
                connectedLatch.countDown();
            }

            @Override
            public void onConnectionStateChanged(Room r, ConnectionState state) {
                events.add("state:" + state);
                threads.add(Thread.currentThread().getName());
                if (state == ConnectionState.CONNECTED) {
                    stateConnectedLatch.countDown();
                }
            }

            @Override
            public void onRoomMetadataChanged(Room r, String oldMetadata, String newMetadata) {
                if ("post-ready".equals(newMetadata)) {
                    events.add("metadata:" + newMetadata);
                    threads.add(Thread.currentThread().getName());
                    metadataLatch.countDown();
                }
            }
        });
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.READY_FOR_ROOM_EVENT) {
                long rh = request.getReadyForRoomEvent().getRoomHandle();
                // Delivered synchronously inside the readiness request: proves
                // the RoomEvent listener was installed before readiness.
                fake.emit(FfiEvent.newBuilder()
                        .setRoomEvent(RoomEvent.newBuilder()
                                .setRoomHandle(rh)
                                .setRoomMetadataChanged(RoomMetadataChanged.newBuilder()
                                        .setMetadata("post-ready")
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial());
            }
        };

        RoomOptions options = RoomOptions.builder()
                .autoSubscribe(false)
                .dynacast(true)
                .rtcConfiguration(RtcConfiguration.builder()
                        .iceTransportType(IceTransportType.NOHOST)
                        .continualGatheringPolicy(ContinualGatheringPolicy.GATHER_ONCE)
                        .addIceServer(IceServer.withCredentials("turn:x", "u", "p"))
                        .build())
                .connectTimeout(Duration.ofSeconds(7))
                .singlePeerConnection(true)
                .dataStreamOptions(DataStreamOptions.of(4096))
                .build();

        CompletableFuture<Void> connectFuture =
                room.connect("ws://localhost:7880", "tok", options);

        assertThat(fake.requests).hasSize(1);
        FfiRequest connectRequest = fake.requests.get(0);
        assertThat(connectRequest.getMessageCase()).isEqualTo(FfiRequest.MessageCase.CONNECT);
        ConnectRequest connect = connectRequest.getConnect();
        assertThat(connect.getUrl()).isEqualTo("ws://localhost:7880");
        assertThat(connect.getToken()).isEqualTo("tok");
        assertThat(connect.hasRequestAsyncId()).isTrue();
        assertThat(connect.getRequestAsyncId()).isPositive();
        assertThat(connect.getOptions().getAutoSubscribe()).isFalse();
        assertThat(connect.getOptions().getDynacast()).isTrue();
        assertThat(connect.getOptions().getConnectTimeoutMs()).isEqualTo(7000L);
        assertThat(connect.getOptions().getSinglePeerConnection()).isTrue();
        assertThat(connect.getOptions().getDataStream().getMaxPayloadByteLength())
                .isEqualTo(4096L);
        assertThat(connect.getOptions().getRtcConfig().getIceTransportType())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.IceTransportType.TRANSPORT_NOHOST);
        assertThat(connect.getOptions().getRtcConfig().getContinualGatheringPolicy())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.ContinualGatheringPolicy.GATHER_ONCE);
        assertThat(connect.getOptions().getRtcConfig().getIceServers(0).getUrls(0))
                .isEqualTo("turn:x");
        assertThat(connect.getOptions().getRtcConfig().getIceServers(0).getUsername())
                .isEqualTo("u");
        assertThat(connect.getOptions().getRtcConfig().getIceServers(0).getPassword())
                .isEqualTo("p");

        fake.trackHandle(ROOM_HANDLE_A);
        fake.trackHandle(LOCAL_PARTICIPANT_HANDLE);
        fake.trackHandle(REMOTE_PARTICIPANT_HANDLE);
        fake.trackHandle(REMOTE_PUBLICATION_HANDLE);
        RoomInfo info = roomInfo("sid-1", "demo-room", "m0", 30, 60, 2, 1,
                1_700_000_000_000L, true);
        fake.emit(connectResultEvent(
                connect.getRequestAsyncId(),
                ROOM_HANDLE_A,
                info,
                LOCAL_PARTICIPANT_HANDLE,
                List.of(new ParticipantHandles(
                        REMOTE_PARTICIPANT_HANDLE, List.of(REMOTE_PUBLICATION_HANDLE)))));

        connectFuture.get(5, TimeUnit.SECONDS);

        List<FfiRequest.MessageCase> requestCases = fake.requests.stream()
                .map(FfiRequest::getMessageCase)
                .toList();
        assertThat(requestCases).containsExactly(
                FfiRequest.MessageCase.CONNECT,
                FfiRequest.MessageCase.READY_FOR_ROOM_EVENT);
        assertThat(fake.requests.get(1).getReadyForRoomEvent().getRoomHandle())
                .isEqualTo(ROOM_HANDLE_A);

        assertThat(stateConnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(connectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(metadataLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(events).containsSubsequence(
                "state:CONNECTED", "connected", "metadata:post-ready");
        assertThat(threads).isNotEmpty().allMatch(name -> name.startsWith("livekit-ffi-app-"));
        assertThat(threads).doesNotContain("livekit-ffi-control");

        assertThat(room.isConnected()).isTrue();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.CONNECTED);
        assertThat(room.sid().get(5, TimeUnit.SECONDS)).isEqualTo("sid-1");
        assertThat(room.name()).isEqualTo("demo-room");
        assertThat(room.metadata()).isEqualTo("post-ready");
        assertThat(room.numParticipants()).isEqualTo(2);
        assertThat(room.numPublishers()).isEqualTo(1);
        assertThat(room.creationTime()).isEqualTo(Instant.ofEpochMilli(1_700_000_000_000L));
        assertThat(room.isRecording()).isTrue();
        assertThat(room.departureTimeout()).isEqualTo(Duration.ofSeconds(60));
        assertThat(room.emptyTimeout()).isEqualTo(Duration.ofSeconds(30));

        awaitCondition("initial participant and publication handles adopted", () -> {
            RemoteParticipant participant = room.remoteParticipants().get(
                    "identity-" + REMOTE_PARTICIPANT_HANDLE);
            return participant != null
                    && participant.trackPublications().containsKey(
                            "pub-sid-" + REMOTE_PUBLICATION_HANDLE)
                    && room.localParticipant().identity().equals(
                            "identity-" + LOCAL_PARTICIPANT_HANDLE);
        });

        // A TrackPublished event for an unknown participant is rejected by the
        // domain sink and its owned publication handle is dropped.
        long unclaimedPublicationHandle = 7007L;
        fake.trackHandle(unclaimedPublicationHandle);
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setTrackPublished(TrackPublished.newBuilder()
                        .setParticipantIdentity("unknown-participant")
                        .setPublication(ownedTrackPublication(unclaimedPublicationHandle))
                        .buildPartial())
                .buildPartial()));
        awaitCondition("unclaimed publication handle dropped",
                () -> !fake.liveHandles.contains(unclaimedPublicationHandle));

        room.close();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.disposeCalls).isZero();
        assertThat(runtime.state()).isEqualTo(RuntimeState.RUNNING);
    }

    @Test
    void connectFailureFailsWithConnectExceptionStaysDisconnectedAndLeaksNoHandles() {
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "bad");
        long asyncId = lastConnectAsyncId();

        fake.emit(FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .setError("invalid token")
                        .buildPartial())
                .buildPartial());

        assertThatThrownBy(() -> connectFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ConnectException.class)
                .hasMessageContaining("invalid token");
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();
        assertThat(fake.liveHandles).isEmpty();
        assertThat(room.sid()).isCompletedExceptionally();
    }

    @Test
    void cancelledConnectLateSuccessSendsReadinessDisconnectAndDropsAllHandles() {
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        assertThat(connectFuture.cancel(true)).isTrue();

        fake.trackHandle(ROOM_HANDLE_A);
        fake.trackHandle(LOCAL_PARTICIPANT_HANDLE);
        fake.trackHandle(REMOTE_PARTICIPANT_HANDLE);
        fake.trackHandle(REMOTE_PUBLICATION_HANDLE);
        RoomInfo info = roomInfo("sid-late", "late-room", "", 0, 0, 1, 1, 0L, false);
        fake.emit(connectResultEvent(
                asyncId,
                ROOM_HANDLE_A,
                info,
                LOCAL_PARTICIPANT_HANDLE,
                List.of(new ParticipantHandles(
                        REMOTE_PARTICIPANT_HANDLE, List.of(REMOTE_PUBLICATION_HANDLE)))));

        awaitCondition("readiness request sent", () -> indexOfRequest(
                FfiRequest.MessageCase.READY_FOR_ROOM_EVENT) >= 0);
        awaitCondition("disconnect request sent", () -> indexOfRequest(
                FfiRequest.MessageCase.DISCONNECT) >= 0);
        awaitCondition("all callback handles dropped", () -> fake.liveHandles.isEmpty());

        int readyIndex = indexOfRequest(FfiRequest.MessageCase.READY_FOR_ROOM_EVENT);
        int disconnectIndex = indexOfRequest(FfiRequest.MessageCase.DISCONNECT);
        assertThat(readyIndex).isGreaterThanOrEqualTo(0).isLessThan(disconnectIndex);
        FfiRequest readyRequest = fake.requests.get(readyIndex);
        assertThat(readyRequest.getReadyForRoomEvent().getRoomHandle())
                .isEqualTo(ROOM_HANDLE_A);
        DisconnectRequest disconnect = fake.requests.get(disconnectIndex).getDisconnect();
        assertThat(disconnect.getRoomHandle()).isEqualTo(ROOM_HANDLE_A);
        assertThat(disconnect.hasRequestAsyncId()).isTrue();
        assertThat(disconnect.getRequestAsyncId()).isPositive();
        assertThat(disconnect.getReason())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.CLIENT_INITIATED);

        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();
        assertThat(room.sid()).isCompletedExceptionally();
        assertThat(fake.allDrops).containsExactlyInAnyOrder(
                ROOM_HANDLE_A,
                LOCAL_PARTICIPANT_HANDLE,
                REMOTE_PARTICIPANT_HANDLE,
                REMOTE_PUBLICATION_HANDLE);
    }

    @Test
    void sidResolvesFromInitialConnectAndFromLaterRoomUpdated() throws Exception {
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        fake.trackHandle(ROOM_HANDLE_A);
        RoomInfo initial = roomInfo(null, "no-sid-yet", "", 0, 0, 1, 0, 0L, false);
        fake.emit(connectResultEvent(asyncId, ROOM_HANDLE_A, initial, nextAuxHandle(), List.of()));
        connectFuture.get(5, TimeUnit.SECONDS);
        assertThat(room.sid()).isNotDone();

        CompletableFuture<String> first = room.sid();
        CompletableFuture<String> second = room.sid();
        assertThat(first.cancel(true)).isTrue();
        assertThat(first).isCancelled();
        assertThat(second).isNotDone();

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setRoomUpdated(RoomInfo.newBuilder()
                        .setSid("sid-later")
                        .setName("no-sid-yet")
                        .setMetadata("")
                        .setLossyDcBufferedAmountLowThreshold(0L)
                        .setReliableDcBufferedAmountLowThreshold(0L)
                        .setEmptyTimeout(0)
                        .setDepartureTimeout(0)
                        .setMaxParticipants(10)
                        .setCreationTime(0L)
                        .setNumParticipants(1)
                        .setNumPublishers(0)
                        .setActiveRecording(false)
                        .buildPartial())
                .buildPartial()));

        assertThat(second.get(5, TimeUnit.SECONDS)).isEqualTo("sid-later");
        assertThat(room.sid().get(5, TimeUnit.SECONDS)).isEqualTo("sid-later");
        room.close();
    }

    @Test
    void sidFailsCleanlyWhenDisconnectedBeforeSidArrives() {
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        fake.trackHandle(ROOM_HANDLE_A);
        RoomInfo initial = roomInfo(null, "no-sid", "", 0, 0, 1, 0, 0L, false);
        fake.emit(connectResultEvent(asyncId, ROOM_HANDLE_A, initial, nextAuxHandle(), List.of()));
        awaitCondition("connected", () -> room.isConnected());
        CompletableFuture<String> sidFuture = room.sid();
        assertThat(sidFuture).isNotDone();

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.CLIENT_INITIATED)
                        .buildPartial())
                .buildPartial()));

        assertThatThrownBy(() -> sidFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class)
                .hasMessageContaining("SID");
        assertThat(room.sid()).isCompletedExceptionally();
        awaitCondition("room handle dropped", () -> fake.liveHandles.isEmpty());
    }

    @Test
    void remoteDisconnectNotifiesReasonAndCleansUp() throws Exception {
        CountDownLatch disconnectedLatch = new CountDownLatch(1);
        List<DisconnectReason> reasons = new CopyOnWriteArrayList<>();
        AtomicInteger disconnectedCount = new AtomicInteger();
        room.addListener(new RoomListener() {
            @Override
            public void onDisconnected(Room r, DisconnectReason reason) {
                reasons.add(reason);
                disconnectedCount.incrementAndGet();
                disconnectedLatch.countDown();
            }
        });
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-remote");

        AtomicBoolean resourceClosed = new AtomicBoolean();
        room.stateMachine().resources().register(() -> resourceClosed.set(true));

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.PARTICIPANT_REMOVED)
                        .buildPartial())
                .buildPartial()));

        assertThat(disconnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(reasons).containsExactly(DisconnectReason.PARTICIPANT_REMOVED);
        assertThat(disconnectedCount).hasValue(1);
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();
        assertThat(resourceClosed).isTrue();
        awaitCondition("room handle dropped", () -> fake.liveHandles.isEmpty());

        // A duplicate disconnected event after teardown is ignored. The room's
        // FFI listener was unregistered during cleanupSession, so the duplicate
        // is dropped at routeRoomEvent on the control thread. Emit a
        // handle-carrying sentinel after it; the control thread's strict FIFO
        // order guarantees the duplicate was processed before the sentinel's
        // handle is dropped. (A RoomMetadataChanged barrier cannot be used
        // here because the room listener is already unregistered.)
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.ROOM_DELETED)
                        .buildPartial())
                .buildPartial()));
        long sentinelHandle = nextAuxHandle();
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setParticipantConnected(ParticipantConnected.newBuilder()
                        .setInfo(ownedParticipant(sentinelHandle))
                        .buildPartial())
                .buildPartial()));
        awaitCondition("sentinel handle dropped after duplicate disconnect",
                () -> !fake.liveHandles.contains(sentinelHandle));
        assertThat(disconnectedCount).hasValue(1);
    }

    @Test
    void reconnectMetadataRoomUpdatedMovedTokenRefreshedAndEosLifecycle() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch stateReconnecting = new CountDownLatch(1);
        CountDownLatch reconnectingLatch = new CountDownLatch(1);
        CountDownLatch stateConnectedAgain = new CountDownLatch(1);
        CountDownLatch reconnectedLatch = new CountDownLatch(1);
        CountDownLatch metadataLatch = new CountDownLatch(1);
        CountDownLatch updatedLatch = new CountDownLatch(1);
        CountDownLatch movedLatch = new CountDownLatch(1);
        CountDownLatch tokenLatch = new CountDownLatch(1);
        CountDownLatch eosStateLatch = new CountDownLatch(1);
        room.addListener(new RoomListener() {
            @Override
            public void onConnectionStateChanged(Room r, ConnectionState state) {
                events.add("state:" + state);
                if (state == ConnectionState.RECONNECTING) {
                    stateReconnecting.countDown();
                } else if (state == ConnectionState.CONNECTED && reconnectingLatch.getCount() == 0) {
                    stateConnectedAgain.countDown();
                } else if (state == ConnectionState.DISCONNECTED) {
                    eosStateLatch.countDown();
                }
            }

            @Override
            public void onReconnecting(Room r) {
                events.add("reconnecting:" + r.connectionState());
                reconnectingLatch.countDown();
            }

            @Override
            public void onReconnected(Room r) {
                events.add("reconnected:" + r.connectionState());
                reconnectedLatch.countDown();
            }

            @Override
            public void onRoomMetadataChanged(Room r, String oldMetadata, String newMetadata) {
                events.add("metadata:" + oldMetadata + "->" + newMetadata);
                metadataLatch.countDown();
            }

            @Override
            public void onRoomUpdated(Room r) {
                events.add("roomUpdated:" + r.name());
                updatedLatch.countDown();
            }

            @Override
            public void onMoved(Room r) {
                events.add("moved:" + r.name());
                movedLatch.countDown();
            }

            @Override
            public void onTokenRefreshed(Room r) {
                events.add("token:" + r.stateAccess().token());
                tokenLatch.countDown();
            }
        });

        connectWithBasicInfo(ROOM_HANDLE_A, "sid-1");
        AtomicBoolean resourceClosed = new AtomicBoolean();
        room.stateMachine().resources().register(() -> resourceClosed.set(true));

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setConnectionStateChanged(ConnectionStateChanged.newBuilder()
                        .setState(io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionState.CONN_RECONNECTING)
                        .buildPartial())
                .buildPartial()));
        assertThat(stateReconnecting.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.RECONNECTING);

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setReconnecting(Reconnecting.getDefaultInstance())
                .buildPartial()));
        assertThat(reconnectingLatch.await(5, TimeUnit.SECONDS)).isTrue();

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setReconnected(Reconnected.getDefaultInstance())
                .buildPartial()));
        assertThat(stateConnectedAgain.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(reconnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.CONNECTED);

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setRoomMetadataChanged(RoomMetadataChanged.newBuilder()
                        .setMetadata("meta-new")
                        .buildPartial())
                .buildPartial()));
        assertThat(metadataLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.metadata()).isEqualTo("meta-new");

        RoomInfo updatedInfo = roomInfo("sid-2", "updated-room", "meta-new", 11, 22, 5, 2,
                1_700_000_001_000L, true);
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setRoomUpdated(updatedInfo)
                .buildPartial()));
        assertThat(updatedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.name()).isEqualTo("updated-room");
        assertThat(room.numParticipants()).isEqualTo(5);
        assertThat(room.numPublishers()).isEqualTo(2);
        assertThat(room.emptyTimeout()).isEqualTo(Duration.ofSeconds(11));
        assertThat(room.departureTimeout()).isEqualTo(Duration.ofSeconds(22));
        assertThat(room.isRecording()).isTrue();
        assertThat(room.sid().get(5, TimeUnit.SECONDS)).isEqualTo("sid-2");

        RoomInfo movedInfo = roomInfo("sid-3", "moved-room", "moved-meta", 0, 0, 1, 0,
                0L, false);
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setMoved(movedInfo)
                .buildPartial()));
        assertThat(movedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.name()).isEqualTo("moved-room");
        assertThat(room.metadata()).isEqualTo("moved-meta");
        assertThat(room.sid().get(5, TimeUnit.SECONDS)).isEqualTo("sid-3");

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setTokenRefreshed(TokenRefreshed.newBuilder()
                        .setToken("tok-refreshed")
                        .buildPartial())
                .buildPartial()));
        assertThat(tokenLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.stateAccess().token()).isEqualTo("tok-refreshed");

        assertThat(events).containsSubsequence(
                "state:RECONNECTING",
                "reconnecting:RECONNECTING",
                "state:CONNECTED",
                "reconnected:CONNECTED",
                "metadata:m0->meta-new",
                "roomUpdated:updated-room",
                "moved:moved-room",
                "token:tok-refreshed");

        // EOS tears down the session and releases the room handle.
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setEos(RoomEOS.getDefaultInstance())
                .buildPartial()));
        assertThat(eosStateLatch.await(5, TimeUnit.SECONDS)).isTrue();
        awaitCondition("eos cleanup", () -> resourceClosed.get() && fake.liveHandles.isEmpty());
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();

        // Listener unregistered: later events are dropped by the runtime.
        long lateHandle = 9009L;
        fake.trackHandle(lateHandle);
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setParticipantConnected(ParticipantConnected.newBuilder()
                        .setInfo(ownedParticipant(lateHandle))
                        .buildPartial())
                .buildPartial()));
        awaitCondition("late event handle dropped", () -> !fake.liveHandles.contains(lateHandle));
    }

    @Test
    void repeatedDisconnectAndCloseAreIdempotentAndDoNotDisposeRuntime() throws Exception {
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-idem");
        AtomicBoolean resourceClosed = new AtomicBoolean();
        room.stateMachine().resources().register(() -> resourceClosed.set(true));
        AtomicInteger disconnectedCount = new AtomicInteger();
        CountDownLatch disconnectedLatch = new CountDownLatch(1);
        room.onDisconnected(reason -> {
            disconnectedCount.incrementAndGet();
            disconnectedLatch.countDown();
        });

        CompletableFuture<Void> firstDisconnect = room.disconnect();
        FfiRequest disconnectRequest = lastRequestOfCase(FfiRequest.MessageCase.DISCONNECT);
        assertThat(disconnectRequest.getDisconnect().hasRequestAsyncId()).isTrue();
        long asyncId = disconnectRequest.getDisconnect().getRequestAsyncId();
        CompletableFuture<Void> secondDisconnect = room.disconnect();

        fake.emit(FfiEvent.newBuilder()
                .setDisconnect(DisconnectCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .buildPartial())
                .buildPartial());
        firstDisconnect.get(5, TimeUnit.SECONDS);
        secondDisconnect.get(5, TimeUnit.SECONDS);

        // disconnect() completes off-lane while onDisconnected is delivered on the
        // separate callbackLane. Wait for callback delivery before asserting.
        assertThat(disconnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();
        assertThat(resourceClosed).isTrue();
        assertThat(disconnectedCount).hasValue(1);
        awaitCondition("room handle dropped", () -> fake.liveHandles.isEmpty());

        room.disconnect().get(5, TimeUnit.SECONDS);

        // close() after disconnect is idempotent and leaves the runtime alive.
        room.close();
        room.close();
        // Drain the state lane so any pending cleanup tasks complete. The callback
        // lane receives no new work: disconnectedNotified suppresses redelivery.
        CountDownLatch laneDrained = new CountDownLatch(1);
        room.stateMachine().executeOnLane(laneDrained::countDown);
        assertThat(laneDrained.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(fake.disposeCalls).isZero();
        assertThat(runtime.state()).isEqualTo(RuntimeState.RUNNING);
        assertThat(disconnectedCount).hasValue(1);
        assertThat(fake.liveHandles).isEmpty();
    }

    @Test
    void closeSynchronouslyDisconnectsConnectedRoomAndReleasesResources() throws Exception {
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-close");
        AtomicBoolean resourceClosed = new AtomicBoolean();
        room.stateMachine().resources().register(() -> resourceClosed.set(true));

        room.close();
        room.close();

        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();
        assertThat(resourceClosed).isTrue();
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.disposeCalls).isZero();
        assertThat(runtime.state()).isEqualTo(RuntimeState.RUNNING);
        List<FfiRequest.MessageCase> cases = fake.requests.stream()
                .map(FfiRequest::getMessageCase)
                .toList();
        assertThat(cases).contains(FfiRequest.MessageCase.DISCONNECT);
        assertThat(fake.requests.stream()
                .filter(r -> r.getMessageCase() == FfiRequest.MessageCase.DISCONNECT))
                .hasSize(1);
    }

    @Test
    void closeOnNeverConnectedRoomIsSafeAndDoesNotDisposeRuntime() {
        room.close();
        room.close();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(fake.requests).isEmpty();
        assertThat(fake.disposeCalls).isZero();
        assertThat(runtime.state()).isEqualTo(RuntimeState.RUNNING);
    }

    @Test
    void twoRoomsShareRuntimeWithoutCrosstalk() throws Exception {
        Room roomB = new Room(runtime);
        try {
            List<String> metadataA = new CopyOnWriteArrayList<>();
            List<String> metadataB = new CopyOnWriteArrayList<>();
            CountDownLatch aLatch = new CountDownLatch(2);
            CountDownLatch bLatch = new CountDownLatch(2);
            room.onRoomMetadataChanged((oldM, newM) -> {
                metadataA.add(newM);
                aLatch.countDown();
            });
            roomB.onRoomMetadataChanged((oldM, newM) -> {
                metadataB.add(newM);
                bLatch.countDown();
            });

            CompletableFuture<Void> connectA = room.connect("ws://localhost:7880", "tok-a");
            long asyncA = lastConnectAsyncId();
            CompletableFuture<Void> connectB = roomB.connect("ws://localhost:7880", "tok-b");
            long asyncB = lastConnectAsyncId();
            assertThat(asyncA).isNotEqualTo(asyncB);

            fake.trackHandle(ROOM_HANDLE_A);
            fake.trackHandle(ROOM_HANDLE_B);
            long localParticipantA = nextAuxHandle();
            long localParticipantB = nextAuxHandle();
            fake.emit(connectResultEvent(asyncA, ROOM_HANDLE_A,
                    roomInfo("sid-a", "room-a", "", 0, 0, 1, 0, 0L, false),
                    localParticipantA, List.of()));
            fake.emit(connectResultEvent(asyncB, ROOM_HANDLE_B,
                    roomInfo("sid-b", "room-b", "", 0, 0, 1, 0, 0L, false),
                    localParticipantB, List.of()));
            connectA.get(5, TimeUnit.SECONDS);
            connectB.get(5, TimeUnit.SECONDS);

            fake.emit(roomEvent(ROOM_HANDLE_A, metadataEvent("a1")));
            fake.emit(roomEvent(ROOM_HANDLE_B, metadataEvent("b1")));
            fake.emit(roomEvent(ROOM_HANDLE_A, metadataEvent("a2")));
            assertThat(aLatch.await(5, TimeUnit.SECONDS)).isTrue();
            awaitCondition("room B metadata b1", () -> metadataB.size() == 1);
            assertThat(metadataA).containsExactly("a1", "a2");
            assertThat(metadataB).containsExactly("b1");

            CompletableFuture<Void> disconnectA = room.disconnect();
            FfiRequest disconnectRequest = lastRequestOfCase(FfiRequest.MessageCase.DISCONNECT);
            assertThat(disconnectRequest.getDisconnect().getRoomHandle())
                    .isEqualTo(ROOM_HANDLE_A);
            fake.emit(FfiEvent.newBuilder()
                    .setDisconnect(DisconnectCallback.newBuilder()
                            .setAsyncId(disconnectRequest.getDisconnect().getRequestAsyncId())
                            .buildPartial())
                    .buildPartial());
            disconnectA.get(5, TimeUnit.SECONDS);
            assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
            assertThat(roomB.connectionState()).isEqualTo(ConnectionState.CONNECTED);
            assertThat(fake.liveHandles).containsExactlyInAnyOrder(
                    ROOM_HANDLE_B, localParticipantB);
            assertThat(fake.liveHandles)
                    .doesNotContain(ROOM_HANDLE_A, localParticipantA);

            fake.emit(roomEvent(ROOM_HANDLE_B, metadataEvent("b2")));
            assertThat(bLatch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(metadataB).containsExactly("b1", "b2");
            assertThat(metadataA).containsExactly("a1", "a2");

            roomB.close();
            assertThat(fake.liveHandles).isEmpty();
            assertThat(fake.disposeCalls).isZero();
            assertThat(runtime.state()).isEqualTo(RuntimeState.RUNNING);
        } finally {
            roomB.close();
        }
    }

    @Test
    void runtimePanicDuringConnectedRoomFailsStateAndResourcesCleanly() throws Exception {
        connectWithBasicInfoWithoutSid(ROOM_HANDLE_A);
        CompletableFuture<String> sidFuture = room.sid();
        assertThat(sidFuture).isNotDone();
        AtomicBoolean resourceClosed = new AtomicBoolean();
        room.stateMachine().resources().register(() -> resourceClosed.set(true));
        CountDownLatch disconnectedLatch = new CountDownLatch(1);
        AtomicInteger disconnectedCount = new AtomicInteger();
        room.addListener(new RoomListener() {
            @Override
            public void onDisconnected(Room r, DisconnectReason reason) {
                disconnectedCount.incrementAndGet();
                disconnectedLatch.countDown();
            }
        });

        fake.emit(FfiEvent.newBuilder()
                .setPanic(Panic.newBuilder().setMessage("native boom").buildPartial())
                .buildPartial());

        assertThat(disconnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.isConnected()).isFalse();
        assertThat(resourceClosed).isTrue();
        awaitCondition("room handle dropped after panic", () -> fake.liveHandles.isEmpty());
        assertThatThrownBy(() -> sidFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class);
        assertThat(disconnectedCount).hasValue(1);
        assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);

        runtime.shutdown();
        assertThat(fake.disposeCalls).isEqualTo(1);
        assertThat(runtime.state()).isEqualTo(RuntimeState.FAILED);
    }

    @Test
    void listenerExceptionsAreIsolatedAndCallbacksPreserveOrderOffControlThread()
            throws Exception {
        List<String> recorded = new CopyOnWriteArrayList<>();
        List<String> threads = new CopyOnWriteArrayList<>();
        CountDownLatch connectedLatch = new CountDownLatch(1);
        CountDownLatch disconnectedLatch = new CountDownLatch(1);
        RoomListener throwing = new RoomListener() {
            @Override
            public void onConnected(Room r) {
                throw new IllegalStateException("connected boom");
            }

            @Override
            public void onDisconnected(Room r, DisconnectReason reason) {
                throw new IllegalStateException("disconnected boom");
            }

            @Override
            public void onReconnecting(Room r) {
                throw new IllegalStateException("reconnecting boom");
            }

            @Override
            public void onReconnected(Room r) {
                throw new IllegalStateException("reconnected boom");
            }

            @Override
            public void onConnectionStateChanged(Room r, ConnectionState state) {
                throw new IllegalStateException("state boom");
            }

            @Override
            public void onRoomUpdated(Room r) {
                throw new IllegalStateException("updated boom");
            }

            @Override
            public void onRoomMetadataChanged(Room r, String oldM, String newM) {
                throw new IllegalStateException("metadata boom");
            }

            @Override
            public void onMoved(Room r) {
                throw new IllegalStateException("moved boom");
            }

            @Override
            public void onTokenRefreshed(Room r) {
                throw new IllegalStateException("token boom");
            }
        };
        RoomListener recording = new RoomListener() {
            @Override
            public void onConnected(Room r) {
                record("connected");
                connectedLatch.countDown();
            }

            @Override
            public void onDisconnected(Room r, DisconnectReason reason) {
                record("disconnected:" + reason);
                disconnectedLatch.countDown();
            }

            @Override
            public void onReconnecting(Room r) {
                record("reconnecting");
            }

            @Override
            public void onReconnected(Room r) {
                record("reconnected");
            }

            @Override
            public void onConnectionStateChanged(Room r, ConnectionState state) {
                record("state:" + state);
            }

            @Override
            public void onRoomUpdated(Room r) {
                record("roomUpdated");
            }

            @Override
            public void onRoomMetadataChanged(Room r, String oldM, String newM) {
                record("metadata:" + oldM + "->" + newM);
            }

            @Override
            public void onMoved(Room r) {
                record("moved");
            }

            @Override
            public void onTokenRefreshed(Room r) {
                record("token");
            }

            private void record(String event) {
                recorded.add(event);
                threads.add(Thread.currentThread().getName());
            }
        };
        room.addListener(throwing);
        room.addListener(recording);

        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        fake.trackHandle(ROOM_HANDLE_A);
        fake.emit(connectResultEvent(asyncId, ROOM_HANDLE_A,
                roomInfo("sid-1", "room", "m0", 0, 0, 1, 0, 0L, false), nextAuxHandle(), List.of()));
        connectFuture.get(5, TimeUnit.SECONDS);
        assertThat(connectedLatch.await(5, TimeUnit.SECONDS)).isTrue();

        fake.emit(roomEvent(ROOM_HANDLE_A, metadataEvent("m1")));
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setReconnecting(Reconnecting.getDefaultInstance()).buildPartial()));
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setReconnected(Reconnected.getDefaultInstance()).buildPartial()));
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setRoomUpdated(roomInfo("sid-1", "updated", "m1", 0, 0, 1, 0, 0L, false))
                .buildPartial()));
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setMoved(roomInfo("sid-1", "moved", "m1", 0, 0, 1, 0, 0L, false))
                .buildPartial()));
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setTokenRefreshed(TokenRefreshed.newBuilder().setToken("tok-2").buildPartial())
                .buildPartial()));
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.CLIENT_INITIATED)
                        .buildPartial())
                .buildPartial()));

        assertThat(disconnectedLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(recorded).containsExactly(
                "state:CONNECTED",
                "connected",
                "metadata:m0->m1",
                "state:RECONNECTING",
                "reconnecting",
                "state:CONNECTED",
                "reconnected",
                "roomUpdated",
                "moved",
                "token",
                "state:DISCONNECTED",
                "disconnected:CLIENT_INITIATED");
        assertThat(threads).isNotEmpty().allMatch(name -> name.startsWith("livekit-ffi-app-"));
        assertThat(threads).doesNotContain("livekit-ffi-control");
        awaitCondition("room handle dropped", () -> fake.liveHandles.isEmpty());
    }

    @Test
    void runtimeShutdownHookDisconnectsActiveRoomBeforeDispose() throws Exception {
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-shutdown");
        assertThat(fake.liveHandles).contains(ROOM_HANDLE_A).hasSize(2);

        runtime.shutdown();

        assertThat(fake.disposeCalls).isEqualTo(1);
        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
        assertThat(fake.lifecycleLog).contains("request:DISCONNECT", "dispose");
        int disconnectLog = fake.lifecycleLog.indexOf("request:DISCONNECT");
        int disposeLog = fake.lifecycleLog.indexOf("dispose");
        assertThat(disconnectLog).isGreaterThanOrEqualTo(0).isLessThan(disposeLog);
        FfiRequest disconnectRequest = fake.requests.stream()
                .filter(r -> r.getMessageCase() == FfiRequest.MessageCase.DISCONNECT)
                .findFirst()
                .orElseThrow();
        assertThat(disconnectRequest.getDisconnect().getRoomHandle()).isEqualTo(ROOM_HANDLE_A);
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(fake.liveHandles).isEmpty();
    }

    @Test
    void simulateScenarioSendsRequestAndRequiresConnectedRoom() throws Exception {
        assertThatThrownBy(() -> room.simulateScenario(SimulateScenarioKind.FULL_RECONNECT))
                .isInstanceOf(LiveKitException.class);
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-sim");
        room.simulateScenario(SimulateScenarioKind.FULL_RECONNECT);
        List<FfiRequest> simulateRequests = fake.requests.stream()
                .filter(r -> r.getMessageCase() == FfiRequest.MessageCase.SIMULATE_SCENARIO)
                .toList();
        assertThat(simulateRequests).hasSize(1);
        SimulateScenarioRequest request = simulateRequests.get(0).getSimulateScenario();
        assertThat(request.getRoomHandle()).isEqualTo(ROOM_HANDLE_A);
        assertThat(request.getScenario())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_FULL_RECONNECT);
        assertThat(request.hasRequestAsyncId()).isTrue();
        fake.emit(FfiEvent.newBuilder()
                .setSimulateScenario(SimulateScenarioCallback.newBuilder()
                        .setAsyncId(request.getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
        room.close();
        assertThatThrownBy(() -> room.simulateScenario(SimulateScenarioKind.FULL_RECONNECT))
                .isInstanceOf(LiveKitException.class);
    }

    @Test
    void extensionSinkClaimsOwnershipOfUnclaimedEventsAndSessionCleanupIsIdempotent()
            throws Exception {
        List<FfiHandle> owned = new CopyOnWriteArrayList<>();
        AtomicBoolean sessionClosed = new AtomicBoolean();
        AutoCloseable registration = room.eventRouter().register(new RoomEventSink() {
            @Override
            public boolean onTrackPublished(RoomStateAccess state, TrackPublished event) {
                if (!"ext-participant".equals(event.getParticipantIdentity())) {
                    return false;
                }
                owned.add(state.runtime().adoptHandle(
                        event.getPublication().getHandle().getId()));
                return true;
            }

            @Override
            public void onSessionClosed(RoomStateAccess state, DisconnectReason reason) {
                sessionClosed.set(true);
                for (FfiHandle handle : owned) {
                    handle.close();
                }
                owned.clear();
            }
        });

        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        fake.trackHandle(ROOM_HANDLE_A);
        fake.trackHandle(LOCAL_PARTICIPANT_HANDLE);
        fake.trackHandle(REMOTE_PARTICIPANT_HANDLE);
        fake.trackHandle(REMOTE_PUBLICATION_HANDLE);
        fake.emit(connectResultEvent(asyncId, ROOM_HANDLE_A,
                roomInfo("sid-1", "room", "", 0, 0, 1, 0, 0L, false),
                LOCAL_PARTICIPANT_HANDLE,
                List.of(new ParticipantHandles(
                        REMOTE_PARTICIPANT_HANDLE, List.of(REMOTE_PUBLICATION_HANDLE)))));
        connectFuture.get(5, TimeUnit.SECONDS);
        assertThat(owned).isEmpty();
        assertThat(fake.liveHandles).containsExactlyInAnyOrder(
                ROOM_HANDLE_A,
                LOCAL_PARTICIPANT_HANDLE,
                REMOTE_PARTICIPANT_HANDLE,
                REMOTE_PUBLICATION_HANDLE);

        // Domain rejects unknown participants, so a later extension sink can claim
        // the owned publication handle.
        long extensionHandle = 5005L;
        fake.trackHandle(extensionHandle);
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setTrackPublished(TrackPublished.newBuilder()
                        .setParticipantIdentity("ext-participant")
                        .setPublication(ownedTrackPublication(extensionHandle))
                        .buildPartial())
                .buildPartial()));
        awaitCondition("extension sink adopted publication handle", () -> owned.size() == 1);

        // Built-in domain still owns normal participant/track events.
        long participantHandle = 5006L;
        OwnedParticipant participant = ownedParticipant(participantHandle);
        fake.trackHandle(participantHandle);
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setParticipantConnected(ParticipantConnected.newBuilder()
                        .setInfo(participant)
                        .buildPartial())
                .buildPartial()));
        awaitCondition("domain adopted participant",
                () -> room.remoteParticipants().containsKey(participant.getInfo().getIdentity()));
        assertThat(owned).hasSize(1);

        room.close();
        assertThat(sessionClosed).isTrue();
        assertThat(owned).isEmpty();
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.disposeCalls).isZero();
        registration.close();
    }

    @Test
    void onConnectedCanBlockOnSidJoinWithoutDeadlockingRoomUpdated() throws Exception {
        CompletableFuture<String> sidFromListener = new CompletableFuture<>();
        CountDownLatch listenerDone = new CountDownLatch(1);
        room.addListener(new RoomListener() {
            @Override
            public void onConnected(Room r) {
                try {
                    sidFromListener.complete(r.sid().get(5, TimeUnit.SECONDS));
                } catch (Throwable t) {
                    sidFromListener.completeExceptionally(t);
                } finally {
                    listenerDone.countDown();
                }
            }
        });
        fake.trackHandle(ROOM_HANDLE_A);
        CompletableFuture<Void> connect = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        fake.emit(connectResultEvent(
                asyncId,
                ROOM_HANDLE_A,
                roomInfo(null, "no-sid", "m0", 0, 0, 1, 0, 0L, false),
                nextAuxHandle(),
                List.of()));
        connect.get(5, TimeUnit.SECONDS);
        assertThat(sidFromListener).isNotDone();
        assertThat(listenerDone.getCount()).isEqualTo(1);

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setRoomUpdated(roomInfo("sid-late", "no-sid", "m0", 0, 0, 1, 0, 0L, false))
                .buildPartial()));
        assertThat(sidFromListener.get(5, TimeUnit.SECONDS)).isEqualTo("sid-late");
        assertThat(listenerDone.await(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void connectThenRunJoiningDisconnectDoesNotDeadlockApplicationExecutor() throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch joined = new CountDownLatch(1);
        CompletableFuture<Void> chained = room.connect("ws://localhost:7880", "tok")
                .thenRun(() -> {
                    try {
                        room.disconnect().join();
                        joined.countDown();
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
        long asyncId = lastConnectAsyncId();
        fake.trackHandle(ROOM_HANDLE_A);
        fake.emit(connectResultEvent(
                asyncId,
                ROOM_HANDLE_A,
                roomInfo("sid-chain", "chain", "m0", 0, 0, 1, 0, 0L, false),
                nextAuxHandle(),
                List.of()));
        awaitCondition("disconnect requested from connect continuation",
                () -> indexOfRequest(FfiRequest.MessageCase.DISCONNECT) >= 0);
        long disconnectId = lastRequestOfCase(FfiRequest.MessageCase.DISCONNECT)
                .getDisconnect().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setDisconnect(DisconnectCallback.newBuilder()
                        .setAsyncId(disconnectId)
                        .buildPartial())
                .buildPartial());
        chained.get(5, TimeUnit.SECONDS);
        assertThat(joined.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(failure.get()).isNull();
        awaitCondition("disconnected", () -> !room.isConnected());
    }

    @Test
    void roomReuseIsolatesGenerationSidStaleObjectsAndDelayedDisconnect() throws Exception {
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-session-1");
        CompletableFuture<String> s1Sid = room.sid();
        assertThat(s1Sid.get(5, TimeUnit.SECONDS)).isEqualTo("sid-session-1");
        LocalParticipant staleLocal = room.localParticipant();
        E2EEManager oldManager = new E2EEManager(room, E2EEOptions.defaults());
        KeyProvider oldProvider = oldManager.keyProvider();
        assertThat(oldManager.isEnabled()).isTrue();

        CompletableFuture<Void> oldDisconnect = room.disconnect();
        long oldDisconnectId = lastRequestOfCase(FfiRequest.MessageCase.DISCONNECT)
                .getDisconnect().getRequestAsyncId();
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                                .CLIENT_INITIATED)
                        .buildPartial())
                .buildPartial()));
        oldDisconnect.get(5, TimeUnit.SECONDS);
        awaitCondition("session 1 cleanup",
                () -> !room.isConnected() && !fake.liveHandles.contains(ROOM_HANDLE_A));

        fake.trackHandle(ROOM_HANDLE_B);
        long localHandle2 = nextAuxHandle();
        CompletableFuture<Void> secondConnect = room.connect("ws://localhost:7880", "tok2");
        long secondAsyncId = lastConnectAsyncId();
        CompletableFuture<String> s2Sid = room.sid();
        assertThat(s2Sid).isNotDone();
        assertThat(s1Sid.get(5, TimeUnit.SECONDS)).isEqualTo("sid-session-1");
        assertThat(room.name()).isEqualTo("");
        fake.emit(connectResultEvent(
                secondAsyncId,
                ROOM_HANDLE_B,
                roomInfo("sid-session-2", "session-2", "m0", 0, 0, 1, 0, 0L, false),
                localHandle2,
                List.of()));
        secondConnect.get(5, TimeUnit.SECONDS);
        assertThat(s2Sid.get(5, TimeUnit.SECONDS)).isEqualTo("sid-session-2");
        assertThat(room.sid().get(5, TimeUnit.SECONDS)).isEqualTo("sid-session-2");

        assertThatThrownBy(() -> staleLocal.setMetadata("stale"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> oldProvider.setSharedKey(new byte[] {1, 2, 3}, 0))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(oldManager::isEnabled)
                .isInstanceOf(IllegalStateException.class);

        CompletableFuture<Void> newDisconnect = room.disconnect();
        long newDisconnectId = lastRequestOfCase(FfiRequest.MessageCase.DISCONNECT)
                .getDisconnect().getRequestAsyncId();
        assertThat(newDisconnectId).isNotEqualTo(oldDisconnectId);
        fake.emit(FfiEvent.newBuilder()
                .setDisconnect(DisconnectCallback.newBuilder()
                        .setAsyncId(oldDisconnectId)
                        .buildPartial())
                .buildPartial());
        fake.emit(roomEvent(ROOM_HANDLE_B, metadataEvent("after-stale-disconnect")));
        awaitCondition("stale disconnect callback processed on state lane",
                () -> "after-stale-disconnect".equals(room.metadata()));
        assertThat(newDisconnect).isNotDone();
        assertThat(room.isConnected()).isTrue();

        fake.emit(FfiEvent.newBuilder()
                .setDisconnect(DisconnectCallback.newBuilder()
                        .setAsyncId(newDisconnectId)
                        .buildPartial())
                .buildPartial());
        newDisconnect.get(5, TimeUnit.SECONDS);
        awaitCondition("session 2 disconnected", () -> !room.isConnected());
    }

    @Test
    void shutdownFromRoomListenerDisconnectedCompletesAndDisposesOnce() throws Exception {
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-listener-shutdown");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);
        room.onDisconnected(reason -> {
            entered.countDown();
            runtime.shutdown();
            returned.countDown();
        });

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto
                                .DisconnectReason.CLIENT_INITIATED)
                        .buildPartial())
                .buildPartial()));
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(returned.await(5, TimeUnit.SECONDS)).isTrue();
        awaitCondition("runtime closed after onDisconnected shutdown",
                () -> runtime.state() == RuntimeState.CLOSED);
        assertThat(fake.disposeCalls).isEqualTo(1);
    }

    @Test
    void timedOutConnectLateSuccessSendsReadinessDisconnectWithJavaAsyncIdAndNoLeak()
            throws Exception {
        CompletableFuture<Void> future = room.connect("ws://localhost:7880", "tok")
                .orTimeout(10, TimeUnit.MILLISECONDS);
        long asyncId = lastConnectAsyncId();
        assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TimeoutException.class);

        fake.trackHandle(ROOM_HANDLE_A);
        fake.trackHandle(LOCAL_PARTICIPANT_HANDLE);
        RoomInfo info = roomInfo("sid-timeout", "timeout-room", "", 0, 0, 1, 1, 0L, false);
        fake.emit(connectResultEvent(asyncId, ROOM_HANDLE_A, info, LOCAL_PARTICIPANT_HANDLE,
                List.of()));

        awaitCondition("readiness request sent after timed-out connect",
                () -> indexOfRequest(FfiRequest.MessageCase.READY_FOR_ROOM_EVENT) >= 0);
        awaitCondition("compensating disconnect sent after timed-out connect",
                () -> indexOfRequest(FfiRequest.MessageCase.DISCONNECT) >= 0);
        awaitCondition("all timed-out connect handles dropped", () -> fake.liveHandles.isEmpty());
        DisconnectRequest disconnect = lastRequestOfCase(FfiRequest.MessageCase.DISCONNECT)
                .getDisconnect();
        assertThat(disconnect.getRoomHandle()).isEqualTo(ROOM_HANDLE_A);
        assertThat(disconnect.getReason())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason
                        .CLIENT_INITIATED);
        assertThat(disconnect.hasRequestAsyncId()).isTrue();
        assertThat(disconnect.getRequestAsyncId()).isPositive().isNotEqualTo(asyncId);
        assertThat(room.isConnected()).isFalse();
        assertThat(room.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(room.sid()).isCompletedExceptionally();
    }

    @Test
    void runtimeShutdownTearsDownRoomOnStateLaneBeforeDispose() throws Exception {
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-ordered-shutdown");
        CountDownLatch laneEntered = new CountDownLatch(1);
        CountDownLatch releaseLane = new CountDownLatch(1);
        List<String> order = new CopyOnWriteArrayList<>();
        room.stateMachine().executeOnLane(() -> {
            laneEntered.countDown();
            try {
                if (!releaseLane.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("lane release timed out");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            order.add("state-lane-task");
        });
        assertThat(laneEntered.await(5, TimeUnit.SECONDS)).isTrue();

        Thread shutdown = new Thread(runtime::shutdown, "test-runtime-shutdown");
        shutdown.start();
        awaitCondition("runtime entering CLOSING",
                () -> runtime.state() == RuntimeState.CLOSING);
        Thread.sleep(150);
        // Teardown must wait behind the queued state-lane task instead of
        // mutating domain maps / handles from the lifecycle thread.
        assertThat(fake.disposeCalls).isZero();
        assertThat(fake.liveHandles).contains(ROOM_HANDLE_A);
        assertThat(indexOfRequest(FfiRequest.MessageCase.DISCONNECT)).isEqualTo(-1);

        releaseLane.countDown();
        shutdown.join(5000);
        assertThat(shutdown.isAlive()).isFalse();
        awaitCondition("ordered shutdown complete",
                () -> runtime.state() == RuntimeState.CLOSED);
        assertThat(order).containsExactly("state-lane-task");
        assertThat(fake.disposeCalls).isEqualTo(1);
        assertThat(fake.liveHandles).isEmpty();
        DisconnectRequest disconnect = lastRequestOfCase(FfiRequest.MessageCase.DISCONNECT)
                .getDisconnect();
        assertThat(disconnect.getRoomHandle()).isEqualTo(ROOM_HANDLE_A);
        assertThat(disconnect.hasRequestAsyncId()).isTrue();
        assertThat(disconnect.getRequestAsyncId()).isPositive();
    }

    @Test
    void firstSidOutcomeIsClaimedBeforeLaterDisconnectCanOvertakeOffLaneDelivery()
            throws Exception {
        connectWithBasicInfoWithoutSid(ROOM_HANDLE_A);
        CompletableFuture<String> sidFuture = room.sid();
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setRoomSidChanged(RoomSidChanged.newBuilder()
                        .setSid("sid-claimed-first")
                        .buildPartial())
                .buildPartial()));
        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto
                                .DisconnectReason.CLIENT_INITIATED)
                        .buildPartial())
                .buildPartial()));
        assertThat(sidFuture.get(5, TimeUnit.SECONDS)).isEqualTo("sid-claimed-first");
        awaitCondition("room handle dropped after claim test", () -> fake.liveHandles.isEmpty());
    }

    @Test
    void staleSessionKeyProviderAndLocalParticipantCannotTouchReconnectedSession()
            throws Exception {
        connectWithBasicInfo(ROOM_HANDLE_A, "sid-stale-a");
        LocalParticipant staleLocal = room.localParticipant();
        E2EEManager oldManager = new E2EEManager(room, E2EEOptions.defaults());
        KeyProvider staleKeys = oldManager.keyProvider();

        fake.emit(roomEvent(ROOM_HANDLE_A, RoomEvent.newBuilder()
                .setDisconnected(Disconnected.newBuilder()
                        .setReason(io.github.kongweiguang.livekit.rtc.internal.proto
                                .DisconnectReason.CLIENT_INITIATED)
                        .buildPartial())
                .buildPartial()));
        awaitCondition("session A cleanup",
                () -> !room.isConnected() && !fake.liveHandles.contains(ROOM_HANDLE_A));

        connectWithBasicInfo(ROOM_HANDLE_B, "sid-reconnected-b");
        LocalParticipant freshLocal = room.localParticipant();
        assertThat(freshLocal).isNotSameAs(staleLocal);
        int requestsBefore = fake.requests.size();
        CountDownLatch start = new CountDownLatch(1);
        CompletableFuture<Void> staleKeyAttempt = CompletableFuture.runAsync(() -> {
            try {
                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("barrier timed out");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            assertThatThrownBy(() -> staleKeys.setSharedKey(new byte[] {1, 2, 3}, 0))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(oldManager::frameCryptors)
                    .isInstanceOf(IllegalStateException.class);
        });
        CompletableFuture<Void> staleLocalAttempt = CompletableFuture.runAsync(() -> {
            try {
                if (!start.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("barrier timed out");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            assertThatThrownBy(() -> {
                CompletableFuture<Void> result = staleLocal.setName("stale-session-a");
                result.get(5, TimeUnit.SECONDS);
            }).isInstanceOfAny(IllegalStateException.class, ExecutionException.class);
        });
        start.countDown();
        CompletableFuture.allOf(staleKeyAttempt, staleLocalAttempt).get(10, TimeUnit.SECONDS);
        CountDownLatch barrier = new CountDownLatch(1);
        room.stateMachine().executeOnLane(barrier::countDown);
        assertThat(barrier.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(fake.requests).hasSize(requestsBefore);
        assertThat(room.connectionState()).isEqualTo(ConnectionState.CONNECTED);
        assertThat(room.localParticipant()).isSameAs(freshLocal);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private long connectWithBasicInfo(long roomHandle, String sid) throws Exception {
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        fake.trackHandle(roomHandle);
        RoomInfo info = roomInfo(sid, "basic-room", "m0", 0, 0, 1, 0, 0L, false);
        fake.emit(connectResultEvent(asyncId, roomHandle, info, nextAuxHandle(), List.of()));
        connectFuture.get(5, TimeUnit.SECONDS);
        return asyncId;
    }

    private void connectWithBasicInfoWithoutSid(long roomHandle) {
        CompletableFuture<Void> connectFuture = room.connect("ws://localhost:7880", "tok");
        long asyncId = lastConnectAsyncId();
        fake.trackHandle(roomHandle);
        RoomInfo info = roomInfo(null, "basic-room", "m0", 0, 0, 1, 0, 0L, false);
        fake.emit(connectResultEvent(asyncId, roomHandle, info, nextAuxHandle(), List.of()));
        awaitCondition("connected", () -> room.isConnected());
    }

    private long nextAuxHandle() {
        long handle = handleSequence.incrementAndGet();
        fake.trackHandle(handle);
        return handle;
    }

    private long lastConnectAsyncId() {
        return lastRequestOfCase(FfiRequest.MessageCase.CONNECT)
                .getConnect()
                .getRequestAsyncId();
    }

    private FfiRequest lastRequestOfCase(FfiRequest.MessageCase messageCase) {
        for (int i = fake.requests.size() - 1; i >= 0; i--) {
            FfiRequest request = fake.requests.get(i);
            if (request.getMessageCase() == messageCase) {
                return request;
            }
        }
        throw new AssertionError("No request of case " + messageCase
                + " in " + fake.requests.stream().map(FfiRequest::getMessageCase).toList());
    }

    private int indexOfRequest(FfiRequest.MessageCase messageCase) {
        for (int i = 0; i < fake.requests.size(); i++) {
            if (fake.requests.get(i).getMessageCase() == messageCase) {
                return i;
            }
        }
        return -1;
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

    private static FfiEvent roomEvent(long roomHandle, RoomEvent roomEvent) {
        return FfiEvent.newBuilder()
                .setRoomEvent(RoomEvent.newBuilder(roomEvent)
                        .setRoomHandle(roomHandle)
                        .buildPartial())
                .buildPartial();
    }

    private static RoomEvent metadataEvent(String metadata) {
        return RoomEvent.newBuilder()
                .setRoomMetadataChanged(RoomMetadataChanged.newBuilder()
                        .setMetadata(metadata)
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent connectResultEvent(
            long asyncId,
            long roomHandleId,
            RoomInfo info,
            long localParticipantHandleId,
            List<ParticipantHandles> participants) {
        ConnectCallback.Result.Builder result = ConnectCallback.Result.newBuilder()
                .setRoom(OwnedRoom.newBuilder()
                        .setHandle(ownedHandle(roomHandleId))
                        .setInfo(info)
                        .buildPartial());
        if (localParticipantHandleId != 0L) {
            result.setLocalParticipant(ownedParticipant(localParticipantHandleId));
        }
        for (ParticipantHandles participant : participants) {
            ConnectCallback.ParticipantWithTracks.Builder builder =
                    ConnectCallback.ParticipantWithTracks.newBuilder()
                            .setParticipant(ownedParticipant(participant.participantHandle()));
            for (long publicationHandle : participant.publicationHandles()) {
                builder.addPublications(ownedTrackPublication(publicationHandle));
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

    private static FfiOwnedHandle ownedHandle(long id) {
        return FfiOwnedHandle.newBuilder().setId(id).buildPartial();
    }

    private static OwnedTrackPublication ownedTrackPublication(long handleId) {
        return OwnedTrackPublication.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(TrackPublicationInfo.newBuilder()
                        .setSid("pub-sid-" + handleId)
                        .setName("pub-name")
                        .setKind(TrackKind.KIND_AUDIO)
                        .setSource(TrackSource.SOURCE_MICROPHONE)
                        .setSimulcasted(false)
                        .setWidth(0)
                        .setHeight(0)
                        .setMimeType("audio/opus")
                        .setMuted(false)
                        .setRemote(true)
                        .setEncryptionType(io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType.NONE)
                        .buildPartial())
                .buildPartial();
    }

    private static OwnedTrack ownedTrack(long handleId) {
        return OwnedTrack.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(TrackInfo.newBuilder()
                        .setSid("track-sid-" + handleId)
                        .setName("track-name")
                        .setKind(TrackKind.KIND_AUDIO)
                        .setStreamState(StreamState.STATE_ACTIVE)
                        .setMuted(false)
                        .setRemote(true)
                        .buildPartial())
                .buildPartial();
    }

    private static OwnedParticipant ownedParticipant(long handleId) {
        return OwnedParticipant.newBuilder()
                .setHandle(ownedHandle(handleId))
                .setInfo(ParticipantInfo.newBuilder()
                        .setSid("p-sid-" + handleId)
                        .setName("p-name")
                        .setIdentity("identity-" + handleId)
                        .setState(ParticipantState.PARTICIPANT_STATE_JOINED)
                        .setMetadata("")
                        .setKind(ParticipantKind.PARTICIPANT_KIND_STANDARD)
                        .setDisconnectReason(
                                io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.UNKNOWN_REASON)
                        .setJoinedAt(0L)
                        .setClientProtocol(1)
                        .buildPartial())
                .buildPartial();
    }

    private static RoomInfo roomInfo(
            String sid,
            String name,
            String metadata,
            int emptyTimeout,
            int departureTimeout,
            int numParticipants,
            int numPublishers,
            long creationTimeMs,
            boolean recording) {
        RoomInfo.Builder builder = RoomInfo.newBuilder()
                .setName(name)
                .setMetadata(metadata)
                .setLossyDcBufferedAmountLowThreshold(0L)
                .setReliableDcBufferedAmountLowThreshold(0L)
                .setEmptyTimeout(emptyTimeout)
                .setDepartureTimeout(departureTimeout)
                .setMaxParticipants(100)
                .setCreationTime(creationTimeMs)
                .setNumParticipants(numParticipants)
                .setNumPublishers(numPublishers)
                .setActiveRecording(recording);
        if (sid != null) {
            builder.setSid(sid);
        }
        return builder.buildPartial();
    }

    private record ParticipantHandles(long participantHandle, List<Long> publicationHandles) {
    }

    private static final class FakeFfiTransport implements FfiTransport {

        private volatile Consumer<byte[]> callback;
        private final List<FfiRequest> requests = new CopyOnWriteArrayList<>();
        private final List<String> lifecycleLog = new CopyOnWriteArrayList<>();
        private final BlockingQueue<Long> drops = new LinkedBlockingQueue<>();
        private final List<Long> allDrops = new CopyOnWriteArrayList<>();
        private final List<Long> dropsAfterDispose = new CopyOnWriteArrayList<>();
        private final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();
        private volatile Consumer<FfiRequest> requestHook;
        private volatile boolean disposed;
        private int disposeCalls;

        private void trackHandle(long handleId) {
            liveHandles.add(handleId);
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
            FfiRequest request = parseRequest(requestBytes);
            requests.add(request);
            lifecycleLog.add("request:" + request.getMessageCase());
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
                        .setDisconnect(io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse
                                .newBuilder()
                                .setAsyncId(request.getDisconnect().hasRequestAsyncId()
                                        ? request.getDisconnect().getRequestAsyncId()
                                        : 0L)
                                .buildPartial())
                        .buildPartial();
                case READY_FOR_ROOM_EVENT -> FfiResponse.newBuilder()
                        .setReadyForRoomEvent(ReadyForRoomEventResponse.getDefaultInstance())
                        .buildPartial();
                case SIMULATE_SCENARIO -> FfiResponse.newBuilder()
                        .setSimulateScenario(SimulateScenarioResponse.newBuilder()
                                .setAsyncId(request.getSimulateScenario().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                default -> FfiResponse.getDefaultInstance();
            };
            return response.toByteArray();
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
            if (removed) {
                drops.add(handleId);
            }
            return removed;
        }

        @Override
        public void dispose() {
            disposeCalls++;
            disposed = true;
            lifecycleLog.add("dispose");
        }

        private static FfiRequest parseRequest(byte[] bytes) {
            try {
                return FfiRequest.parseFrom(bytes);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("failed to parse request", e);
            }
        }
    }
}
