/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEManager;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType;
import io.github.kongweiguang.livekit.rtc.e2ee.FrameCryptor;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyDerivationFunction;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProvider;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProviderOptions;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeManagerGetFrameCryptorsResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeStateChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetKeyResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetSharedKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetSharedKeyResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantEncryptionStatusChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState;
import io.github.kongweiguang.livekit.rtc.internal.proto.RatchetKeyResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RatchetSharedKeyResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetSharedKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetSharedKeyResponse;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandleRegistry;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class E2EETest {

    private static final long ROOM_HANDLE = 5100L;
    private static final long LOCAL_HANDLE = 5101L;

    private Phase5TestSupport.FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;

    @BeforeEach
    void setUp() {
        fake = new Phase5TestSupport.FakeFfiTransport();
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
        assertThat(fake.unexpectedDrops).as("unexpected handle drops").isEmpty();
    }

    @Test
    void roomOptionsE2eeSerializationPreservesAllProviderOptions() throws Exception {
        byte[] sharedKey = "shared-secret-key".getBytes(StandardCharsets.UTF_8);
        byte[] salt = "salt-bytes".getBytes(StandardCharsets.UTF_8);
        E2EEOptions encryption = new E2EEOptions(
                EncryptionType.CUSTOM,
                KeyProviderOptions.builder()
                        .sharedKey(sharedKey)
                        .ratchetSalt(salt)
                        .ratchetWindowSize(8)
                        .failureTolerance(3)
                        .keyRingSize(12)
                        .keyDerivationFunction(KeyDerivationFunction.HKDF)
                        .build());
        RoomOptions options = RoomOptions.builder().encryption(encryption).build();
        assertThat(options.encryption()).isEqualTo(encryption);

        connectWithOptions(options);

        ConnectRequest connect = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.CONNECT).getConnect();
        assertThat(connect.getOptions().hasEncryption()).isTrue();
        var proto = connect.getOptions().getEncryption();
        assertThat(proto.getEncryptionType())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto
                        .EncryptionType.CUSTOM);
        var kp = proto.getKeyProviderOptions();
        assertThat(kp.getSharedKey().toByteArray()).isEqualTo(sharedKey);
        assertThat(kp.getRatchetSalt().toByteArray()).isEqualTo(salt);
        assertThat(kp.getRatchetWindowSize()).isEqualTo(8);
        assertThat(kp.getFailureTolerance()).isEqualTo(3);
        assertThat(kp.getKeyRingSize()).isEqualTo(12);
        assertThat(kp.getKeyDerivationFunction())
                .isEqualTo(io.github.kongweiguang.livekit.rtc.internal.proto
                        .KeyDerivationFunction.HKDF);

    }

    @Test
    void keyProviderSetExportRatchetAndRejectsMissingKeyFields() throws Exception {
        byte[] initialKey = "initial-key".getBytes(StandardCharsets.UTF_8);
        E2EEOptions encryption = new E2EEOptions(
                EncryptionType.GCM,
                KeyProviderOptions.builder().sharedKey(initialKey).build());
        connectWithOptions(RoomOptions.builder().encryption(encryption).build());

        KeyProvider keyProvider = room.e2eeManager().keyProvider();
        assertThat(keyProvider).isNotNull();

        fake.responder = request -> {
            if (request.getMessageCase() != FfiRequest.MessageCase.E2EE) {
                return Phase5TestSupport.FakeFfiTransport.defaultResponse(request);
            }
            E2eeRequest e2ee = request.getE2Ee();
            E2eeResponse response = switch (e2ee.getMessageCase()) {
                case GET_SHARED_KEY -> E2eeResponse.newBuilder()
                        .setGetSharedKey(GetSharedKeyResponse.newBuilder()
                                .setKey(ByteString.copyFromUtf8(
                                        "exported-" + e2ee.getGetSharedKey().getKeyIndex())))
                        .buildPartial();
                case RATCHET_SHARED_KEY -> E2eeResponse.newBuilder()
                        .setRatchetSharedKey(RatchetSharedKeyResponse.newBuilder()
                                .setNewKey(ByteString.copyFromUtf8("ratcheted-shared")))
                        .buildPartial();
                case GET_KEY -> E2eeResponse.newBuilder()
                        .setGetKey(GetKeyResponse.newBuilder()
                                .setKey(ByteString.copyFromUtf8(
                                        "exported-" + e2ee.getGetKey().getParticipantIdentity())))
                        .buildPartial();
                case RATCHET_KEY -> E2eeResponse.newBuilder()
                        .setRatchetKey(RatchetKeyResponse.newBuilder()
                                .setNewKey(ByteString.copyFromUtf8("ratcheted-key")))
                        .buildPartial();
                case SET_SHARED_KEY -> E2eeResponse.newBuilder()
                        .setSetSharedKey(SetSharedKeyResponse.getDefaultInstance())
                        .buildPartial();
                default -> E2eeResponse.getDefaultInstance();
            };
            return FfiResponse.newBuilder().setE2Ee(response).buildPartial();
        };

        byte[] updatedKey = "updated-key".getBytes(StandardCharsets.UTF_8);
        keyProvider.setSharedKey(updatedKey, 2);
        E2eeRequest setRequest = lastE2ee();
        assertThat(setRequest.getMessageCase()).isEqualTo(E2eeRequest.MessageCase.SET_SHARED_KEY);
        SetSharedKeyRequest setSharedKey = setRequest.getSetSharedKey();
        assertThat(setRequest.getRoomHandle()).isEqualTo(ROOM_HANDLE);
        assertThat(setSharedKey.getKeyIndex()).isEqualTo(2);
        assertThat(setSharedKey.getSharedKey().toByteArray()).isEqualTo(updatedKey);

        assertThat(new String(keyProvider.exportSharedKey(3), StandardCharsets.UTF_8))
                .isEqualTo("exported-3");
        GetSharedKeyRequest getShared = lastE2ee().getGetSharedKey();
        assertThat(getShared.getKeyIndex()).isEqualTo(3);

        assertThat(new String(keyProvider.ratchetSharedKey(4), StandardCharsets.UTF_8))
                .isEqualTo("ratcheted-shared");
        assertThat(lastE2ee().getRatchetSharedKey().getKeyIndex()).isEqualTo(4);

        keyProvider.setKey("alice", updatedKey, 5);
        E2eeRequest setKey = lastE2ee();
        assertThat(setKey.getMessageCase()).isEqualTo(E2eeRequest.MessageCase.SET_KEY);
        assertThat(setKey.getSetKey().getParticipantIdentity()).isEqualTo("alice");
        assertThat(setKey.getSetKey().getKeyIndex()).isEqualTo(5);
        assertThat(setKey.getSetKey().getKey().toByteArray()).isEqualTo(updatedKey);

        assertThat(new String(keyProvider.exportKey("alice", 6), StandardCharsets.UTF_8))
                .isEqualTo("exported-alice");
        GetKeyRequest getKey = lastE2ee().getGetKey();
        assertThat(getKey.getParticipantIdentity()).isEqualTo("alice");
        assertThat(getKey.getKeyIndex()).isEqualTo(6);

        assertThat(new String(keyProvider.ratchetKey("alice", 7), StandardCharsets.UTF_8))
                .isEqualTo("ratcheted-key");
        assertThat(lastE2ee().getRatchetKey().getParticipantIdentity()).isEqualTo("alice");
        assertThat(lastE2ee().getRatchetKey().getKeyIndex()).isEqualTo(7);

        // Missing optional key bytes must fail clearly instead of returning an
        // empty byte array indistinguishable from a real empty key.
        fake.responder = request -> {
            if (request.getMessageCase() != FfiRequest.MessageCase.E2EE) {
                return Phase5TestSupport.FakeFfiTransport.defaultResponse(request);
            }
            E2eeRequest e2ee = request.getE2Ee();
            E2eeResponse response = switch (e2ee.getMessageCase()) {
                case GET_SHARED_KEY -> E2eeResponse.newBuilder()
                        .setGetSharedKey(GetSharedKeyResponse.getDefaultInstance())
                        .buildPartial();
                case RATCHET_SHARED_KEY -> E2eeResponse.newBuilder()
                        .setRatchetSharedKey(RatchetSharedKeyResponse.getDefaultInstance())
                        .buildPartial();
                case GET_KEY -> E2eeResponse.newBuilder()
                        .setGetKey(GetKeyResponse.getDefaultInstance())
                        .buildPartial();
                case RATCHET_KEY -> E2eeResponse.newBuilder()
                        .setRatchetKey(RatchetKeyResponse.getDefaultInstance())
                        .buildPartial();
                default -> E2eeResponse.getDefaultInstance();
            };
            return FfiResponse.newBuilder().setE2Ee(response).buildPartial();
        };
        assertThatThrownBy(() -> keyProvider.exportSharedKey(9))
                .isInstanceOf(io.github.kongweiguang.livekit.rtc.LiveKitException.class)
                .hasMessageContaining("No shared key");
        assertThatThrownBy(() -> keyProvider.ratchetSharedKey(9))
                .isInstanceOf(io.github.kongweiguang.livekit.rtc.LiveKitException.class)
                .hasMessageContaining("No ratcheted shared key");
        assertThatThrownBy(() -> keyProvider.exportKey("alice", 9))
                .isInstanceOf(io.github.kongweiguang.livekit.rtc.LiveKitException.class)
                .hasMessageContaining("No key found");
        assertThatThrownBy(() -> keyProvider.ratchetKey("alice", 9))
                .isInstanceOf(io.github.kongweiguang.livekit.rtc.LiveKitException.class)
                .hasMessageContaining("No ratcheted key");
    }

    @Test
    void managerEnableDisableFrameCryptorsAndStateRouting() throws Exception {
        E2EEOptions encryption = new E2EEOptions(EncryptionType.GCM);
        connectWithOptions(RoomOptions.builder().encryption(encryption).build());

        fake.responder = request -> {
            if (request.getMessageCase() != FfiRequest.MessageCase.E2EE) {
                return Phase5TestSupport.FakeFfiTransport.defaultResponse(request);
            }
            E2eeRequest e2ee = request.getE2Ee();
            E2eeResponse response = switch (e2ee.getMessageCase()) {
                case MANAGER_GET_FRAME_CRYPTORS -> E2eeResponse.newBuilder()
                        .setManagerGetFrameCryptors(
                                E2eeManagerGetFrameCryptorsResponse.newBuilder()
                                        .addFrameCryptors(
                                                io.github.kongweiguang.livekit.rtc.internal.proto
                                                        .FrameCryptor.newBuilder()
                                                        .setParticipantIdentity("remote")
                                                        .setTrackSid("track-1")
                                                        .setKeyIndex(1)
                                                        .setEnabled(true)
                                                        .buildPartial()))
                                .buildPartial();
                case MANAGER_SET_ENABLED -> E2eeResponse.newBuilder()
                        .setManagerSetEnabled(
                                io.github.kongweiguang.livekit.rtc.internal.proto
                                        .E2eeManagerSetEnabledResponse.getDefaultInstance())
                        .buildPartial();
                case CRYPTOR_SET_ENABLED -> E2eeResponse.newBuilder()
                        .setCryptorSetEnabled(
                                io.github.kongweiguang.livekit.rtc.internal.proto
                                        .FrameCryptorSetEnabledResponse.getDefaultInstance())
                        .buildPartial();
                case CRYPTOR_SET_KEY_INDEX -> E2eeResponse.newBuilder()
                        .setCryptorSetKeyIndex(
                                io.github.kongweiguang.livekit.rtc.internal.proto
                                        .FrameCryptorSetKeyIndexResponse.getDefaultInstance())
                        .buildPartial();
                default -> E2eeResponse.getDefaultInstance();
            };
            return FfiResponse.newBuilder().setE2Ee(response).buildPartial();
        };

        E2EEManager manager = room.e2eeManager();
        assertThat(manager).isNotNull();
        assertThat(manager.isEnabled()).isTrue();
        assertThat(manager.keyProvider()).isNotNull();
        assertThat(manager.options()).isEqualTo(encryption);
        assertThat(manager.toString()).doesNotContain("initial-key");

        List<FrameCryptor> cryptors = manager.frameCryptors();
        assertThat(cryptors).hasSize(1);
        FrameCryptor cryptor = cryptors.get(0);
        assertThat(cryptor.participantIdentity()).isEqualTo("remote");
        assertThat(cryptor.trackSid()).isEqualTo("track-1");
        assertThat(cryptor.keyIndex()).isEqualTo(1);
        assertThat(cryptor.isEnabled()).isTrue();
        assertThat(lastE2ee().getMessageCase())
                .isEqualTo(E2eeRequest.MessageCase.MANAGER_GET_FRAME_CRYPTORS);

        cryptor.setEnabled(false);
        assertThat(cryptor.isEnabled()).isFalse();
        E2eeRequest setEnabled = lastE2ee();
        assertThat(setEnabled.getMessageCase())
                .isEqualTo(E2eeRequest.MessageCase.CRYPTOR_SET_ENABLED);
        assertThat(setEnabled.getCryptorSetEnabled().getParticipantIdentity())
                .isEqualTo("remote");
        assertThat(setEnabled.getCryptorSetEnabled().getTrackSid()).isEqualTo("track-1");
        assertThat(setEnabled.getCryptorSetEnabled().getEnabled()).isFalse();

        cryptor.setKeyIndex(4);
        assertThat(cryptor.keyIndex()).isEqualTo(4);
        E2eeRequest setKeyIndex = lastE2ee();
        assertThat(setKeyIndex.getMessageCase())
                .isEqualTo(E2eeRequest.MessageCase.CRYPTOR_SET_KEY_INDEX);
        assertThat(setKeyIndex.getCryptorSetKeyIndex().getKeyIndex()).isEqualTo(4);

        manager.setEnabled(false);
        assertThat(manager.isEnabled()).isFalse();
        assertThat(lastE2ee().getMessageCase())
                .isEqualTo(E2eeRequest.MessageCase.MANAGER_SET_ENABLED);
        assertThat(lastE2ee().getManagerSetEnabled().getEnabled()).isFalse();

        // Route e2ee state changed and participant encryption status events.
        List<Participant> stateParticipants = new CopyOnWriteArrayList<>();
        List<EncryptionState> states = new CopyOnWriteArrayList<>();
        List<Boolean> encryptedStatuses = new CopyOnWriteArrayList<>();
        room.onE2eeStateChanged((participant, state) -> {
            stateParticipants.add(participant);
            states.add(state);
        });
        room.onParticipantEncryptionStatusChanged((participant, encrypted) -> {
            stateParticipants.add(participant);
            encryptedStatuses.add(encrypted);
        });

        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setE2EeStateChanged(E2eeStateChanged.newBuilder()
                        .setParticipantIdentity("local")
                        .setState(io.github.kongweiguang.livekit.rtc.internal.proto
                                .EncryptionState.KEY_RATCHETED)
                        .buildPartial())
                .buildPartial());
        fake.emitRoomEvent(ROOM_HANDLE, RoomEvent.newBuilder()
                .setParticipantEncryptionStatusChanged(
                        ParticipantEncryptionStatusChanged.newBuilder()
                                .setParticipantIdentity("local")
                                .setIsEncrypted(true)
                                .buildPartial())
                .buildPartial());

        Phase5TestSupport.awaitCondition(
                "e2ee state and encryption status routed",
                () -> states.size() == 1 && encryptedStatuses.size() == 1);
        assertThat(states).containsExactly(EncryptionState.KEY_RATCHETED);
        assertThat(stateParticipants.get(0)).isNotNull();
        assertThat(encryptedStatuses).containsExactly(true);
    }

    @Test
    void optionsDefensiveCopiesAndRedactedToString() {
        byte[] key = "top-secret-key".getBytes(StandardCharsets.UTF_8);
        byte[] salt = "top-secret-salt".getBytes(StandardCharsets.UTF_8);
        KeyProviderOptions options = KeyProviderOptions.builder()
                .sharedKey(key)
                .ratchetSalt(salt)
                .build();
        key[0] = 'X';
        salt[0] = 'X';
        assertThat(new String(options.sharedKey(), StandardCharsets.UTF_8))
                .isEqualTo("top-secret-key");
        assertThat(new String(options.ratchetSalt(), StandardCharsets.UTF_8))
                .isEqualTo("top-secret-salt");
        byte[] exported = options.sharedKey();
        exported[0] = 'Z';
        assertThat(new String(options.sharedKey(), StandardCharsets.UTF_8))
                .isEqualTo("top-secret-key");
        assertThat(options.toString()).doesNotContain("top-secret");

        byte[] modified = new byte[16];
        assertThatThrownBy(() -> KeyProviderOptions.builder().keyRingSize(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> KeyProviderOptions.builder().failureTolerance(-2).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> KeyProviderOptions.builder().ratchetSalt(modified)
                .ratchetSalt(new byte[0]).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    private void connectWithOptions(RoomOptions options) throws Exception {
        fake.trackHandle(ROOM_HANDLE);
        fake.trackHandle(LOCAL_HANDLE);
        CompletableFuture<Void> future =
                room.connect("ws://localhost:7880", "tok", options);
        ConnectRequest connect = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.CONNECT).getConnect();
        fake.emit(FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(connect.getRequestAsyncId())
                        .setResult(ConnectCallback.Result.newBuilder()
                                .setRoom(OwnedRoom.newBuilder()
                                        .setHandle(Phase5TestSupport.handle(ROOM_HANDLE))
                                        .setInfo(Phase5TestSupport.roomInfo("sid-room", "room"))
                                        .buildPartial())
                                .setLocalParticipant(OwnedParticipant.newBuilder()
                                        .setHandle(Phase5TestSupport.handle(LOCAL_HANDLE))
                                        .setInfo(ParticipantInfo.newBuilder()
                                                .setSid("p-sid-local")
                                                .setName("local")
                                                .setIdentity("local")
                                                .setState(ParticipantState
                                                        .PARTICIPANT_STATE_JOINED)
                                                .setMetadata("")
                                                .setKind(ParticipantKind
                                                        .PARTICIPANT_KIND_STANDARD)
                                                .setDisconnectReason(
                                                        io.github.kongweiguang.livekit.rtc
                                                                .internal.proto.DisconnectReason
                                                                .UNKNOWN_REASON)
                                                .setJoinedAt(0L)
                                                .setClientProtocol(1)
                                                .buildPartial())
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        future.get(5, TimeUnit.SECONDS);
    }

    private E2eeRequest lastE2ee() {
        for (int i = fake.requests.size() - 1; i >= 0; i--) {
            FfiRequest request = fake.requests.get(i);
            if (request.getMessageCase() == FfiRequest.MessageCase.E2EE) {
                return request.getE2Ee();
            }
        }
        throw new AssertionError("No E2EE request found");
    }
}
