/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.e2ee;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetSharedKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RatchetKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RatchetSharedKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetSharedKeyRequest;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;

/**
 * Room-scoped native key provider for end-to-end encryption.
 *
 * <p>All operations issue synchronous {@code E2eeRequest} messages tied to the
 * room handle. Key bytes are copied into protobuf requests and returned as
 * fresh arrays; no key material is ever written to logs, exception messages or
 * {@link #toString()}.
 */
public final class KeyProvider {

    private final Room room;
    private final KeyProviderOptions options;
    private volatile byte[] sifTrailer = new byte[0];

    /** Internal SDK constructor: obtain instances from {@link E2EEManager#keyProvider()}. */
    KeyProvider(Room room, KeyProviderOptions options) {
        this.room = Objects.requireNonNull(room, "room");
        this.options = Objects.requireNonNull(options, "options");
    }

    public KeyProviderOptions options() {
        return options;
    }

    /** Sets the shared encryption key for {@code keyIndex}. */
    public void setSharedKey(byte[] key, int keyIndex) {
        Objects.requireNonNull(key, "key");
        send(E2eeRequest.newBuilder()
                .setSetSharedKey(SetSharedKeyRequest.newBuilder()
                        .setSharedKey(com.google.protobuf.ByteString.copyFrom(key))
                        .setKeyIndex(keyIndex)
                        .buildPartial())
                .buildPartial());
    }

    /** Exports the shared encryption key for {@code keyIndex}. */
    public byte[] exportSharedKey(int keyIndex) {
        E2eeResponse response = send(E2eeRequest.newBuilder()
                .setGetSharedKey(GetSharedKeyRequest.newBuilder()
                        .setKeyIndex(keyIndex)
                        .buildPartial())
                .buildPartial());
        if (!response.hasGetSharedKey()) {
            throw new LiveKitException("E2eeResponse did not include get_shared_key");
        }
        return response.getGetSharedKey().getKey().toByteArray();
    }

    /** Ratchets the shared encryption key and returns the new key bytes. */
    public byte[] ratchetSharedKey(int keyIndex) {
        E2eeResponse response = send(E2eeRequest.newBuilder()
                .setRatchetSharedKey(RatchetSharedKeyRequest.newBuilder()
                        .setKeyIndex(keyIndex)
                        .buildPartial())
                .buildPartial());
        if (!response.hasRatchetSharedKey()) {
            throw new LiveKitException("E2eeResponse did not include ratchet_shared_key");
        }
        return response.getRatchetSharedKey().getNewKey().toByteArray();
    }

    /** Sets the participant-specific encryption key for {@code keyIndex}. */
    public void setKey(String participantIdentity, byte[] key, int keyIndex) {
        Objects.requireNonNull(participantIdentity, "participantIdentity");
        Objects.requireNonNull(key, "key");
        send(E2eeRequest.newBuilder()
                .setSetKey(SetKeyRequest.newBuilder()
                        .setParticipantIdentity(participantIdentity)
                        .setKey(com.google.protobuf.ByteString.copyFrom(key))
                        .setKeyIndex(keyIndex)
                        .buildPartial())
                .buildPartial());
    }

    /** Exports the participant-specific key for {@code keyIndex}. */
    public byte[] exportKey(String participantIdentity, int keyIndex) {
        Objects.requireNonNull(participantIdentity, "participantIdentity");
        E2eeResponse response = send(E2eeRequest.newBuilder()
                .setGetKey(GetKeyRequest.newBuilder()
                        .setParticipantIdentity(participantIdentity)
                        .setKeyIndex(keyIndex)
                        .buildPartial())
                .buildPartial());
        if (!response.hasGetKey()) {
            throw new LiveKitException("E2eeResponse did not include get_key");
        }
        return response.getGetKey().getKey().toByteArray();
    }

    /** Ratchets the participant-specific key and returns the new key bytes. */
    public byte[] ratchetKey(String participantIdentity, int keyIndex) {
        Objects.requireNonNull(participantIdentity, "participantIdentity");
        E2eeResponse response = send(E2eeRequest.newBuilder()
                .setRatchetKey(RatchetKeyRequest.newBuilder()
                        .setParticipantIdentity(participantIdentity)
                        .setKeyIndex(keyIndex)
                        .buildPartial())
                .buildPartial());
        if (!response.hasRatchetKey()) {
            throw new LiveKitException("E2eeResponse did not include ratchet_key");
        }
        return response.getRatchetKey().getNewKey().toByteArray();
    }

    /**
     * Stores the SIF trailer bytes defensively.
     *
     * <p>The locked {@code livekit-ffi} v0.18.0 protocol
     * ({@code e2ee.proto}) defines no SIF trailer request, so the value is
     * retained locally for API parity with newer SDKs and is never logged.
     */
    public void setSifTrailer(byte[] trailer) {
        Objects.requireNonNull(trailer, "trailer");
        this.sifTrailer = trailer.clone();
    }

    /** Defensive copy of the locally retained SIF trailer. */
    public byte[] sifTrailer() {
        return sifTrailer.clone();
    }

    private E2eeResponse send(E2eeRequest request) {
        long roomHandle = RoomInternals.stateAccess(room).roomHandleId();
        if (roomHandle == 0L) {
            throw new LiveKitException("Room is not connected");
        }
        FfiRuntime runtime = RoomInternals.runtime(room);
        FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                .setE2Ee(E2eeRequest.newBuilder(request)
                        .setRoomHandle(roomHandle)
                        .buildPartial())
                .buildPartial());
        if (response == null || !response.hasE2Ee()) {
            throw new LiveKitException("E2eeResponse was missing from FFI response");
        }
        return response.getE2Ee();
    }

    @Override
    public String toString() {
        return "KeyProvider{options=" + options + '}';
    }
}
