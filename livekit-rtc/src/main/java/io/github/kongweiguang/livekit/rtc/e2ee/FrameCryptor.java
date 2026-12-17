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
import io.github.kongweiguang.livekit.rtc.internal.proto.FrameCryptorSetEnabledRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FrameCryptorSetKeyIndexRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;

/**
 * Encryptor/decryptor state for one participant track within a room.
 *
 * <p>Instances are snapshots returned by {@link E2EEManager#frameCryptors()};
 * mutating methods issue the corresponding native {@code E2eeRequest} using
 * the owning room handle and the session generation that created the cryptor.
 */
public final class FrameCryptor {

    private final Room room;
    private final String participantIdentity;
    private final String trackSid;
    private final long sessionGeneration;
    private final FfiHandle roomHandle;
    private volatile int keyIndex;
    private volatile boolean enabled;

    FrameCryptor(
            Room room,
            String participantIdentity,
            String trackSid,
            int keyIndex,
            boolean enabled,
            long sessionGeneration,
            FfiHandle roomHandle) {
        this.room = Objects.requireNonNull(room, "room");
        this.participantIdentity = Objects.requireNonNull(participantIdentity, "participantIdentity");
        this.trackSid = Objects.requireNonNull(trackSid, "trackSid");
        this.keyIndex = keyIndex;
        this.enabled = enabled;
        this.sessionGeneration = sessionGeneration;
        this.roomHandle = roomHandle;
    }

    private void requireActiveSession() {
        RoomInternals.stateMachine(room).requireActiveSession(
                sessionGeneration, "FrameCryptor");
    }

    public String participantIdentity() {
        requireActiveSession();
        return participantIdentity;
    }

    public String trackSid() {
        requireActiveSession();
        return trackSid;
    }

    public int keyIndex() {
        requireActiveSession();
        return keyIndex;
    }

    public boolean isEnabled() {
        requireActiveSession();
        return enabled;
    }

    /** Enables or disables frame encryption for this participant track. */
    public void setEnabled(boolean enabled) {
        send(E2eeRequest.newBuilder()
                .setCryptorSetEnabled(FrameCryptorSetEnabledRequest.newBuilder()
                        .setParticipantIdentity(participantIdentity)
                        .setTrackSid(trackSid)
                        .setEnabled(enabled)
                        .buildPartial())
                .buildPartial());
        this.enabled = enabled;
    }

    /** Changes the encryption key index for this participant track. */
    public void setKeyIndex(int keyIndex) {
        send(E2eeRequest.newBuilder()
                .setCryptorSetKeyIndex(FrameCryptorSetKeyIndexRequest.newBuilder()
                        .setParticipantIdentity(participantIdentity)
                        .setTrackSid(trackSid)
                        .setKeyIndex(keyIndex)
                        .buildPartial())
                .buildPartial());
        this.keyIndex = keyIndex;
    }

    private void send(E2eeRequest request) {
        requireActiveSession();
        FfiHandle handle = this.roomHandle;
        if (handle == null) {
            throw new LiveKitException("Room is not connected");
        }
        FfiRuntime runtime = RoomInternals.runtime(room);
        FfiResponse response = handle.withBorrow(roomHandleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setE2Ee(E2eeRequest.newBuilder(request)
                                .setRoomHandle(roomHandleId)
                                .buildPartial())
                        .buildPartial()));
        if (response == null || !response.hasE2Ee()) {
            throw new LiveKitException("E2eeResponse was missing from FFI response");
        }
        E2eeResponse e2ee = response.getE2Ee();
        if (!e2ee.hasCryptorSetEnabled() && !e2ee.hasCryptorSetKeyIndex()) {
            throw new LiveKitException("Unexpected E2eeResponse for frame cryptor operation");
        }
    }

    @Override
    public String toString() {
        return "FrameCryptor{participantIdentity=" + participantIdentity
                + ", trackSid=" + trackSid
                + ", keyIndex=" + keyIndex
                + ", enabled=" + enabled
                + '}';
    }
}
