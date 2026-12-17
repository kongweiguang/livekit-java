/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.e2ee;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeManagerGetFrameCryptorsRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeManagerSetEnabledRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomSessionStateMachine;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * End-to-end encryption manager bound to a {@link Room}.
 *
 * <p>The manager is created from the room's effective {@link E2EEOptions}
 * (when present, encryption starts enabled and a {@link KeyProvider} is
 * available). Enabling/disabling and frame-cryptor queries issue native
 * {@code E2eeRequest} messages against the session generation that created
 * this manager; stale instances reject calls explicitly.
 */
public final class E2EEManager {

    private final Room room;
    private final E2EEOptions options;
    private final KeyProvider keyProvider;
    private final long sessionGeneration;
    private final FfiHandle roomHandle;
    private volatile boolean enabled;

    public E2EEManager(Room room, E2EEOptions options) {
        this.room = Objects.requireNonNull(room, "room");
        this.options = options;
        // Capture generation and the exact session room handle atomically so
        // a stale manager can never address a later session's room handle.
        RoomSessionStateMachine.SessionBinding binding =
                RoomInternals.stateMachine(room).captureCurrentSessionBinding();
        this.sessionGeneration = binding != null
                ? binding.generation()
                : RoomInternals.stateAccess(room).generation();
        this.roomHandle = binding != null ? binding.roomHandle() : null;
        this.enabled = options != null;
        this.keyProvider = options != null
                ? new KeyProvider(room, options.keyProviderOptions(), sessionGeneration, roomHandle)
                : null;
    }

    private void requireActiveSession() {
        RoomInternals.stateMachine(room).requireActiveSession(
                sessionGeneration, "E2EE manager");
    }

    public boolean isEnabled() {
        requireActiveSession();
        return enabled;
    }

    /** Enables or disables end-to-end encryption on the native room. */
    public void setEnabled(boolean enabled) {
        send(E2eeRequest.newBuilder()
                .setManagerSetEnabled(E2eeManagerSetEnabledRequest.newBuilder()
                        .setEnabled(enabled)
                        .buildPartial())
                .buildPartial());
        this.enabled = enabled;
    }

    /** The key provider, or {@code null} when E2EE options were not configured. */
    public KeyProvider keyProvider() {
        requireActiveSession();
        return keyProvider;
    }

    /** Effective E2EE options configured for the room, or {@code null}. */
    public E2EEOptions options() {
        requireActiveSession();
        return options;
    }

    /** Queries the native frame cryptor list for all participant tracks. */
    public List<FrameCryptor> frameCryptors() {
        E2eeResponse response = send(E2eeRequest.newBuilder()
                .setManagerGetFrameCryptors(
                        E2eeManagerGetFrameCryptorsRequest.getDefaultInstance())
                .buildPartial());
        if (!response.hasManagerGetFrameCryptors()) {
            throw new LiveKitException("E2eeResponse did not include manager_get_frame_cryptors");
        }
        List<io.github.kongweiguang.livekit.rtc.internal.proto.FrameCryptor> protoCryptors =
                response.getManagerGetFrameCryptors().getFrameCryptorsList();
        List<FrameCryptor> result = new ArrayList<>(protoCryptors.size());
        for (io.github.kongweiguang.livekit.rtc.internal.proto.FrameCryptor cryptor
                : protoCryptors) {
            result.add(new FrameCryptor(
                    room,
                    cryptor.getParticipantIdentity(),
                    cryptor.getTrackSid(),
                    cryptor.getKeyIndex(),
                    cryptor.getEnabled(),
                    sessionGeneration,
                    roomHandle));
        }
        return List.copyOf(result);
    }

    private E2eeResponse send(E2eeRequest request) {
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
        return response.getE2Ee();
    }

    @Override
    public String toString() {
        return "E2EEManager{enabled=" + enabled
                + ", options=" + options
                + '}';
    }
}
