/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.ContinualGatheringPolicy;
import io.github.kongweiguang.livekit.rtc.DataStreamOptions;
import io.github.kongweiguang.livekit.rtc.IceServer;
import io.github.kongweiguang.livekit.rtc.IceTransportType;
import io.github.kongweiguang.livekit.rtc.RoomOptions;
import io.github.kongweiguang.livekit.rtc.RoomOptionsExtension;
import io.github.kongweiguang.livekit.rtc.RtcConfiguration;
import io.github.kongweiguang.livekit.rtc.SimulateScenarioKind;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProviderOptions;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomDataStreamOptions;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import java.time.Duration;
import java.time.Instant;

/**
 * Translates between public Java value objects/enums and internal protobuf
 * messages.
 */
public final class RoomProtoMapping {

    private RoomProtoMapping() {
    }

    /** Serializes public {@link RoomOptions} into the native ConnectRequest block. */
    public static io.github.kongweiguang.livekit.rtc.internal.proto.RoomOptions toProto(
            RoomOptions options) {
        io.github.kongweiguang.livekit.rtc.internal.proto.RoomOptions.Builder builder =
                io.github.kongweiguang.livekit.rtc.internal.proto.RoomOptions.newBuilder()
                        .setAutoSubscribe(options.autoSubscribe())
                        .setDynacast(options.dynacast());

        RtcConfiguration rtc = options.rtcConfiguration();
        if (rtc != null) {
            io.github.kongweiguang.livekit.rtc.internal.proto.RtcConfig.Builder protoRtc =
                    io.github.kongweiguang.livekit.rtc.internal.proto.RtcConfig.newBuilder()
                            .setIceTransportType(toProto(rtc.iceTransportType()))
                            .setContinualGatheringPolicy(
                                    toProto(rtc.continualGatheringPolicy()));
            for (IceServer server : rtc.iceServers()) {
                io.github.kongweiguang.livekit.rtc.internal.proto.IceServer.Builder protoServer =
                        io.github.kongweiguang.livekit.rtc.internal.proto.IceServer.newBuilder()
                                .addAllUrls(server.urls());
                if (server.username() != null) {
                    protoServer.setUsername(server.username());
                }
                if (server.password() != null) {
                    protoServer.setPassword(server.password());
                }
                protoRtc.addIceServers(protoServer);
            }
            builder.setRtcConfig(protoRtc);
        }

        if (options.connectTimeout() != null) {
            builder.setConnectTimeoutMs(options.connectTimeout().toMillis());
        }
        if (options.singlePeerConnection() != null) {
            builder.setSinglePeerConnection(options.singlePeerConnection());
        }
        DataStreamOptions dataStream = options.dataStreamOptions();
        if (dataStream != null && dataStream.maxPayloadByteLength() != null) {
            builder.setDataStream(RoomDataStreamOptions.newBuilder()
                    .setMaxPayloadByteLength(dataStream.maxPayloadByteLength()));
        }

        E2EEOptions encryption = options.encryption();
        if (encryption == null) {
            for (RoomOptionsExtension extension : options.extensions()) {
                if (extension instanceof E2EEOptions e2ee) {
                    encryption = e2ee;
                    break;
                }
            }
        }
        if (encryption != null) {
            builder.setEncryption(toProto(encryption));
        }
        // Unknown RoomOptionsExtension markers are ignored safely.
        return builder.buildPartial();
    }

    public static RoomInfoSnapshot roomInfo(RoomInfo info) {
        String sid = info.hasSid() ? info.getSid() : "";
        return new RoomInfoSnapshot(
                sid,
                info.getName(),
                info.getMetadata(),
                info.getNumParticipants(),
                info.getNumPublishers(),
                Instant.ofEpochMilli(info.getCreationTime()),
                info.getActiveRecording(),
                Duration.ofSeconds(Integer.toUnsignedLong(info.getEmptyTimeout())),
                Duration.ofSeconds(Integer.toUnsignedLong(info.getDepartureTimeout())));
    }

    public static io.github.kongweiguang.livekit.rtc.ConnectionState connectionState(
            io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionState state) {
        if (state == null) {
            return io.github.kongweiguang.livekit.rtc.ConnectionState.UNKNOWN;
        }
        return switch (state) {
            case CONN_DISCONNECTED -> io.github.kongweiguang.livekit.rtc.ConnectionState.DISCONNECTED;
            case CONN_CONNECTED -> io.github.kongweiguang.livekit.rtc.ConnectionState.CONNECTED;
            case CONN_RECONNECTING -> io.github.kongweiguang.livekit.rtc.ConnectionState.RECONNECTING;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.DisconnectReason disconnectReason(
            io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason reason) {
        if (reason == null) {
            return io.github.kongweiguang.livekit.rtc.DisconnectReason.UNKNOWN;
        }
        return switch (reason) {
            case UNKNOWN_REASON ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.UNKNOWN;
            case CLIENT_INITIATED ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.CLIENT_INITIATED;
            case DUPLICATE_IDENTITY ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.DUPLICATE_IDENTITY;
            case SERVER_SHUTDOWN ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.SERVER_SHUTDOWN;
            case PARTICIPANT_REMOVED ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.PARTICIPANT_REMOVED;
            case ROOM_DELETED ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.ROOM_DELETED;
            case STATE_MISMATCH ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.STATE_MISMATCH;
            case JOIN_FAILURE ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.JOIN_FAILURE;
            case MIGRATION ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.MIGRATION;
            case SIGNAL_CLOSE ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.SIGNAL_CLOSE;
            case ROOM_CLOSED ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.ROOM_CLOSED;
            case USER_UNAVAILABLE ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.USER_UNAVAILABLE;
            case USER_REJECTED ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.USER_REJECTED;
            case SIP_TRUNK_FAILURE ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.SIP_TRUNK_FAILURE;
            case CONNECTION_TIMEOUT ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.CONNECTION_TIMEOUT;
            case MEDIA_FAILURE ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.MEDIA_FAILURE;
            case AGENT_ERROR ->
                    io.github.kongweiguang.livekit.rtc.DisconnectReason.AGENT_ERROR;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason toProto(
            io.github.kongweiguang.livekit.rtc.DisconnectReason reason) {
        if (reason == null) {
            return io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.UNKNOWN_REASON;
        }
        return switch (reason) {
            case UNKNOWN ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.UNKNOWN_REASON;
            case CLIENT_INITIATED ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.CLIENT_INITIATED;
            case DUPLICATE_IDENTITY ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.DUPLICATE_IDENTITY;
            case SERVER_SHUTDOWN ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.SERVER_SHUTDOWN;
            case PARTICIPANT_REMOVED ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.PARTICIPANT_REMOVED;
            case ROOM_DELETED ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.ROOM_DELETED;
            case STATE_MISMATCH ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.STATE_MISMATCH;
            case JOIN_FAILURE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.JOIN_FAILURE;
            case MIGRATION ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.MIGRATION;
            case SIGNAL_CLOSE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.SIGNAL_CLOSE;
            case ROOM_CLOSED ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.ROOM_CLOSED;
            case USER_UNAVAILABLE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.USER_UNAVAILABLE;
            case USER_REJECTED ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.USER_REJECTED;
            case SIP_TRUNK_FAILURE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.SIP_TRUNK_FAILURE;
            case CONNECTION_TIMEOUT ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.CONNECTION_TIMEOUT;
            case MEDIA_FAILURE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.MEDIA_FAILURE;
            case AGENT_ERROR ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason.AGENT_ERROR;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind toProto(
            SimulateScenarioKind kind) {
        return switch (kind) {
            case SIGNAL_RECONNECT ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_SIGNAL_RECONNECT;
            case SPEAKER ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_SPEAKER;
            case NODE_FAILURE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_NODE_FAILURE;
            case SERVER_LEAVE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_SERVER_LEAVE;
            case MIGRATION ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_MIGRATION;
            case FORCE_TCP ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_FORCE_TCP;
            case FORCE_TLS ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_FORCE_TLS;
            case FULL_RECONNECT ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_FULL_RECONNECT;
            case DISCONNECT_SIGNAL_ON_RESUME ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.SimulateScenarioKind.SIMULATE_DISCONNECT_SIGNAL_ON_RESUME;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.E2eeOptions toProto(
            E2EEOptions options) {
        KeyProviderOptions kp = options.keyProviderOptions();
        io.github.kongweiguang.livekit.rtc.internal.proto.KeyProviderOptions.Builder kpBuilder =
                io.github.kongweiguang.livekit.rtc.internal.proto.KeyProviderOptions.newBuilder()
                        .setRatchetWindowSize(kp.ratchetWindowSize())
                        .setRatchetSalt(com.google.protobuf.ByteString.copyFrom(
                                kp.ratchetSalt()))
                        .setFailureTolerance(kp.failureTolerance())
                        .setKeyRingSize(kp.keyRingSize())
                        .setKeyDerivationFunction(toProto(kp.keyDerivationFunction()));
        byte[] sharedKey = kp.sharedKey();
        if (sharedKey != null) {
            kpBuilder.setSharedKey(com.google.protobuf.ByteString.copyFrom(sharedKey));
        }
        return io.github.kongweiguang.livekit.rtc.internal.proto.E2eeOptions.newBuilder()
                .setEncryptionType(toProto(options.encryptionType()))
                .setKeyProviderOptions(kpBuilder.buildPartial())
                .buildPartial();
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType toProto(
            io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType type) {
        return switch (type) {
            case NONE -> io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType.NONE;
            case GCM -> io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType.GCM;
            case CUSTOM -> io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType.CUSTOM;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.KeyDerivationFunction toProto(
            io.github.kongweiguang.livekit.rtc.e2ee.KeyDerivationFunction function) {
        return switch (function) {
            case PBKDF2 ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.KeyDerivationFunction.PBKDF2;
            case HKDF ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.KeyDerivationFunction.HKDF;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.IceTransportType toProto(
            IceTransportType type) {
        return switch (type) {
            case RELAY -> io.github.kongweiguang.livekit.rtc.internal.proto.IceTransportType.TRANSPORT_RELAY;
            case NOHOST -> io.github.kongweiguang.livekit.rtc.internal.proto.IceTransportType.TRANSPORT_NOHOST;
            case ALL -> io.github.kongweiguang.livekit.rtc.internal.proto.IceTransportType.TRANSPORT_ALL;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.ContinualGatheringPolicy toProto(
            ContinualGatheringPolicy policy) {
        return switch (policy) {
            case GATHER_ONCE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.ContinualGatheringPolicy.GATHER_ONCE;
            case GATHER_CONTINUALLY ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.ContinualGatheringPolicy.GATHER_CONTINUALLY;
        };
    }
}
