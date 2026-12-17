/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioTrackFeature;
import io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadataFeature;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublicationInfo;
import io.github.kongweiguang.livekit.rtc.participant.ConnectionQuality;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKindDetail;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantSnapshot;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantState;
import io.github.kongweiguang.livekit.rtc.track.DegradationPreference;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackPublicationSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import io.github.kongweiguang.livekit.rtc.track.VideoEncoderBackend;
import io.github.kongweiguang.livekit.rtc.track.VideoQuality;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Internal translation between public domain snapshots/enums/options and the
 * generated protobuf messages. Kept outside public packages so public class
 * signatures never mention protobuf types.
 */
public final class DomainProtoMapping {

    private DomainProtoMapping() {
    }

    public static ParticipantSnapshot participantSnapshot(ParticipantInfo info) {
        Map<String, String> attributes = new LinkedHashMap<>(info.getAttributesMap());
        List<ParticipantKindDetail> kindDetails = new ArrayList<>(info.getKindDetailsCount());
        for (io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKindDetail detail
                : info.getKindDetailsList()) {
            kindDetails.add(participantKindDetail(detail));
        }
        return new ParticipantSnapshot(
                info.getSid(),
                info.getName(),
                info.getIdentity(),
                info.getMetadata(),
                attributes,
                participantKind(info.getKind()),
                kindDetails,
                participantState(info.getState()),
                RoomProtoMapping.disconnectReason(info.getDisconnectReason()));
    }

    public static TrackPublicationSnapshot publicationSnapshot(TrackPublicationInfo info) {
        List<io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature> audioFeatures =
                new ArrayList<>(info.getAudioFeaturesCount());
        for (AudioTrackFeature feature : info.getAudioFeaturesList()) {
            audioFeatures.add(audioTrackFeature(feature));
        }
        List<io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature> frameFeatures =
                new ArrayList<>(info.getFrameMetadataFeaturesCount());
        for (FrameMetadataFeature feature : info.getFrameMetadataFeaturesList()) {
            frameFeatures.add(frameMetadataFeature(feature));
        }
        return new TrackPublicationSnapshot(
                info.getSid(),
                info.getName(),
                trackKind(info.getKind()),
                trackSource(info.getSource()),
                info.getSimulcasted(),
                info.getWidth(),
                info.getHeight(),
                info.getMimeType(),
                info.getMuted(),
                encryptionType(info.getEncryptionType()),
                audioFeatures,
                frameFeatures);
    }

    public static TrackSnapshot trackSnapshot(TrackInfo info) {
        return new TrackSnapshot(
                info.getSid(),
                info.getName(),
                trackKind(info.getKind()),
                streamState(info.getStreamState()),
                info.getMuted());
    }

    public static io.github.kongweiguang.livekit.rtc.data.DataTrackInfo dataTrackInfo(
            io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackInfo info) {
        return new io.github.kongweiguang.livekit.rtc.data.DataTrackInfo(
                info.getSid(), info.getName(), info.getUsesE2Ee());
    }

    public static EncryptionType encryptionType(
            io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType type) {
        if (type == null) {
            return EncryptionType.NONE;
        }
        return switch (type) {
            case NONE -> EncryptionType.NONE;
            case GCM -> EncryptionType.GCM;
            case CUSTOM -> EncryptionType.CUSTOM;
        };
    }

    public static EncryptionState encryptionState(
            io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionState state) {
        if (state == null) {
            return EncryptionState.INTERNAL_ERROR;
        }
        return switch (state) {
            case NEW -> EncryptionState.NEW;
            case OK -> EncryptionState.OK;
            case ENCRYPTION_FAILED -> EncryptionState.ENCRYPTION_FAILED;
            case DECRYPTION_FAILED -> EncryptionState.DECRYPTION_FAILED;
            case MISSING_KEY -> EncryptionState.MISSING_KEY;
            case KEY_RATCHETED -> EncryptionState.KEY_RATCHETED;
            case INTERNAL_ERROR -> EncryptionState.INTERNAL_ERROR;
        };
    }

    public static ParticipantKind participantKind(
            io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind kind) {
        return switch (kind) {
            case PARTICIPANT_KIND_STANDARD -> ParticipantKind.STANDARD;
            case PARTICIPANT_KIND_INGRESS -> ParticipantKind.INGRESS;
            case PARTICIPANT_KIND_EGRESS -> ParticipantKind.EGRESS;
            case PARTICIPANT_KIND_SIP -> ParticipantKind.SIP;
            case PARTICIPANT_KIND_AGENT -> ParticipantKind.AGENT;
            case PARTICIPANT_KIND_CONNECTOR -> ParticipantKind.CONNECTOR;
            case PARTICIPANT_KIND_BRIDGE -> ParticipantKind.BRIDGE;
        };
    }

    public static ParticipantKindDetail participantKindDetail(
            io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKindDetail detail) {
        return switch (detail) {
            case PARTICIPANT_KIND_DETAIL_CLOUD_AGENT -> ParticipantKindDetail.CLOUD_AGENT;
            case PARTICIPANT_KIND_DETAIL_FORWARDED -> ParticipantKindDetail.FORWARDED;
            case PARTICIPANT_KIND_DETAIL_CONNECTOR_WHATSAPP ->
                    ParticipantKindDetail.CONNECTOR_WHATSAPP;
            case PARTICIPANT_KIND_DETAIL_CONNECTOR_TWILIO ->
                    ParticipantKindDetail.CONNECTOR_TWILIO;
            case PARTICIPANT_KIND_DETAIL_BRIDGE_RTSP -> ParticipantKindDetail.BRIDGE_RTSP;
            case PARTICIPANT_KIND_DETAIL_SIMULATION -> ParticipantKindDetail.SIMULATION;
        };
    }

    public static ParticipantState participantState(
            io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState state) {
        return switch (state) {
            case PARTICIPANT_STATE_JOINING -> ParticipantState.JOINING;
            case PARTICIPANT_STATE_JOINED -> ParticipantState.JOINED;
            case PARTICIPANT_STATE_ACTIVE -> ParticipantState.ACTIVE;
            case PARTICIPANT_STATE_DISCONNECTED -> ParticipantState.DISCONNECTED;
        };
    }

    public static TrackKind trackKind(
            io.github.kongweiguang.livekit.rtc.internal.proto.TrackKind kind) {
        return switch (kind) {
            case KIND_UNKNOWN -> TrackKind.UNKNOWN;
            case KIND_AUDIO -> TrackKind.AUDIO;
            case KIND_VIDEO -> TrackKind.VIDEO;
        };
    }

    public static TrackSource trackSource(
            io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource source) {
        return switch (source) {
            case SOURCE_UNKNOWN -> TrackSource.UNKNOWN;
            case SOURCE_CAMERA -> TrackSource.CAMERA;
            case SOURCE_MICROPHONE -> TrackSource.MICROPHONE;
            case SOURCE_SCREENSHARE -> TrackSource.SCREENSHARE;
            case SOURCE_SCREENSHARE_AUDIO -> TrackSource.SCREENSHARE_AUDIO;
        };
    }

    public static StreamState streamState(
            io.github.kongweiguang.livekit.rtc.internal.proto.StreamState state) {
        return switch (state) {
            case STATE_UNKNOWN -> StreamState.UNKNOWN;
            case STATE_ACTIVE -> StreamState.ACTIVE;
            case STATE_PAUSED -> StreamState.PAUSED;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature audioTrackFeature(
            AudioTrackFeature feature) {
        return switch (feature) {
            case TF_STEREO -> io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature.STEREO;
            case TF_NO_DTX -> io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature.NO_DTX;
            case TF_AUTO_GAIN_CONTROL ->
                    io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature.AUTO_GAIN_CONTROL;
            case TF_ECHO_CANCELLATION ->
                    io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature.ECHO_CANCELLATION;
            case TF_NOISE_SUPPRESSION ->
                    io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature.NOISE_SUPPRESSION;
            case TF_ENHANCED_NOISE_CANCELLATION ->
                    io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature.ENHANCED_NOISE_CANCELLATION;
            case TF_PRECONNECT_BUFFER ->
                    io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature.PRECONNECT_BUFFER;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature frameMetadataFeature(
            FrameMetadataFeature feature) {
        return switch (feature) {
            case FMF_USER_TIMESTAMP ->
                    io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature.USER_TIMESTAMP;
            case FMF_FRAME_ID ->
                    io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature.FRAME_ID;
            case FMF_USER_DATA ->
                    io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature.USER_DATA;
        };
    }

    public static ConnectionQuality connectionQuality(
            io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionQuality quality) {
        return switch (quality) {
            case QUALITY_POOR -> ConnectionQuality.POOR;
            case QUALITY_GOOD -> ConnectionQuality.GOOD;
            case QUALITY_EXCELLENT -> ConnectionQuality.EXCELLENT;
            case QUALITY_LOST -> ConnectionQuality.LOST;
        };
    }

    public static DataPacketKind dataPacketKind(
            io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketKind kind) {
        return switch (kind) {
            case KIND_LOSSY -> DataPacketKind.LOSSY;
            case KIND_RELIABLE -> DataPacketKind.RELIABLE;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.VideoQuality toProto(
            VideoQuality quality) {
        return switch (quality) {
            case LOW -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoQuality.VIDEO_QUALITY_LOW;
            case MEDIUM -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoQuality.VIDEO_QUALITY_MEDIUM;
            case HIGH -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoQuality.VIDEO_QUALITY_HIGH;
        };
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions toProto(
            TrackPublishOptions options) {
        io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions.Builder builder =
                io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublishOptions.newBuilder()
                        .setVideoCodec(toProto(options.videoCodec()))
                        .setDtx(options.dtx())
                        .setRed(options.red())
                        .setSimulcast(options.simulcast())
                        .setSource(toProto(options.source()))
                        .setPreconnectBuffer(options.preconnectBuffer())
                        .setVideoEncoder(toProto(options.videoEncoder()))
                        .setDegradationPreference(toProto(options.degradationPreference()));
        // Optional string fields must stay absent when unspecified: sending an
        // empty scalability_mode causes libwebrtc to apply an unsupported RTP
        // scalability mode and fail video publication.
        if (options.stream() != null && !options.stream().isEmpty()) {
            builder.setStream(options.stream());
        }
        if (options.scalabilityMode() != null && !options.scalabilityMode().isBlank()) {
            builder.setScalabilityMode(options.scalabilityMode());
        }
        for (io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature feature
                : options.frameMetadataFeatures()) {
            builder.addFrameMetadataFeatures(toProto(feature));
        }
        if (options.videoEncoding() != null) {
            builder.setVideoEncoding(
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoding.newBuilder()
                            .setMaxBitrate(options.videoEncoding().maxBitrate())
                            .setMaxFramerate(options.videoEncoding().maxFramerate())
                            .buildPartial());
        }
        if (options.audioEncoding() != null) {
            builder.setAudioEncoding(
                    io.github.kongweiguang.livekit.rtc.internal.proto.AudioEncoding.newBuilder()
                            .setMaxBitrate(options.audioEncoding().maxBitrate())
                            .buildPartial());
        }
        return builder.buildPartial();
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec toProto(
            VideoCodec codec) {
        return switch (codec) {
            case VP8 -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP8;
            case H264 -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.H264;
            case AV1 -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.AV1;
            case VP9 -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.VP9;
            case H265 -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec.H265;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend toProto(
            VideoEncoderBackend backend) {
        return switch (backend) {
            case AUTO -> io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend.ENCODER_BACKEND_AUTO;
            case SOFTWARE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend.ENCODER_BACKEND_SOFTWARE;
            case HARDWARE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend.ENCODER_BACKEND_HARDWARE;
            case NVENC ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend.ENCODER_BACKEND_NVENC;
            case VAAPI ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend.ENCODER_BACKEND_VAAPI;
            case VIDEOTOOLBOX ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend.ENCODER_BACKEND_VIDEOTOOLBOX;
            case PRE_ENCODED ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.VideoEncoderBackend.ENCODER_BACKEND_PRE_ENCODED;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.DegradationPreference toProto(
            DegradationPreference preference) {
        return switch (preference) {
            case BALANCED ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DegradationPreference.DEGRADATION_PREFERENCE_BALANCED;
            case MAINTAIN_FRAMERATE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DegradationPreference.DEGRADATION_PREFERENCE_MAINTAIN_FRAMERATE;
            case MAINTAIN_RESOLUTION ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DegradationPreference.DEGRADATION_PREFERENCE_MAINTAIN_RESOLUTION;
            case MAINTAIN_FRAMERATE_AND_RESOLUTION ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.DegradationPreference.DEGRADATION_PREFERENCE_MAINTAIN_FRAMERATE_AND_RESOLUTION;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource toProto(
            TrackSource source) {
        return switch (source) {
            case UNKNOWN ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_UNKNOWN;
            case CAMERA ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_CAMERA;
            case MICROPHONE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_MICROPHONE;
            case SCREENSHARE ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_SCREENSHARE;
            case SCREENSHARE_AUDIO ->
                    io.github.kongweiguang.livekit.rtc.internal.proto.TrackSource.SOURCE_SCREENSHARE_AUDIO;
        };
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.FrameMetadataFeature toProto(
            io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature feature) {
        return switch (feature) {
            case USER_TIMESTAMP -> FrameMetadataFeature.FMF_USER_TIMESTAMP;
            case FRAME_ID -> FrameMetadataFeature.FMF_FRAME_ID;
            case USER_DATA -> FrameMetadataFeature.FMF_USER_DATA;
        };
    }
}
