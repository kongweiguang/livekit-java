/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFilter;
import io.github.kongweiguang.livekit.rtc.audio.AudioMixer;
import io.github.kongweiguang.livekit.rtc.audio.AudioProcessingModule;
import io.github.kongweiguang.livekit.rtc.audio.AudioResampler;
import io.github.kongweiguang.livekit.rtc.audio.AudioResamplerQuality;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.audio.FrameProcessor;
import io.github.kongweiguang.livekit.rtc.audio.NoiseCancellationOptions;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamHandler;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamReader;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.data.DataTrackFrame;
import io.github.kongweiguang.livekit.rtc.data.DataTrackInfo;
import io.github.kongweiguang.livekit.rtc.data.DataTrackStream;
import io.github.kongweiguang.livekit.rtc.data.LocalDataTrack;
import io.github.kongweiguang.livekit.rtc.data.PushFrameException;
import io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack;
import io.github.kongweiguang.livekit.rtc.data.SubscribeDataTrackException;
import io.github.kongweiguang.livekit.rtc.data.SendFileOptions;
import io.github.kongweiguang.livekit.rtc.data.SendTextOptions;
import io.github.kongweiguang.livekit.rtc.data.SipDTMF;
import io.github.kongweiguang.livekit.rtc.data.StreamBytesOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamException;
import io.github.kongweiguang.livekit.rtc.data.StreamTextOptions;
import io.github.kongweiguang.livekit.rtc.data.TextStreamHandler;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamReader;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.Transcription;
import io.github.kongweiguang.livekit.rtc.data.TranscriptionSegment;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEManager;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType;
import io.github.kongweiguang.livekit.rtc.e2ee.FrameCryptor;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyDerivationFunction;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProvider;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProviderOptions;
import io.github.kongweiguang.livekit.rtc.rpc.RpcCallInfo;
import io.github.kongweiguang.livekit.rtc.rpc.RpcError;
import io.github.kongweiguang.livekit.rtc.rpc.RpcHandler;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInterceptor;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInvocationData;
import io.github.kongweiguang.livekit.rtc.stats.RtcStats;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsType;
import io.github.kongweiguang.livekit.rtc.participant.ConnectionQuality;
import io.github.kongweiguang.livekit.rtc.participant.LocalParticipant;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKindDetail;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantSnapshot;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantState;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.AudioEncoding;
import io.github.kongweiguang.livekit.rtc.track.AudioTrackFeature;
import io.github.kongweiguang.livekit.rtc.track.DegradationPreference;
import io.github.kongweiguang.livekit.rtc.track.FrameMetadataFeature;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.ParticipantTrackPermission;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.Track;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackPublicationSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import io.github.kongweiguang.livekit.rtc.track.VideoEncoderBackend;
import io.github.kongweiguang.livekit.rtc.track.VideoEncoding;
import io.github.kongweiguang.livekit.rtc.track.VideoQuality;
import io.github.kongweiguang.livekit.rtc.video.AVSynchronizer;
import io.github.kongweiguang.livekit.rtc.video.EncodedFrameType;
import io.github.kongweiguang.livekit.rtc.video.EncodedRateControl;
import io.github.kongweiguang.livekit.rtc.video.EncodedVideoFrame;
import io.github.kongweiguang.livekit.rtc.video.EncodedVideoSource;
import io.github.kongweiguang.livekit.rtc.video.EncodedVideoSourceFeedback;
import io.github.kongweiguang.livekit.rtc.video.FrameMetadata;
import io.github.kongweiguang.livekit.rtc.video.VideoBufferType;
import io.github.kongweiguang.livekit.rtc.video.VideoFrame;
import io.github.kongweiguang.livekit.rtc.video.VideoFrameEvent;
import io.github.kongweiguang.livekit.rtc.video.VideoRotation;
import io.github.kongweiguang.livekit.rtc.video.VideoSource;
import io.github.kongweiguang.livekit.rtc.video.VideoStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Guards public API signatures against protobuf/JNA/internal type leakage. */
class PublicApiHygieneTest {

    private static final List<Class<?>> PUBLIC_CLASSES = List.of(
            Room.class,
            RoomOptions.class,
            RoomListener.class,
            RoomOptionsExtension.class,
            RtcConfiguration.class,
            ConnectionState.class,
            DisconnectReason.class,
            LiveKitException.class,
            ConnectException.class,
            FfiException.class,
            FfiPanicException.class,
            LiveKitRtc.class,
            SimulateScenarioKind.class,
            IceServer.class,
            ContinualGatheringPolicy.class,
            IceTransportType.class,
            PanicHandler.class,
            DataStreamOptions.class,
            Participant.class,
            LocalParticipant.class,
            RemoteParticipant.class,
            ParticipantKind.class,
            ParticipantKindDetail.class,
            ParticipantState.class,
            ConnectionQuality.class,
            ParticipantSnapshot.class,
            Track.class,
            LocalTrack.class,
            LocalAudioTrack.class,
            LocalVideoTrack.class,
            RemoteTrack.class,
            RemoteAudioTrack.class,
            RemoteVideoTrack.class,
            TrackPublication.class,
            LocalTrackPublication.class,
            RemoteTrackPublication.class,
            TrackKind.class,
            TrackSource.class,
            StreamState.class,
            VideoQuality.class,
            AudioTrackFeature.class,
            FrameMetadataFeature.class,
            VideoCodec.class,
            VideoEncoderBackend.class,
            DegradationPreference.class,
            VideoEncoding.class,
            AudioEncoding.class,
            TrackPublishOptions.class,
            ParticipantTrackPermission.class,
            TrackSnapshot.class,
            TrackPublicationSnapshot.class,
            DataPacket.class,
            DataPacketKind.class,
            DataPublishOptions.class,
            AudioFrame.class,
            AudioFrameEvent.class,
            NoiseCancellationOptions.class,
            AudioSource.class,
            AudioStream.class,
            AudioStream.Options.class,
            AudioProcessingModule.class,
            AudioFilter.class,
            FrameProcessor.class,
            AudioResampler.class,
            AudioResamplerQuality.class,
            AudioMixer.class,
            VideoBufferType.class,
            VideoRotation.class,
            EncodedFrameType.class,
            FrameMetadata.class,
            VideoFrame.class,
            VideoFrameEvent.class,
            VideoSource.class,
            VideoStream.class,
            VideoStream.Options.class,
            EncodedVideoFrame.class,
            EncodedRateControl.class,
            EncodedVideoSourceFeedback.class,
            EncodedVideoSource.class,
            AVSynchronizer.class,
            StreamException.class,
            DataTrackInfo.class,
            DataTrackFrame.class,
            PushFrameException.class,
            SubscribeDataTrackException.class,
            LocalDataTrack.class,
            RemoteDataTrack.class,
            DataTrackStream.class,
            DataTrackStream.Options.class,
            DataTrackStream.Options.Builder.class,
            E2EEManager.class,
            E2EEOptions.class,
            KeyProvider.class,
            KeyProviderOptions.class,
            KeyProviderOptions.Builder.class,
            FrameCryptor.class,
            EncryptionType.class,
            EncryptionState.class,
            KeyDerivationFunction.class,
            RtcStats.class,
            RtcStatsReport.class,
            RtcStatsType.class,
            TextStreamInfo.class,
            ByteStreamInfo.class,
            TextStreamHandler.class,
            ByteStreamHandler.class,
            TextStreamReader.class,
            ByteStreamReader.class,
            TextStreamWriter.class,
            ByteStreamWriter.class,
            SendTextOptions.class,
            SendTextOptions.Builder.class,
            StreamTextOptions.class,
            StreamTextOptions.Builder.class,
            SendFileOptions.class,
            SendFileOptions.Builder.class,
            StreamBytesOptions.class,
            StreamBytesOptions.Builder.class,
            TranscriptionSegment.class,
            Transcription.class,
            SipDTMF.class,
            RpcError.class,
            RpcError.ErrorCode.class,
            RpcInvocationData.class,
            RpcCallInfo.class,
            RpcHandler.class,
            RpcInterceptor.class,
            Room.TranscriptionCallback.class);

    @Test
    void publicSignaturesNeverExposeInternalProtobufOrJnaTypes() {
        for (Class<?> type : PUBLIC_CLASSES) {
            assertThat(type.getPackageName())
                    .startsWith("io.github.kongweiguang.livekit.rtc");
            assertThat(type.getPackageName())
                    .doesNotStartWith("io.github.kongweiguang.livekit.rtc.internal");
            for (Constructor<?> constructor : type.getConstructors()) {
                assertClean("constructor " + constructor, constructor.getGenericParameterTypes());
                assertClean("constructor throws " + constructor,
                        constructor.getGenericExceptionTypes());
            }
            for (Method method : type.getMethods()) {
                if (method.getDeclaringClass() == Object.class) {
                    continue;
                }
                assertClean(type.getSimpleName() + "." + method.getName(),
                        new Type[] {method.getGenericReturnType()});
                assertClean(type.getSimpleName() + "." + method.getName() + " params",
                        method.getGenericParameterTypes());
                assertClean(type.getSimpleName() + "." + method.getName() + " throws",
                        method.getGenericExceptionTypes());
            }
            for (Field field : type.getFields()) {
                assertClean(type.getSimpleName() + "." + field.getName(),
                        new Type[] {field.getGenericType()});
            }
        }
    }

    @Test
    void roomDoesNotExposeInternalHooksAsPublicMethods() throws Exception {
        List<String> publicMethodNames = Arrays.stream(Room.class.getMethods())
                .map(Method::getName)
                .toList();
        assertThat(publicMethodNames)
                .doesNotContain("eventRouter", "stateAccess", "stateMachine", "domain");
        assertThat(Modifier.isPublic(Room.class.getMethod("localParticipant").getModifiers()))
                .isTrue();
        assertThat(Modifier.isPublic(Room.class.getMethod("remoteParticipants").getModifiers()))
                .isTrue();
    }

    private static void assertClean(String location, Type[] types) {
        for (Type type : types) {
            String name = type.getTypeName();
            assertThat(name)
                    .as(location + " must not expose internal type " + name)
                    .doesNotContain("io.github.kongweiguang.livekit.rtc.internal.");
            assertThat(name)
                    .as(location + " must not expose protobuf type " + name)
                    .doesNotContain("com.google.protobuf.");
            assertThat(name)
                    .as(location + " must not expose JNA type " + name)
                    .doesNotContain("com.sun.jna.");
        }
    }
}
