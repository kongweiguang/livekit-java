/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.internal.proto.EnableRemoteTrackPublicationRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackMuteRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetRemoteTrackPublicationQualityRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetSubscribedRequest;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.VideoQuality;

/**
 * Internal synchronous track/publication request helpers.
 *
 * <p>Kept in the internal package so public {@code track} classes never import
 * generated protobuf types. Every request borrows the handle through
 * {@code withNativeHandle} so a concurrent close cannot drop it mid-call.
 */
public final class TrackOperations {

    private TrackOperations() {
    }

    public static void muteLocalTrack(FfiRuntime runtime, LocalTrack track, boolean muted) {
        FfiResponse response = track.withNativeHandle(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setLocalTrackMute(LocalTrackMuteRequest.newBuilder()
                                .setTrackHandle(handleId)
                                .setMute(muted)
                                .buildPartial())
                        .buildPartial()));
        boolean resulting = muted;
        if (response != null
                && response.getMessageCase() == FfiResponse.MessageCase.LOCAL_TRACK_MUTE) {
            resulting = response.getLocalTrackMute().getMuted();
        }
        track.updateMuted(resulting);
    }

    public static void setRemoteTrackSubscribed(
            FfiRuntime runtime, RemoteTrackPublication publication, boolean subscribed) {
        publication.withNativeHandle(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setSetSubscribed(SetSubscribedRequest.newBuilder()
                                .setSubscribe(subscribed)
                                .setPublicationHandle(handleId)
                                .buildPartial())
                        .buildPartial()));
    }

    public static void setRemoteTrackEnabled(
            FfiRuntime runtime, RemoteTrackPublication publication, boolean enabled) {
        publication.withNativeHandle(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setEnableRemoteTrackPublication(
                                EnableRemoteTrackPublicationRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setEnabled(enabled)
                                        .buildPartial())
                        .buildPartial()));
    }

    public static void setRemoteTrackQuality(
            FfiRuntime runtime, RemoteTrackPublication publication, VideoQuality quality) {
        publication.withNativeHandle(handleId -> runtime.sendRequest(
                FfiRequest.newBuilder()
                        .setSetRemoteTrackPublicationQuality(
                                SetRemoteTrackPublicationQualityRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setQuality(DomainProtoMapping.toProto(quality))
                                        .buildPartial())
                        .buildPartial()));
    }
}
