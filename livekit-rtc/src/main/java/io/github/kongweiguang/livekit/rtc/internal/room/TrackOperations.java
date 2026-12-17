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
 * Internal sync track/publication request helpers.
 *
 * <p>All handle borrowing routes through {@link DomainInternals} so public
 * track/publication types expose no lifecycle plumbing.
 */
public final class TrackOperations {

    private TrackOperations() {
    }

    public static void muteLocalTrack(FfiRuntime runtime, LocalTrack track, boolean muted) {
        FfiResponse response = DomainInternals.withTrackHandle(track, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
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
        DomainInternals.updateTrackMuted(track, resulting);
    }

    public static void setRemoteTrackSubscribed(
            FfiRuntime runtime, RemoteTrackPublication publication, boolean subscribed) {
        DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setSetSubscribed(SetSubscribedRequest.newBuilder()
                                .setSubscribe(subscribed)
                                .setPublicationHandle(handleId)
                                .buildPartial())
                        .buildPartial()));
    }

    public static void setRemoteTrackEnabled(
            FfiRuntime runtime, RemoteTrackPublication publication, boolean enabled) {
        DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setEnableRemoteTrackPublication(
                                EnableRemoteTrackPublicationRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setEnabled(enabled)
                                        .buildPartial())
                        .buildPartial()));
    }

    public static void setRemoteTrackQuality(
            FfiRuntime runtime, RemoteTrackPublication publication, VideoQuality quality) {
        DomainInternals.withPublicationHandle(publication, handleId ->
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setSetRemoteTrackPublicationQuality(
                                SetRemoteTrackPublicationQualityRequest.newBuilder()
                                        .setTrackPublicationHandle(handleId)
                                        .setQuality(DomainProtoMapping.toProto(quality))
                                        .buildPartial())
                        .buildPartial()));
    }
}
