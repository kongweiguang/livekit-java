/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.stats;

/**
 * Category of a WebRTC statistics sample, mirroring the oneof cases of
 * {@code livekit.proto.RtcStats}.
 */
public enum RtcStatsType {
    CODEC,
    INBOUND_RTP,
    OUTBOUND_RTP,
    REMOTE_INBOUND_RTP,
    REMOTE_OUTBOUND_RTP,
    MEDIA_SOURCE,
    MEDIA_PLAYOUT,
    PEER_CONNECTION,
    DATA_CHANNEL,
    TRANSPORT,
    CANDIDATE_PAIR,
    LOCAL_CANDIDATE,
    REMOTE_CANDIDATE,
    CERTIFICATE,
    STREAM,
    TRACK,
    UNKNOWN
}
