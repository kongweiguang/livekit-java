/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.List;

/**
 * Transcription payload published to or received from a room.
 *
 * @param participantIdentity participant whose speech was transcribed
 * @param trackSid track the transcription belongs to
 * @param segments ordered transcription segments
 */
public record Transcription(
        String participantIdentity,
        String trackSid,
        List<TranscriptionSegment> segments) {

    public Transcription {
        participantIdentity = participantIdentity == null ? "" : participantIdentity;
        trackSid = trackSid == null ? "" : trackSid;
        segments = segments == null ? List.of() : List.copyOf(segments);
    }
}
