/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

/**
 * One transcription segment received from the room.
 *
 * @param id segment identifier
 * @param text transcribed text
 * @param startTime segment start time in milliseconds
 * @param endTime segment end time in milliseconds
 * @param isFinal whether this segment is final
 * @param language detected language code
 */
public record TranscriptionSegment(
        String id,
        String text,
        long startTime,
        long endTime,
        boolean isFinal,
        String language) {

    public TranscriptionSegment {
        id = id == null ? "" : id;
        text = text == null ? "" : text;
        language = language == null ? "" : language;
    }
}
