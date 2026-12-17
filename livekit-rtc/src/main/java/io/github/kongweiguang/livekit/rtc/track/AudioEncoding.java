/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/**
 * Audio encoding parameters requested when publishing an audio track.
 *
 * @param maxBitrate maximum bitrate in bits per second
 */
public record AudioEncoding(long maxBitrate) {
}
