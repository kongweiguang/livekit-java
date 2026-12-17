/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/**
 * Video encoding parameters requested when publishing a video track.
 *
 * @param maxBitrate maximum bitrate in bits per second
 * @param maxFramerate maximum frame rate in frames per second
 */
public record VideoEncoding(long maxBitrate, double maxFramerate) {
}
