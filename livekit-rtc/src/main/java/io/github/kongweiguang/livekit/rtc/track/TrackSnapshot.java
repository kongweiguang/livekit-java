/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

/**
 * Immutable snapshot of track metadata decoded from the native layer.
 *
 * <p>Public only for cross-package construction inside the SDK; applications
 * receive {@link Track} instances through room events and publications.
 */
public record TrackSnapshot(
        String sid,
        String name,
        TrackKind kind,
        StreamState streamState,
        boolean muted) {

    public TrackSnapshot {
        sid = sid == null ? "" : sid;
        name = name == null ? "" : name;
        kind = kind == null ? TrackKind.UNKNOWN : kind;
        streamState = streamState == null ? StreamState.UNKNOWN : streamState;
    }
}
