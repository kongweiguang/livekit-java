/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;

/** A subscribed remote audio track. */
public final class RemoteAudioTrack extends RemoteTrack {

    /** Internal SDK constructor used when handling {@code track_subscribed}. */
    public RemoteAudioTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }
}
