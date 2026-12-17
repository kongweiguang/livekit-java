/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;

/** A subscribed remote video track. */
public final class RemoteVideoTrack extends RemoteTrack {

    /** Internal SDK constructor used when handling {@code track_subscribed}. */
    public RemoteVideoTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }
}
