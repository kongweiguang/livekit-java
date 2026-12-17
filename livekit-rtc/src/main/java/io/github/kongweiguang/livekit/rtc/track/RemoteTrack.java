/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;

/** Base type for remote subscribed tracks. */
public abstract class RemoteTrack extends Track {

    protected RemoteTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }
}
