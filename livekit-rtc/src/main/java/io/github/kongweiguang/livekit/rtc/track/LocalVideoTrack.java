/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;

/** A local video track. */
public final class LocalVideoTrack extends LocalTrack {

    /** Internal SDK constructor; applications obtain tracks from source factories in Phase 4. */
    public LocalVideoTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }
}
