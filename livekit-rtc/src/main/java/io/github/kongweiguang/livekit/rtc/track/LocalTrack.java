/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.room.TrackOperations;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;

/** Base type for locally published tracks. */
public abstract class LocalTrack extends Track {

    protected LocalTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }

    LocalTrack(FfiRuntime runtime, TrackSnapshot snapshot, long handleId) {
        super(runtime, snapshot, handleId);
    }

    /** Mutes the local track via a native {@code local_track_mute} request. */
    public void mute() {
        TrackOperations.muteLocalTrack(runtimeInternal(), this, true);
    }

    /** Unmutes the local track via a native {@code local_track_mute} request. */
    public void unmute() {
        TrackOperations.muteLocalTrack(runtimeInternal(), this, false);
    }
}
