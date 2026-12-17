/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;

/** A local audio track. */
public final class LocalAudioTrack extends LocalTrack {

    /** Internal SDK constructor; applications obtain tracks from source factories in Phase 3. */
    public LocalAudioTrack(Room room, TrackSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }
}
