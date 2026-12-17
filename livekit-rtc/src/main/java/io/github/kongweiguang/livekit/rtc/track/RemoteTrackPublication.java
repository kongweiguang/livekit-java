/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.room.TrackOperations;
import java.util.Objects;

/** Publication of a remote participant's track. */
public final class RemoteTrackPublication extends TrackPublication {

    private volatile boolean subscribed;
    private volatile boolean enabled = true;

    /** Internal SDK constructor used for connect snapshots and publish events. */
    public RemoteTrackPublication(Room room, TrackPublicationSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }

    @Override
    public RemoteTrack track() {
        Track current = super.track();
        return current == null ? null : (RemoteTrack) current;
    }

    public boolean isSubscribed() {
        return subscribed;
    }

    /**
     * Whether the current subscription is locally requested to receive media.
     * False when unsubscribed.
     */
    public boolean isEnabled() {
        return subscribed && enabled;
    }

    /** Requests subscription state change; server events update {@link #isSubscribed()}. */
    public void setSubscribed(boolean subscribed) {
        TrackOperations.setRemoteTrackSubscribed(runtimeInternal(), this, subscribed);
    }

    /**
     * Enables or disables media delivery for an already subscribed remote
     * track without renegotiation.
     *
     * @throws IllegalStateException if the track is not currently subscribed
     */
    public void setEnabled(boolean newEnabled) {
        if (!subscribed) {
            throw new IllegalStateException(
                    "Cannot set enabled on an unsubscribed track (sid=" + sid() + ")");
        }
        TrackOperations.setRemoteTrackEnabled(runtimeInternal(), this, newEnabled);
        this.enabled = newEnabled;
    }

    /**
     * Requests a simulcast layer for a subscribed simulcasted video track.
     *
     * @throws IllegalArgumentException if the publication is not a video track
     *     or is not simulcasted
     */
    public void setVideoQuality(VideoQuality quality) {
        Objects.requireNonNull(quality, "quality");
        if (kind() != TrackKind.VIDEO) {
            throw new IllegalArgumentException(
                    "setVideoQuality is only supported on video publications (sid=" + sid() + ")");
        }
        if (!simulcasted()) {
            throw new IllegalArgumentException(
                    "setVideoQuality requires a simulcasted publication (sid=" + sid() + ")");
        }
        TrackOperations.setRemoteTrackQuality(runtimeInternal(), this, quality);
    }

    /** Internal SDK plumbing: marks the publication subscribed with a new track. */
    public void markSubscribed() {
        this.subscribed = true;
        this.enabled = true;
    }

    /** Internal SDK plumbing: clears subscription state on unsubscribe/unpublish/disconnect. */
    public void markUnsubscribed() {
        this.subscribed = false;
    }
}
