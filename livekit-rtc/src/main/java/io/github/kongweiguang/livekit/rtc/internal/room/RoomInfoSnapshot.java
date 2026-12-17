/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import java.time.Duration;
import java.time.Instant;

/**
 * Immutable Java-only snapshot of room information.
 *
 * <p>Keeps protobuf {@code RoomInfo} values behind the internal boundary so
 * public accessors never expose generated protobuf types.
 */
public record RoomInfoSnapshot(
        String sid,
        String name,
        String metadata,
        int numParticipants,
        int numPublishers,
        Instant creationTime,
        boolean recording,
        Duration emptyTimeout,
        Duration departureTimeout) {

    public RoomInfoSnapshot {
        sid = sid == null ? "" : sid;
        name = name == null ? "" : name;
        metadata = metadata == null ? "" : metadata;
        creationTime = creationTime == null ? Instant.EPOCH : creationTime;
        emptyTimeout = emptyTimeout == null ? Duration.ZERO : emptyTimeout;
        departureTimeout = departureTimeout == null ? Duration.ZERO : departureTimeout;
    }

    public static RoomInfoSnapshot empty() {
        return new RoomInfoSnapshot(
                "", "", "", 0, 0, Instant.EPOCH, false, Duration.ZERO, Duration.ZERO);
    }

    public boolean hasSid() {
        return sid != null && !sid.isEmpty();
    }

    public RoomInfoSnapshot withMetadata(String newMetadata) {
        return new RoomInfoSnapshot(
                sid,
                name,
                newMetadata == null ? "" : newMetadata,
                numParticipants,
                numPublishers,
                creationTime,
                recording,
                emptyTimeout,
                departureTimeout);
    }

    public RoomInfoSnapshot withSid(String newSid) {
        return new RoomInfoSnapshot(
                newSid == null ? "" : newSid,
                name,
                metadata,
                numParticipants,
                numPublishers,
                creationTime,
                recording,
                emptyTimeout,
                departureTimeout);
    }
}
