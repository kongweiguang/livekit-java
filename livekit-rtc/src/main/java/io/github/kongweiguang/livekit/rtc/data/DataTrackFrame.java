/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable frame published on a data track.
 *
 * <p>Payload bytes are defensively copied on construction and on every read so
 * callers can never mutate a frame observed by another consumer.
 *
 * @param payload frame payload bytes
 * @param userTimestamp optional application-assigned timestamp, or {@code null}
 */
public record DataTrackFrame(byte[] payload, Long userTimestamp) {

    public DataTrackFrame {
        Objects.requireNonNull(payload, "payload");
        payload = payload.clone();
    }

    /** Defensive copy of the payload bytes. */
    @Override
    public byte[] payload() {
        return payload.clone();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof DataTrackFrame that)) {
            return false;
        }
        return Arrays.equals(payload, that.payload)
                && Objects.equals(userTimestamp, that.userTimestamp);
    }

    @Override
    public int hashCode() {
        return 31 * Arrays.hashCode(payload) + Objects.hashCode(userTimestamp);
    }
}
