/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import java.util.Arrays;
import java.util.Objects;

/**
 * Optional per-frame metadata carried by the video pipeline.
 *
 * <p>All fields mirror {@code livekit.proto.FrameMetadata}; {@code null} means
 * the optional protobuf field was absent. The byte array is copied on
 * construction and on access so callers cannot mutate frame metadata after
 * publication.
 */
public record FrameMetadata(Long userTimestamp, Integer frameId, byte[] userData) {

    public FrameMetadata {
        if (userData != null) {
            userData = userData.clone();
        }
    }

    @Override
    public byte[] userData() {
        return userData == null ? null : userData.clone();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof FrameMetadata that)) {
            return false;
        }
        return Objects.equals(userTimestamp, that.userTimestamp)
                && Objects.equals(frameId, that.frameId)
                && Arrays.equals(userData, that.userData);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(userTimestamp, frameId);
        return 31 * result + Arrays.hashCode(userData);
    }

    @Override
    public String toString() {
        return "FrameMetadata{userTimestamp=" + userTimestamp
                + ", frameId=" + frameId
                + ", userDataLength=" + (userData == null ? 0 : userData.length)
                + '}';
    }
}
