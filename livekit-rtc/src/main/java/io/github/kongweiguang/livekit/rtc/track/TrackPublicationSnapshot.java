/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import java.util.List;

/**
 * Immutable snapshot of track publication metadata decoded from the native
 * layer.
 *
 * <p>Public only for cross-package construction inside the SDK; applications
 * read the same values through {@link TrackPublication} accessors.
 */
public record TrackPublicationSnapshot(
        String sid,
        String name,
        TrackKind kind,
        TrackSource source,
        boolean simulcasted,
        int width,
        int height,
        String mimeType,
        boolean muted,
        List<AudioTrackFeature> audioFeatures,
        List<FrameMetadataFeature> frameMetadataFeatures) {

    public TrackPublicationSnapshot {
        sid = sid == null ? "" : sid;
        name = name == null ? "" : name;
        kind = kind == null ? TrackKind.UNKNOWN : kind;
        source = source == null ? TrackSource.UNKNOWN : source;
        mimeType = mimeType == null ? "" : mimeType;
        audioFeatures = audioFeatures == null ? List.of() : List.copyOf(audioFeatures);
        frameMetadataFeatures = frameMetadataFeatures == null
                ? List.of()
                : List.copyOf(frameMetadataFeatures);
    }
}
