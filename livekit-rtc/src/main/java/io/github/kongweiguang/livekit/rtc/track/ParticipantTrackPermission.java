/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import java.util.List;
import java.util.Objects;

/**
 * Subscription permission entry for one participant identity.
 *
 * @param participantIdentity identity this permission applies to
 * @param allowAll whether all tracks of that participant may be subscribed
 * @param allowedTrackSids explicit track SIDs when {@code allowAll} is false
 */
public record ParticipantTrackPermission(
        String participantIdentity,
        boolean allowAll,
        List<String> allowedTrackSids) {

    public ParticipantTrackPermission {
        Objects.requireNonNull(participantIdentity, "participantIdentity");
        allowedTrackSids = allowedTrackSids == null ? List.of() : List.copyOf(allowedTrackSids);
    }

    public ParticipantTrackPermission(String participantIdentity, boolean allowAll) {
        this(participantIdentity, allowAll, List.of());
    }
}
