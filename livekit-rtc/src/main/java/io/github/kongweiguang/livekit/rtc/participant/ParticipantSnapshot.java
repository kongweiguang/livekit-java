/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable snapshot of participant metadata decoded from the native layer.
 *
 * <p>Kept public only so the internal room layer can construct participants
 * without exposing protobuf types on public class signatures.
 */
public record ParticipantSnapshot(
        String sid,
        String name,
        String identity,
        String metadata,
        Map<String, String> attributes,
        ParticipantKind kind,
        List<ParticipantKindDetail> kindDetails,
        ParticipantState state,
        DisconnectReason disconnectReason) {

    public ParticipantSnapshot {
        sid = sid == null ? "" : sid;
        name = name == null ? "" : name;
        identity = identity == null ? "" : identity;
        metadata = metadata == null ? "" : metadata;
        attributes = attributes == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
        kind = kind == null ? ParticipantKind.STANDARD : kind;
        kindDetails = kindDetails == null ? List.of() : List.copyOf(kindDetails);
        state = state == null ? ParticipantState.JOINED : state;
        disconnectReason = disconnectReason == null ? DisconnectReason.UNKNOWN : disconnectReason;
    }
}
