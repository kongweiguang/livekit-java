/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;

/**
 * SIP DTMF event received from a room data packet.
 *
 * @param code DTMF numeric code
 * @param digit DTMF digit string (may be empty for pure numeric signals)
 * @param participant sender participant, or {@code null} when the sender is unknown
 */
public record SipDTMF(int code, String digit, RemoteParticipant participant) {

    public SipDTMF {
        digit = digit == null ? "" : digit;
    }
}
