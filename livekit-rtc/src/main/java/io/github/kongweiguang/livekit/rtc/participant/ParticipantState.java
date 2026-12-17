/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

/** Connection lifecycle state of a participant as reported by the server. */
public enum ParticipantState {
    JOINING,
    JOINED,
    ACTIVE,
    DISCONNECTED
}
