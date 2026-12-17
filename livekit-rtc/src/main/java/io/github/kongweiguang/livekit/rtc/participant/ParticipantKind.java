/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

/** High-level kind of a room participant. */
public enum ParticipantKind {
    STANDARD,
    INGRESS,
    EGRESS,
    SIP,
    AGENT,
    CONNECTOR,
    BRIDGE
}
