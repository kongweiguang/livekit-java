/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * ICE transport policy used when gathering candidates.
 */
public enum IceTransportType {
    /** Only relay candidates are gathered. */
    RELAY,
    /** Host candidates are omitted, allowing reflexive/relay candidates. */
    NOHOST,
    /** All candidate types are gathered. */
    ALL
}
