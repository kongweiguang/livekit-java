/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Deterministic chaos/testing scenarios supported by the native FFI runtime.
 *
 * <p>Complete mapping of the native {@code SimulateScenarioKind} values.
 */
public enum SimulateScenarioKind {
    /** Closes the signal channel locally so the engine attempts a resume. */
    SIGNAL_RECONNECT,
    SPEAKER,
    NODE_FAILURE,
    SERVER_LEAVE,
    MIGRATION,
    FORCE_TCP,
    FORCE_TLS,
    /** Triggers a full reconnect that rebuilds the session and republishes tracks. */
    FULL_RECONNECT,
    /** Drops the signaling connection during the next resume, forcing escalation. */
    DISCONNECT_SIGNAL_ON_RESUME
}
