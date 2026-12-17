/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

/**
 * Process-wide lifecycle states of {@code FfiRuntime}.
 *
 * <p>Normal progression is {@code NEW -> RUNNING -> CLOSING -> CLOSED}.
 * A native panic or unrecoverable control ingress overflow moves a running
 * runtime to the terminal {@code FAILED} state; resource disposal may still be
 * performed afterwards without leaving that terminal state.
 */
public enum RuntimeState {
    NEW,
    RUNNING,
    CLOSING,
    CLOSED,
    FAILED
}
