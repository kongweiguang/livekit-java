/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

/**
 * Terminal ownership states of a native {@code FfiOwnedHandle}.
 *
 * <p>A handle starts {@link #OWNED} and may transition exactly once to one of
 * the three terminal states:
 * <ul>
 *   <li>{@link #CLOSED}: released through {@code livekit_ffi_drop_handle}.</li>
 *   <li>{@link #CONSUMED}: ownership moved to Rust via a {@code take_handle}
 *       request, so no further drop is allowed.</li>
 *   <li>{@link #INVALIDATED}: the process-wide FFI runtime is being disposed;
 *       all handles become invalid without an individual drop call.</li>
 * </ul>
 */
public enum HandleState {
    OWNED,
    CLOSED,
    CONSUMED,
    INVALIDATED
}
