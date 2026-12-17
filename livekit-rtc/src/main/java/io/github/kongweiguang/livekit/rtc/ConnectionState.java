/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Public connection lifecycle state of a {@link Room}.
 *
 * <p>Mirrors the native FFI connection states without exposing protobuf enums.
 * {@link #UNKNOWN} is a safe fallback for unrecognized values received from a
 * newer native library.
 */
public enum ConnectionState {
    DISCONNECTED,
    CONNECTED,
    RECONNECTING,
    UNKNOWN
}
