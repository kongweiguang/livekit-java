/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Marker interface for optional room-option extensions added by later SDK
 * phases (for example E2EE options in Phase 5B).
 *
 * <p>Keeping the extension as an opaque marker lets {@link RoomOptions.Builder}
 * accept future option groups without changing existing builder methods or
 * leaking protobuf types into the public API.
 */
public interface RoomOptionsExtension {
}
