/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.ConnectionState;
import io.github.kongweiguang.livekit.rtc.RoomOptions;
import io.github.kongweiguang.livekit.rtc.internal.resource.RoomResourceRegistry;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;

/**
 * Read-mostly view of the active room session supplied to internal event sinks
 * and future runtime extensions.
 *
 * <p>The session generation is the fencing token from Red Line 7: callbacks
 * carrying an older generation must discard late events and their owned native
 * handles instead of mutating the current session.
 */
public interface RoomStateAccess {

    FfiRuntime runtime();

    /** Monotonic session generation incremented on every connect attempt. */
    long generation();

    /** Native room handle id, or {@code 0} when no session is active. */
    long roomHandleId();

    ConnectionState connectionState();

    boolean isConnected();

    /** Registry owning child resources of the current session. */
    RoomResourceRegistry resources();

    RoomInfoSnapshot roomInfo();

    String url();

    String token();

    RoomOptions options();

    /** Registers a child resource with the current session's registry. */
    default AutoCloseable registerResource(AutoCloseable resource) {
        return resources().register(resource);
    }
}
