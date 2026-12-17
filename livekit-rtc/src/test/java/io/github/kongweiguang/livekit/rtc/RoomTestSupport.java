/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;

/** Test-only bridge to construct a {@link Room} with an isolated runtime. */
public final class RoomTestSupport {

    private RoomTestSupport() {
    }

    public static Room room(FfiRuntime runtime) {
        return new Room(runtime);
    }
}
