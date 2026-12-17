/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;
import java.util.function.Function;

/**
 * Internal bridge between the public root {@code Room} type and SDK
 * subpackages ({@code participant}, {@code track}, {@code audio}, {@code video},
 * {@code data}, {@code rpc}, {@code e2ee}).
 *
 * <p>{@code Room} registers a resolver for its session state machine from its
 * static initializer. Subpackages can then reach internal runtime/session hooks
 * while {@code Room}'s public method signatures remain completely free of
 * {@code internal.*} types.
 */
public final class RoomInternals {

    private static volatile Function<Room, RoomSessionStateMachine> stateMachineResolver;

    private RoomInternals() {
    }

    /** Called from {@code Room}'s static initializer; only one resolver is needed. */
    public static void registerStateMachineResolver(
            Function<Room, RoomSessionStateMachine> resolver) {
        stateMachineResolver = Objects.requireNonNull(resolver, "resolver");
    }

    public static RoomSessionStateMachine stateMachine(Room room) {
        Objects.requireNonNull(room, "room");
        Function<Room, RoomSessionStateMachine> resolver = stateMachineResolver;
        if (resolver == null) {
            throw new IllegalStateException("Room internals resolver has not been registered");
        }
        RoomSessionStateMachine stateMachine = resolver.apply(room);
        if (stateMachine == null) {
            throw new IllegalStateException("Room internals resolver returned null state machine");
        }
        return stateMachine;
    }

    public static RoomDomain domain(Room room) {
        return stateMachine(room).domain();
    }

    public static FfiRuntime runtime(Room room) {
        return stateMachine(room).runtime();
    }

    public static FfiHandle adoptHandle(Room room, long handleId) {
        return runtime(room).adoptHandle(handleId);
    }

    public static RoomEventRouter eventRouter(Room room) {
        return stateMachine(room).eventRouter();
    }

    public static RoomStateAccess stateAccess(Room room) {
        return stateMachine(room);
    }
}
