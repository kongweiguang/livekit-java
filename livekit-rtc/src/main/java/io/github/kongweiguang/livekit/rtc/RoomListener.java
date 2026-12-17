/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Observer for room lifecycle and metadata events.
 *
 * <p>All methods are default no-ops so applications only override what they
 * need. Callbacks run off the native control dispatcher, in per-room arrival
 * order, and listener exceptions are isolated from the state machine and from
 * other listeners.
 */
public interface RoomListener {

    /** Called once a connection has completed the readiness handshake. */
    default void onConnected(Room room) {
    }

    /** Called when the room disconnects, either locally or remotely. */
    default void onDisconnected(Room room, DisconnectReason reason) {
    }

    /** Called when the SDK starts attempting to reconnect. */
    default void onReconnecting(Room room) {
    }

    /** Called when a reconnect attempt succeeds. */
    default void onReconnected(Room room) {
    }

    /** Called whenever the connection state changes. */
    default void onConnectionStateChanged(Room room, ConnectionState state) {
    }

    /** Called when room information is refreshed by a room update event. */
    default void onRoomUpdated(Room room) {
    }

    /** Called when the room metadata changes; both values are non-null strings. */
    default void onRoomMetadataChanged(
            Room room, String oldMetadata, String newMetadata) {
    }

    /** Called when the local participant is moved to another room. */
    default void onMoved(Room room) {
    }

    /** Called when the native layer delivers a refreshed token. */
    default void onTokenRefreshed(Room room) {
    }
}
