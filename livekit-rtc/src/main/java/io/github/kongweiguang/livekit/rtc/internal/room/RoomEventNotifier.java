/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.ConnectionState;
import io.github.kongweiguang.livekit.rtc.DisconnectReason;

/**
 * Internal sink receiving lifecycle notifications from
 * {@link RoomSessionStateMachine}.
 *
 * <p>Invoked only on the room's serial application lane, so ordering is
 * preserved and the control dispatcher thread never runs user code. The public
 * {@code Room} aggregates its {@code RoomListener} list behind this interface.
 */
public interface RoomEventNotifier {

    void connected();

    void disconnected(DisconnectReason reason);

    void reconnecting();

    void reconnected();

    void connectionStateChanged(ConnectionState state);

    void roomUpdated();

    void roomMetadataChanged(String oldMetadata, String newMetadata);

    void moved();

    void tokenRefreshed();
}
