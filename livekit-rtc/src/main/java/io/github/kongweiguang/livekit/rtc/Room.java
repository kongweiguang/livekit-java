/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.internal.room.RoomEventNotifier;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomEventRouter;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomSessionStateMachine;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomStateAccess;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A LiveKit room session: connection lifecycle, metadata properties and event
 * listener registration.
 *
 * <p>The room owns a single native room handle per successful connection and
 * serializes every state transition and user callback on the runtime
 * application pool, preserving per-room event order while keeping the native
 * control dispatcher thread free of user code.
 */
public final class Room implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(Room.class);

    private final RoomSessionStateMachine stateMachine;
    private final CopyOnWriteArrayList<ListenerEntry> listeners = new CopyOnWriteArrayList<>();

    /** Creates a room backed by the process-wide FFI runtime. */
    public Room() {
        this(FfiRuntime.getInstance());
    }

    /**
     * Internal constructor for deterministic tests with an isolated runtime.
     */
    Room(FfiRuntime runtime) {
        this.stateMachine = new RoomSessionStateMachine(
                Objects.requireNonNull(runtime, "runtime"), new Notifier());
    }

    // ------------------------------------------------------------------
    // Connection lifecycle
    // ------------------------------------------------------------------

    public CompletableFuture<Void> connect(String url, String token) {
        return connect(url, token, RoomOptions.defaults());
    }

    public CompletableFuture<Void> connect(String url, String token, RoomOptions options) {
        Objects.requireNonNull(url, "url");
        Objects.requireNonNull(token, "token");
        return stateMachine.connect(url, token, options);
    }

    /** Idempotently requests a graceful disconnect. */
    public CompletableFuture<Void> disconnect() {
        return stateMachine.disconnect();
    }

    /**
     * Idempotent synchronous close: disconnects if connected, releases all
     * room-owned handles and resources, and never disposes the global runtime.
     */
    @Override
    public void close() {
        stateMachine.close();
    }

    public boolean isConnected() {
        return stateMachine.isConnected();
    }

    public ConnectionState connectionState() {
        return stateMachine.connectionState();
    }

    // ------------------------------------------------------------------
    // Metadata and info properties
    // ------------------------------------------------------------------

    /**
     * Resolves the room SID as soon as it is known (from the connect result or
     * a later room update event). The returned future is an independent copy,
     * so cancelling it never cancels the room's shared SID wait.
     */
    public CompletableFuture<String> sid() {
        return stateMachine.sid();
    }

    public String name() {
        return stateMachine.roomInfo().name();
    }

    public String metadata() {
        return stateMachine.roomInfo().metadata();
    }

    public int numParticipants() {
        return stateMachine.roomInfo().numParticipants();
    }

    public int numPublishers() {
        return stateMachine.roomInfo().numPublishers();
    }

    public Instant creationTime() {
        return stateMachine.roomInfo().creationTime();
    }

    public boolean isRecording() {
        return stateMachine.roomInfo().recording();
    }

    public Duration departureTimeout() {
        return stateMachine.roomInfo().departureTimeout();
    }

    public Duration emptyTimeout() {
        return stateMachine.roomInfo().emptyTimeout();
    }

    // ------------------------------------------------------------------
    // Listener registration
    // ------------------------------------------------------------------

    public AutoCloseable addListener(RoomListener listener) {
        Objects.requireNonNull(listener, "listener");
        ListenerEntry entry = new ListenerEntry(listener);
        listeners.add(entry);
        return () -> listeners.remove(entry);
    }

    public void removeListener(RoomListener listener) {
        Objects.requireNonNull(listener, "listener");
        for (ListenerEntry entry : listeners) {
            if (entry.listener == listener || entry.listener.equals(listener)) {
                listeners.remove(entry);
                break;
            }
        }
    }

    public AutoCloseable onConnected(Runnable callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onConnected(Room room) {
                callback.run();
            }
        });
    }

    public AutoCloseable onDisconnected(Consumer<DisconnectReason> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onDisconnected(Room room, DisconnectReason reason) {
                callback.accept(reason);
            }
        });
    }

    public AutoCloseable onReconnecting(Runnable callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onReconnecting(Room room) {
                callback.run();
            }
        });
    }

    public AutoCloseable onReconnected(Runnable callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onReconnected(Room room) {
                callback.run();
            }
        });
    }

    public AutoCloseable onConnectionStateChanged(Consumer<ConnectionState> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onConnectionStateChanged(Room room, ConnectionState state) {
                callback.accept(state);
            }
        });
    }

    public AutoCloseable onRoomMetadataChanged(BiConsumer<String, String> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onRoomMetadataChanged(
                    Room room, String oldMetadata, String newMetadata) {
                callback.accept(oldMetadata, newMetadata);
            }
        });
    }

    public AutoCloseable onRoomUpdated(Runnable callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onRoomUpdated(Room room) {
                callback.run();
            }
        });
    }

    // ------------------------------------------------------------------
    // Testing / internal hooks
    // ------------------------------------------------------------------

    /** Triggers a native reconnect/chaos scenario on the connected room. */
    public void simulateScenario(SimulateScenarioKind scenario) {
        stateMachine.simulateScenario(scenario);
    }

    /**
     * Internal extension hook for later SDK phases to register typed domain
     * event handlers without modifying the room state machine. Not intended
     * for application use.
     */
    public RoomEventRouter eventRouter() {
        return stateMachine.eventRouter();
    }

    /**
     * Internal read-mostly state view used by extension phases. Not intended
     * for application use.
     */
    public RoomStateAccess stateAccess() {
        return stateMachine;
    }

    RoomSessionStateMachine stateMachine() {
        return stateMachine;
    }

    private void dispatch(Consumer<RoomListener> invoker) {
        for (ListenerEntry entry : listeners) {
            try {
                invoker.accept(entry.listener);
            } catch (Throwable t) {
                LOGGER.warn("Room listener threw an exception; listener isolated", t);
            }
        }
    }

    private final class Notifier implements RoomEventNotifier {

        @Override
        public void connected() {
            dispatch(listener -> listener.onConnected(Room.this));
        }

        @Override
        public void disconnected(DisconnectReason reason) {
            dispatch(listener -> listener.onDisconnected(Room.this, reason));
        }

        @Override
        public void reconnecting() {
            dispatch(listener -> listener.onReconnecting(Room.this));
        }

        @Override
        public void reconnected() {
            dispatch(listener -> listener.onReconnected(Room.this));
        }

        @Override
        public void connectionStateChanged(ConnectionState state) {
            dispatch(listener -> listener.onConnectionStateChanged(Room.this, state));
        }

        @Override
        public void roomUpdated() {
            dispatch(listener -> listener.onRoomUpdated(Room.this));
        }

        @Override
        public void roomMetadataChanged(String oldMetadata, String newMetadata) {
            dispatch(listener ->
                    listener.onRoomMetadataChanged(Room.this, oldMetadata, newMetadata));
        }

        @Override
        public void moved() {
            dispatch(listener -> listener.onMoved(Room.this));
        }

        @Override
        public void tokenRefreshed() {
            dispatch(listener -> listener.onTokenRefreshed(Room.this));
        }
    }

    private static final class ListenerEntry {

        private final RoomListener listener;

        private ListenerEntry(RoomListener listener) {
            this.listener = listener;
        }
    }
}
