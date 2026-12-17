/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.data.ByteStreamHandler;
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.SipDTMF;
import io.github.kongweiguang.livekit.rtc.data.TextStreamHandler;
import io.github.kongweiguang.livekit.rtc.data.TranscriptionSegment;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomDomain;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomEventNotifier;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomEventRouter;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomSessionStateMachine;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomStateAccess;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.SerialExecutor;
import io.github.kongweiguang.livekit.rtc.participant.ConnectionQuality;
import io.github.kongweiguang.livekit.rtc.participant.LocalParticipant;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.rpc.RpcHandler;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInvocationData;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A LiveKit room session: connection lifecycle, participants, tracks,
 * publications, data packets, metadata properties and event listener
 * registration.
 *
 * <p>The room owns a single native room handle per successful connection and
 * serializes every state transition, domain projection update and user callback
 * on the room's serial application lane, preserving per-room event order while
 * keeping the native control dispatcher thread free of user code.
 */
public final class Room implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(Room.class);

    static {
        // Register the internal bridge from Room's static initializer so public
        // subpackages can reach session hooks without internal types appearing
        // on Room's public API.
        RoomInternals.registerStateMachineResolver(Room::stateMachine);
    }

    private final RoomSessionStateMachine stateMachine;
    private final RoomDomain domain;
    private final SerialExecutor callbackLane;
    private final CopyOnWriteArrayList<ListenerEntry> listeners = new CopyOnWriteArrayList<>();

    /** Creates a room backed by the process-wide FFI runtime. */
    public Room() {
        this(FfiRuntime.getInstance());
    }

    /**
     * Internal constructor for deterministic tests with an isolated runtime.
     */
    Room(FfiRuntime runtime) {
        Objects.requireNonNull(runtime, "runtime");
        // User listeners never run on the native control dispatcher or the
        // room state mutation lane; they run on their own ordered application
        // lane so blocking inside a listener can never deadlock state updates
        // or public future completion.
        this.callbackLane = runtime.newSerialExecutor();
        Notifier notifier = new Notifier();
        this.stateMachine = new RoomSessionStateMachine(runtime, notifier);
        this.domain = new RoomDomain(this, stateMachine, notifier);
        this.stateMachine.bindDomain(domain);
        this.stateMachine.eventRouter().register(domain);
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

    /** Fetches session-wide publisher/subscriber RTC statistics. */
    public CompletableFuture<io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport> getRtcStats() {
        return stateMachine.getRtcStats();
    }

    /**
     * Asks the native layer to prepare a direct region connection for the
     * given URL and token before a later {@link #connect(String, String)} call.
     */
    public CompletableFuture<Void> prepareConnection(String url, String token) {
        return stateMachine.prepareConnection(url, token);
    }

    // ------------------------------------------------------------------
    // Domain views
    // ------------------------------------------------------------------

    /**
     * Returns the local participant.
     *
     * @throws IllegalStateException if the room is not connected
     */
    public LocalParticipant localParticipant() {
        return domain.localParticipant();
    }

    /**
     * Returns an unmodifiable snapshot of remote participants keyed by
     * identity.
     */
    public Map<String, RemoteParticipant> remoteParticipants() {
        return domain.remoteParticipants();
    }

    /** Returns the room-scoped end-to-end encryption manager. */
    public io.github.kongweiguang.livekit.rtc.e2ee.E2EEManager e2eeManager() {
        return domain.e2eeManager();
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

    public AutoCloseable onParticipantConnected(Consumer<RemoteParticipant> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onParticipantConnected(Room room, RemoteParticipant participant) {
                callback.accept(participant);
            }
        });
    }

    public AutoCloseable onParticipantDisconnected(Consumer<RemoteParticipant> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onParticipantDisconnected(Room room, RemoteParticipant participant) {
                callback.accept(participant);
            }
        });
    }

    public AutoCloseable onLocalTrackPublished(
            BiConsumer<LocalTrackPublication, LocalTrack> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onLocalTrackPublished(
                    Room room, LocalTrackPublication publication, LocalTrack track) {
                callback.accept(publication, track);
            }
        });
    }

    public AutoCloseable onLocalTrackUnpublished(Consumer<LocalTrackPublication> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onLocalTrackUnpublished(
                    Room room, LocalTrackPublication publication) {
                callback.accept(publication);
            }
        });
    }

    public AutoCloseable onLocalTrackSubscribed(Consumer<LocalTrack> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onLocalTrackSubscribed(Room room, LocalTrack track) {
                callback.accept(track);
            }
        });
    }

    public AutoCloseable onTrackPublished(
            BiConsumer<RemoteTrackPublication, RemoteParticipant> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onTrackPublished(
                    Room room, RemoteTrackPublication publication, RemoteParticipant participant) {
                callback.accept(publication, participant);
            }
        });
    }

    public AutoCloseable onTrackUnpublished(
            BiConsumer<RemoteTrackPublication, RemoteParticipant> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onTrackUnpublished(
                    Room room, RemoteTrackPublication publication, RemoteParticipant participant) {
                callback.accept(publication, participant);
            }
        });
    }

    public AutoCloseable onTrackSubscribed(TrackSubscribedCallback callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onTrackSubscribed(
                    Room room,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant participant) {
                callback.onTrackSubscribed(track, publication, participant);
            }
        });
    }

    public AutoCloseable onTrackUnsubscribed(TrackUnsubscribedCallback callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onTrackUnsubscribed(
                    Room room,
                    RemoteTrack track,
                    RemoteTrackPublication publication,
                    RemoteParticipant participant) {
                callback.onTrackUnsubscribed(track, publication, participant);
            }
        });
    }

    public AutoCloseable onTrackMuted(
            BiConsumer<Participant, TrackPublication> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onTrackMuted(
                    Room room, Participant participant, TrackPublication publication) {
                callback.accept(participant, publication);
            }
        });
    }

    public AutoCloseable onTrackUnmuted(
            BiConsumer<Participant, TrackPublication> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onTrackUnmuted(
                    Room room, Participant participant, TrackPublication publication) {
                callback.accept(participant, publication);
            }
        });
    }

    public AutoCloseable onActiveSpeakersChanged(Consumer<List<Participant>> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onActiveSpeakersChanged(Room room, List<Participant> activeSpeakers) {
                callback.accept(activeSpeakers);
            }
        });
    }

    public AutoCloseable onParticipantPermissionsChanged(Consumer<Participant> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onParticipantPermissionsChanged(Room room, Participant participant) {
                callback.accept(participant);
            }
        });
    }

    public AutoCloseable onConnectionQualityChanged(
            BiConsumer<Participant, ConnectionQuality> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onConnectionQualityChanged(
                    Room room, Participant participant, ConnectionQuality quality) {
                callback.accept(participant, quality);
            }
        });
    }

    /** Registers a lambda callback for remote data track publications. */
    public AutoCloseable onDataTrackPublished(
            Consumer<io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onDataTrackPublished(
                    Room room, io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack track) {
                callback.accept(track);
            }
        });
    }

    /** Registers a lambda callback for remote data track removals by SID. */
    public AutoCloseable onDataTrackUnpublished(Consumer<String> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onDataTrackUnpublished(Room room, String sid) {
                callback.accept(sid);
            }
        });
    }

    public AutoCloseable onE2eeStateChanged(
            BiConsumer<Participant, EncryptionState> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onE2eeStateChanged(
                    Room room, Participant participant, EncryptionState state) {
                callback.accept(participant, state);
            }
        });
    }

    public AutoCloseable onParticipantEncryptionStatusChanged(
            BiConsumer<Participant, Boolean> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onParticipantEncryptionStatusChanged(
                    Room room, Participant participant, boolean isEncrypted) {
                callback.accept(participant, isEncrypted);
            }
        });
    }

    public AutoCloseable onDataReceived(Consumer<DataPacket> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onDataReceived(Room room, DataPacket packet) {
                callback.accept(packet);
            }
        });
    }

    /** Registers a handler for incoming text streams on {@code topic}. */
    public void registerTextStreamHandler(String topic, TextStreamHandler handler) {
        RoomInternals.domain(this).dataStreams().registerTextStreamHandler(topic, handler);
    }

    public void unregisterTextStreamHandler(String topic) {
        RoomInternals.domain(this).dataStreams().unregisterTextStreamHandler(topic);
    }

    /** Registers a handler for incoming byte streams on {@code topic}. */
    public void registerByteStreamHandler(String topic, ByteStreamHandler handler) {
        RoomInternals.domain(this).dataStreams().registerByteStreamHandler(topic, handler);
    }

    public void unregisterByteStreamHandler(String topic) {
        RoomInternals.domain(this).dataStreams().unregisterByteStreamHandler(topic);
    }

    /** Registers a handler for an incoming RPC method on the local participant. */
    public void registerRpcMethod(String methodName, RpcHandler handler) {
        localParticipant().registerRpcMethod(methodName, handler);
    }

    /** Ergonomic synchronous RPC handler registration on the local participant. */
    public void registerRpcMethodSync(
            String methodName, Function<RpcInvocationData, String> handler) {
        localParticipant().registerRpcMethodSync(methodName, handler);
    }

    public void unregisterRpcMethod(String methodName) {
        localParticipant().unregisterRpcMethod(methodName);
    }

    /** Ergonomic lambda subscription for transcription events. */
    public AutoCloseable onTranscriptionReceived(TranscriptionCallback callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onTranscriptionReceived(
                    Room room,
                    List<TranscriptionSegment> segments,
                    Participant participant,
                    TrackPublication publication) {
                callback.onTranscriptionReceived(room, segments, participant, publication);
            }
        });
    }

    /** Ergonomic lambda subscription for SIP DTMF events. */
    public AutoCloseable onSipDtmfReceived(Consumer<SipDTMF> callback) {
        Objects.requireNonNull(callback, "callback");
        return addListener(new RoomListener() {
            @Override
            public void onSipDtmfReceived(Room room, SipDTMF dtmf) {
                callback.accept(dtmf);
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

    /** Package-private extension hook retained for lifecycle tests. */
    RoomEventRouter eventRouter() {
        return stateMachine.eventRouter();
    }

    /** Package-private read-only state view retained for lifecycle tests. */
    RoomStateAccess stateAccess() {
        return stateMachine;
    }

    RoomSessionStateMachine stateMachine() {
        return stateMachine;
    }

    RoomDomain domain() {
        return domain;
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

    private void notifyListeners(Consumer<RoomListener> invoker) {
        callbackLane.execute(() -> dispatch(invoker));
    }

    /** Ergonomic callback for {@link RoomListener#onTrackSubscribed}. */
    @FunctionalInterface
    public interface TrackSubscribedCallback {
        void onTrackSubscribed(
                RemoteTrack track,
                RemoteTrackPublication publication,
                RemoteParticipant participant);
    }

    /** Ergonomic callback for {@link RoomListener#onTrackUnsubscribed}. */
    @FunctionalInterface
    public interface TrackUnsubscribedCallback {
        void onTrackUnsubscribed(
                RemoteTrack track,
                RemoteTrackPublication publication,
                RemoteParticipant participant);
    }

    /** Ergonomic callback for {@link RoomListener#onTranscriptionReceived}. */
    @FunctionalInterface
    public interface TranscriptionCallback {
        void onTranscriptionReceived(
                Room room,
                List<TranscriptionSegment> segments,
                Participant participant,
                TrackPublication publication);
    }

    private final class Notifier implements RoomEventNotifier {

        @Override
        public void connected() {
            notifyListeners(listener -> listener.onConnected(Room.this));
        }

        @Override
        public void disconnected(DisconnectReason reason) {
            notifyListeners(listener -> listener.onDisconnected(Room.this, reason));
        }

        @Override
        public void reconnecting() {
            notifyListeners(listener -> listener.onReconnecting(Room.this));
        }

        @Override
        public void reconnected() {
            notifyListeners(listener -> listener.onReconnected(Room.this));
        }

        @Override
        public void connectionStateChanged(ConnectionState state) {
            notifyListeners(listener -> listener.onConnectionStateChanged(Room.this, state));
        }

        @Override
        public void roomUpdated() {
            notifyListeners(listener -> listener.onRoomUpdated(Room.this));
        }

        @Override
        public void roomMetadataChanged(String oldMetadata, String newMetadata) {
            notifyListeners(listener ->
                    listener.onRoomMetadataChanged(Room.this, oldMetadata, newMetadata));
        }

        @Override
        public void moved() {
            notifyListeners(listener -> listener.onMoved(Room.this));
        }

        @Override
        public void tokenRefreshed() {
            notifyListeners(listener -> listener.onTokenRefreshed(Room.this));
        }

        @Override
        public void participantConnected(RemoteParticipant participant) {
            notifyListeners(listener -> listener.onParticipantConnected(Room.this, participant));
        }

        @Override
        public void participantDisconnected(RemoteParticipant participant) {
            notifyListeners(listener -> listener.onParticipantDisconnected(Room.this, participant));
        }

        @Override
        public void participantActive(RemoteParticipant participant) {
            notifyListeners(listener -> listener.onParticipantActive(Room.this, participant));
        }

        @Override
        public void localTrackPublished(LocalTrackPublication publication, LocalTrack track) {
            notifyListeners(listener -> listener.onLocalTrackPublished(
                    Room.this, publication, track));
        }

        @Override
        public void localTrackUnpublished(LocalTrackPublication publication) {
            callbackLane.execute(() -> {
                try {
                    dispatch(listener -> listener.onLocalTrackUnpublished(Room.this, publication));
                } finally {
                    // Clear the publication's track reference only after user
                    // listeners observed it; state map removal already happened
                    // on the state lane before this callback was queued.
                    DomainInternals.clearPublicationTrack(publication);
                }
            });
        }

        @Override
        public void localTrackRepublished(
                LocalTrackPublication publication, String previousSid) {
            notifyListeners(listener -> listener.onLocalTrackRepublished(
                    Room.this, publication, previousSid));
        }

        @Override
        public void localTrackSubscribed(LocalTrack track) {
            notifyListeners(listener -> listener.onLocalTrackSubscribed(Room.this, track));
        }

        @Override
        public void trackPublished(
                RemoteTrackPublication publication, RemoteParticipant participant) {
            notifyListeners(listener -> listener.onTrackPublished(
                    Room.this, publication, participant));
        }

        @Override
        public void trackUnpublished(
                RemoteTrackPublication publication, RemoteParticipant participant) {
            notifyListeners(listener -> listener.onTrackUnpublished(
                    Room.this, publication, participant));
        }

        @Override
        public void trackSubscribed(
                RemoteTrack track,
                RemoteTrackPublication publication,
                RemoteParticipant participant) {
            notifyListeners(listener -> listener.onTrackSubscribed(
                    Room.this, track, publication, participant));
        }

        @Override
        public void trackUnsubscribed(
                RemoteTrack track,
                RemoteTrackPublication publication,
                RemoteParticipant participant) {
            notifyListeners(listener -> listener.onTrackUnsubscribed(
                    Room.this, track, publication, participant));
        }

        @Override
        public void trackSubscriptionFailed(
                RemoteParticipant participant, String trackSid, String error) {
            notifyListeners(listener -> listener.onTrackSubscriptionFailed(
                    Room.this, participant, trackSid, error));
        }

        @Override
        public void trackMuted(Participant participant, TrackPublication publication) {
            notifyListeners(listener -> listener.onTrackMuted(Room.this, participant, publication));
        }

        @Override
        public void trackUnmuted(Participant participant, TrackPublication publication) {
            notifyListeners(listener -> listener.onTrackUnmuted(Room.this, participant, publication));
        }

        @Override
        public void activeSpeakersChanged(List<Participant> activeSpeakers) {
            notifyListeners(listener -> listener.onActiveSpeakersChanged(Room.this, activeSpeakers));
        }

        @Override
        public void participantMetadataChanged(
                Participant participant, String oldMetadata, String newMetadata) {
            notifyListeners(listener -> listener.onParticipantMetadataChanged(
                    Room.this, participant, oldMetadata, newMetadata));
        }

        @Override
        public void participantNameChanged(
                Participant participant, String oldName, String newName) {
            notifyListeners(listener -> listener.onParticipantNameChanged(
                    Room.this, participant, oldName, newName));
        }

        @Override
        public void participantAttributesChanged(
                Participant participant, Map<String, String> changedAttributes) {
            notifyListeners(listener -> listener.onParticipantAttributesChanged(
                    Room.this, participant, changedAttributes));
        }

        @Override
        public void participantPermissionsChanged(Participant participant) {
            notifyListeners(listener -> listener.onParticipantPermissionsChanged(Room.this, participant));
        }

        @Override
        public void connectionQualityChanged(
                Participant participant, ConnectionQuality quality) {
            notifyListeners(listener -> listener.onConnectionQualityChanged(
                    Room.this, participant, quality));
        }

        @Override
        public void e2eeStateChanged(Participant participant, EncryptionState state) {
            notifyListeners(listener -> listener.onE2eeStateChanged(Room.this, participant, state));
        }

        @Override
        public void participantEncryptionStatusChanged(
                Participant participant, boolean isEncrypted) {
            notifyListeners(listener -> listener.onParticipantEncryptionStatusChanged(
                    Room.this, participant, isEncrypted));
        }

        @Override
        public void dataTrackPublished(
                io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack track) {
            notifyListeners(listener -> listener.onDataTrackPublished(Room.this, track));
        }

        @Override
        public void dataTrackUnpublished(String sid) {
            notifyListeners(listener -> listener.onDataTrackUnpublished(Room.this, sid));
        }

        @Override
        public void dataReceived(DataPacket packet) {
            notifyListeners(listener -> listener.onDataReceived(Room.this, packet));
        }

        @Override
        public void transcriptionReceived(
                List<TranscriptionSegment> segments,
                Participant participant,
                TrackPublication publication) {
            notifyListeners(listener -> listener.onTranscriptionReceived(
                    Room.this, segments, participant, publication));
        }

        @Override
        public void sipDtmfReceived(SipDTMF dtmf) {
            notifyListeners(listener -> listener.onSipDtmfReceived(Room.this, dtmf));
        }
    }

    private static final class ListenerEntry {

        private final RoomListener listener;

        private ListenerEntry(RoomListener listener) {
            this.listener = listener;
        }
    }
}
