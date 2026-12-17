/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.internal.audio.AudioInternals;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetStatsCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetStatsRequest;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.StatsProtoMapping;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomStateAccess;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoInternals;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.LongFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base type for local and remote media tracks.
 *
 * <p>A track owns its native FFI handle and coordinates a room attachment
 * lifecycle frozen for later phases: {@link #attachRoom(Room)} and
 * {@link #detachRoom()} are idempotent, and {@link RoomContextListener}
 * subscribers receive room context and refreshed-credential notifications for
 * Phase 3 {@code AudioStream} and Phase 5B {@code FrameProcessor} pipelines.
 */
public abstract class Track {

    private static final Logger LOGGER = LoggerFactory.getLogger(Track.class);

    static {
        AudioInternals.registerTrackAccess(new AudioInternals.TrackAccess() {
            @Override
            public FfiRuntime runtime(Track track) {
                return track.runtime;
            }

            @Override
            public <T> T withNativeHandle(Track track, LongFunction<T> action) {
                return track.handle.withBorrow(action);
            }

            @Override
            public void registerStream(Track track, AutoCloseable stream) {
                track.audioStreams.add(stream);
            }

            @Override
            public void unregisterStream(Track track, AutoCloseable stream) {
                track.audioStreams.remove(stream);
            }
        });
        VideoInternals.registerTrackAccess(new VideoInternals.TrackAccess() {
            @Override
            public FfiRuntime runtime(Track track) {
                return track.runtime;
            }

            @Override
            public <T> T withNativeHandle(Track track, LongFunction<T> action) {
                return track.handle.withBorrow(action);
            }

            @Override
            public void registerStream(Track track, AutoCloseable stream) {
                track.videoStreams.add(stream);
            }

            @Override
            public void unregisterStream(Track track, AutoCloseable stream) {
                track.videoStreams.remove(stream);
            }
        });
    }

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private volatile String sid;
    private final String name;
    private volatile TrackKind kind;
    private volatile StreamState streamState;
    private volatile boolean muted;

    private final Object roomLock = new Object();
    private WeakReference<Room> attachedRoom = new WeakReference<>(null);
    private AutoCloseable roomListenerRegistration;
    private final CopyOnWriteArrayList<ContextListenerEntry> contextListeners =
            new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<AutoCloseable> audioStreams =
            new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<AutoCloseable> videoStreams =
            new CopyOnWriteArrayList<>();

    protected Track(Room room, TrackSnapshot snapshot, long handleId) {
        this(RoomInternals.runtime(Objects.requireNonNull(room, "room")), snapshot, handleId);
    }

    /**
     * Standalone constructor for local tracks created from a source before
     * being published into a room (for example
     * {@code LocalAudioTrack.createAudioTrack}).
     */
    protected Track(FfiRuntime runtime, TrackSnapshot snapshot, long handleId) {
        Objects.requireNonNull(snapshot, "snapshot");
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.handle = runtime.adoptHandle(handleId);
        this.sid = snapshot.sid();
        this.name = snapshot.name();
        this.kind = snapshot.kind();
        this.streamState = snapshot.streamState();
        this.muted = snapshot.muted();
    }

    public String sid() {
        return sid;
    }

    public String name() {
        return name;
    }

    public TrackKind kind() {
        return kind;
    }

    public StreamState streamState() {
        return streamState;
    }

    public boolean muted() {
        return muted;
    }

    /**
     * Internal SDK hook: attaches this track to the given room, registers a
     * token-refresh/room-update listener, and re-fans the current context and
     * credentials to subscribers. Re-attaching the same room is intentionally
     * idempotent for the listener registration but still refreshes context so
     * republished publication SIDs can propagate.
     */
    public void attachRoom(Room room) {
        Objects.requireNonNull(room, "room");
        AutoCloseable oldRegistration = null;
        synchronized (roomLock) {
            Room old = attachedRoom.get();
            if (old != room) {
                oldRegistration = roomListenerRegistration;
                roomListenerRegistration = null;
                RoomListener listener = new RoomListener() {
                    @Override
                    public void onTokenRefreshed(Room r) {
                        notifyCredentials(r);
                    }

                    @Override
                    public void onRoomUpdated(Room r) {
                        notifyRoomContext(r);
                    }

                    @Override
                    public void onMoved(Room r) {
                        notifyRoomContext(r);
                    }

                    @Override
                    public void onReconnected(Room r) {
                        notifyRoomContext(r);
                        notifyCredentials(r);
                    }
                };
                AutoCloseable registration = room.addListener(listener);
                attachedRoom = new WeakReference<>(room);
                roomListenerRegistration = registration;
            }
        }
        closeQuietly(oldRegistration);
        notifyRoomContext(room);
        notifyCredentials(room);
    }

    /**
     * Internal SDK hook: detaches this track from its attached room. A second
     * detach is a guarded no-op (mirrors the Python SDK's duplicate-detach
     * protection so processors are not cleared twice).
     */
    public void detachRoom() {
        AutoCloseable registration;
        boolean hadRoom;
        synchronized (roomLock) {
            Room old = attachedRoom.get();
            hadRoom = old != null;
            attachedRoom = new WeakReference<>(null);
            registration = roomListenerRegistration;
            roomListenerRegistration = null;
        }
        closeQuietly(registration);
        if (hadRoom) {
            notifyRoomContext(null);
        }
        closeAudioStreams();
        closeVideoStreams();
    }

    private void closeAudioStreams() {
        for (AutoCloseable stream : new ArrayList<>(audioStreams)) {
            audioStreams.remove(stream);
            try {
                stream.close();
            } catch (Throwable t) {
                LOGGER.warn("Failed to close audio stream attached to track {}", sid, t);
            }
        }
    }

    private void closeVideoStreams() {
        for (AutoCloseable stream : new ArrayList<>(videoStreams)) {
            videoStreams.remove(stream);
            try {
                stream.close();
            } catch (Throwable t) {
                LOGGER.warn("Failed to close video stream attached to track {}", sid, t);
            }
        }
    }

    /** Internal SDK hook: currently attached room or {@code null}. */
    public Room attachedRoom() {
        return attachedRoom.get();
    }

    /**
     * Registers an internal room-context listener for streams/processors. If
     * the track is already attached, the listener receives the current context
     * and credentials immediately.
     */
    public AutoCloseable addRoomContextListener(RoomContextListener listener) {
        Objects.requireNonNull(listener, "listener");
        ContextListenerEntry entry = new ContextListenerEntry(listener);
        contextListeners.add(entry);
        Room current = attachedRoom.get();
        if (current != null) {
            try {
                listener.onRoomContextChanged(current);
            } catch (Throwable t) {
                LOGGER.warn("Track room-context listener failed on registration", t);
            }
            notifyCredentialsTo(current, listener);
        }
        return () -> contextListeners.remove(entry);
    }

    /**
     * Fetches native WebRTC statistics for this track.
     *
     * <p>The returned list is an unmodifiable protobuf-free snapshot of every
     * populated field on each reported {@code RtcStats} entry.
     */
    public CompletableFuture<java.util.List<
            io.github.kongweiguang.livekit.rtc.stats.RtcStats>> getStats() {
        try {
            return handle.withBorrow(trackHandle -> runtime.sendAsyncRequest(
                    asyncId -> FfiRequest.newBuilder()
                            .setGetStats(GetStatsRequest.newBuilder()
                                    .setTrackHandle(trackHandle)
                                    .setRequestAsyncId(asyncId)
                                    .buildPartial())
                            .buildPartial(),
                    FfiEvent.MessageCase.GET_STATS,
                    response -> response.getGetStats().getAsyncId(),
                    event -> {
                        GetStatsCallback callback = event.getGetStats();
                        if (callback.hasError() && !callback.getError().isEmpty()) {
                            throw new LiveKitException(
                                    "Failed to get track stats: " + callback.getError());
                        }
                        return StatsProtoMapping.toStatsList(callback.getStatsList());
                    },
                    event -> runtime.dropOwnedHandles(event)));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t instanceof LiveKitException
                    ? t
                    : new LiveKitException("Failed to get track stats: " + t.getMessage(), t));
        }
    }

    /** Internal SDK plumbing: borrows the track handle for a native request. */
    public <T> T withNativeHandle(LongFunction<T> action) {
        return handle.withBorrow(Objects.requireNonNull(action, "action"));
    }

    /** Internal SDK plumbing: drops the owned native track handle once. */
    public void closeNativeHandle() {
        closeAudioStreams();
        closeVideoStreams();
        handle.close();
    }

    /** Internal SDK plumbing: updates the muted flag locally. */
    public void updateMuted(boolean newMuted) {
        this.muted = newMuted;
    }

    /** Internal SDK plumbing: updates the track SID after republish. */
    public void updateSid(String newSid) {
        this.sid = newSid == null ? "" : newSid;
    }

    /** Internal SDK plumbing: replaces mutable track info from a snapshot. */
    public void applyInfo(TrackSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        this.sid = snapshot.sid();
        this.kind = snapshot.kind();
        this.streamState = snapshot.streamState();
        this.muted = snapshot.muted();
    }

    FfiRuntime runtimeInternal() {
        return runtime;
    }

    private void notifyRoomContext(Room room) {
        for (ContextListenerEntry entry : contextListeners) {
            try {
                entry.listener.onRoomContextChanged(room);
            } catch (Throwable t) {
                LOGGER.warn("Track room-context listener failed", t);
            }
        }
    }

    private void notifyCredentials(Room room) {
        notifyCredentialsTo(room, null);
    }

    private void notifyCredentialsTo(Room room, RoomContextListener single) {
        String token = "";
        String url = "";
        try {
            RoomStateAccess access = RoomInternals.stateAccess(room);
            token = access.token() == null ? "" : access.token();
            url = access.url() == null ? "" : access.url();
        } catch (Throwable t) {
            LOGGER.warn("Failed to read room credentials for track context", t);
            return;
        }
        if (single != null) {
            try {
                single.onCredentialsUpdated(token, url);
            } catch (Throwable t) {
                LOGGER.warn("Track room-context listener failed on credentials", t);
            }
            return;
        }
        for (ContextListenerEntry entry : contextListeners) {
            try {
                entry.listener.onCredentialsUpdated(token, url);
            } catch (Throwable t) {
                LOGGER.warn("Track room-context listener failed on credentials", t);
            }
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close track room listener", t);
        }
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "{sid=" + sid + ", name=" + name + '}';
    }

    /**
     * Internal listener hook notified when the track's room context changes
     * ({@code room == null} on detach) and when room credentials refresh.
     */
    public interface RoomContextListener {

        void onRoomContextChanged(Room room);

        default void onCredentialsUpdated(String token, String url) {
        }
    }

    private static final class ContextListenerEntry {

        private final RoomContextListener listener;

        private ContextListenerEntry(RoomContextListener listener) {
            this.listener = listener;
        }
    }
}
