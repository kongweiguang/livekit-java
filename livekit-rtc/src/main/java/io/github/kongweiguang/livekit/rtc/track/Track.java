/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.internal.audio.AudioInternals;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetStatsCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetStatsRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomStateAccess;
import io.github.kongweiguang.livekit.rtc.internal.room.StatsProtoMapping;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.SerialExecutor;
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
 * <p>A track owns its native FFI handle and publishes its room attachment
 * through a volatile reference. Stream registration and detach/close share a
 * single attachment lock so a stream racing with detach either closes
 * immediately when registration loses or is closed by detach when detach
 * loses; no stream can be orphaned.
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
            public boolean registerStream(Track track, AutoCloseable stream) {
                return track.registerAudioStreamInternal(stream);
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
            public boolean registerStream(Track track, AutoCloseable stream) {
                return track.registerVideoStreamInternal(stream);
            }

            @Override
            public void unregisterStream(Track track, AutoCloseable stream) {
                track.videoStreams.remove(stream);
            }
        });
        DomainInternals.registerTrackAccess(new DomainInternals.TrackAccess() {
            @Override
            public FfiRuntime runtime(Track track) {
                return track.runtime;
            }

            @Override
            public <T> T withNativeHandle(Track track, LongFunction<T> action) {
                return track.handle.withBorrow(action);
            }

            @Override
            public void closeNativeHandle(Track track) {
                track.closeNativeHandleInternal();
            }

            @Override
            public void updateMuted(Track track, boolean muted) {
                track.muted = muted;
            }

            @Override
            public void updateSid(Track track, String sid) {
                track.sid = sid == null ? "" : sid;
            }

            @Override
            public void applyInfo(Track track, TrackSnapshot snapshot) {
                Objects.requireNonNull(snapshot, "snapshot");
                track.sid = snapshot.sid();
                track.kind = snapshot.kind();
                track.streamState = snapshot.streamState();
                track.muted = snapshot.muted();
            }

            @Override
            public void attachRoom(Track track, Room room) {
                track.attachRoomInternal(room);
            }

            @Override
            public void detachRoom(Track track) {
                track.detachRoomInternal(false);
            }

            @Override
            public Room attachedRoom(Track track) {
                return track.attachedRoomInternal();
            }

            @Override
            public AutoCloseable addRoomContextListener(
                    Track track, Track.RoomContextListener listener) {
                return track.addRoomContextListenerInternal(listener);
            }
        });
    }

    private final FfiRuntime runtime;
    private final SerialExecutor contextLane;
    private final FfiHandle handle;
    private volatile String sid;
    private final String name;
    private volatile TrackKind kind;
    private volatile StreamState streamState;
    private volatile boolean muted;

    private final Object roomLock = new Object();
    private volatile WeakReference<Room> attachedRoom = new WeakReference<>(null);
    private AutoCloseable roomListenerRegistration;
    private boolean detached;
    private boolean closed;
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
        this.contextLane = runtime.newSerialExecutor();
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

    private void attachRoomInternal(Room room) {
        Objects.requireNonNull(room, "room");
        AutoCloseable oldRegistration = null;
        synchronized (roomLock) {
            if (closed) {
                throw new IllegalStateException("Track is closed");
            }
            detached = false;
            Room old = attachedRoom.get();
            if (old != room) {
                oldRegistration = roomListenerRegistration;
                roomListenerRegistration = null;
                RoomListener listener = new RoomListener() {
                    @Override
                    public void onTokenRefreshed(Room r) {
                        notifyCredentialsAsync(r);
                    }

                    @Override
                    public void onRoomUpdated(Room r) {
                        notifyRoomContextAsync(r);
                    }

                    @Override
                    public void onMoved(Room r) {
                        notifyRoomContextAsync(r);
                    }

                    @Override
                    public void onReconnected(Room r) {
                        notifyRoomContextAsync(r);
                        notifyCredentialsAsync(r);
                    }
                };
                AutoCloseable registration = room.addListener(listener);
                attachedRoom = new WeakReference<>(room);
                roomListenerRegistration = registration;
            }
        }
        closeQuietly(oldRegistration);
        notifyRoomContextAsync(room);
        notifyCredentialsAsync(room);
    }

    private void detachRoomInternal(boolean fromClose) {
        AutoCloseable registration;
        Room old;
        boolean hadRoom;
        List<AutoCloseable> audioToClose;
        List<AutoCloseable> videoToClose;
        synchronized (roomLock) {
            if (fromClose) {
                if (closed) {
                    return;
                }
                closed = true;
            }
            detached = true;
            old = attachedRoom.get();
            hadRoom = old != null;
            attachedRoom = new WeakReference<>(null);
            registration = roomListenerRegistration;
            roomListenerRegistration = null;
            audioToClose = new ArrayList<>(audioStreams);
            audioStreams.clear();
            videoToClose = new ArrayList<>(videoStreams);
            videoStreams.clear();
        }
        closeQuietly(registration);
        if (hadRoom) {
            notifyRoomContextAsync(null);
        }
        closeStreamList(audioToClose, "audio");
        closeStreamList(videoToClose, "video");
    }

    private void closeStreamList(List<AutoCloseable> streams, String kind) {
        for (AutoCloseable stream : streams) {
            try {
                stream.close();
            } catch (Throwable t) {
                LOGGER.warn("Failed to close {} stream attached to track {}", kind, sid, t);
            }
        }
    }

    private Room attachedRoomInternal() {
        WeakReference<Room> current = attachedRoom;
        return current == null ? null : current.get();
    }

    private AutoCloseable addRoomContextListenerInternal(RoomContextListener listener) {
        Objects.requireNonNull(listener, "listener");
        ContextListenerEntry entry = new ContextListenerEntry(listener);
        contextListeners.add(entry);
        Room current = attachedRoomInternal();
        if (current != null) {
            contextLane.execute(() -> {
                try {
                    listener.onRoomContextChanged(current);
                } catch (Throwable t) {
                    LOGGER.warn("Track room-context listener failed on registration", t);
                }
                notifyCredentialsTo(current, listener);
            });
        }
        return () -> contextListeners.remove(entry);
    }

    private boolean registerAudioStreamInternal(AutoCloseable stream) {
        synchronized (roomLock) {
            if (detached || closed) {
                return false;
            }
            audioStreams.add(stream);
            return true;
        }
    }

    private boolean registerVideoStreamInternal(AutoCloseable stream) {
        synchronized (roomLock) {
            if (detached || closed) {
                return false;
            }
            videoStreams.add(stream);
            return true;
        }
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

    private void closeNativeHandleInternal() {
        detachRoomInternal(true);
        handle.close();
    }

    FfiRuntime runtimeInternal() {
        return runtime;
    }

    /**
     * Dispatches room-context changes on the track's application serial lane
     * so user {@code FrameProcessor} lifecycle callbacks never execute on the
     * room state lane (which could block state progress if the callback waits
     * on a room future).
     */
    private void notifyRoomContextAsync(Room room) {
        List<ContextListenerEntry> snapshot = List.copyOf(contextListeners);
        if (snapshot.isEmpty()) {
            return;
        }
        contextLane.execute(() -> {
            for (ContextListenerEntry entry : snapshot) {
                try {
                    entry.listener.onRoomContextChanged(room);
                } catch (Throwable t) {
                    LOGGER.warn("Track room-context listener failed", t);
                }
            }
        });
    }

    private void notifyCredentialsAsync(Room room) {
        List<ContextListenerEntry> snapshot = List.copyOf(contextListeners);
        if (snapshot.isEmpty()) {
            return;
        }
        contextLane.execute(() -> {
            String token = "";
            String url = "";
            if (room != null) {
                try {
                    RoomStateAccess access = RoomInternals.stateAccess(room);
                    token = access.token() == null ? "" : access.token();
                    url = access.url() == null ? "" : access.url();
                } catch (Throwable t) {
                    LOGGER.warn("Failed to read room credentials for track context", t);
                    return;
                }
            }
            for (ContextListenerEntry entry : snapshot) {
                try {
                    entry.listener.onCredentialsUpdated(token, url);
                } catch (Throwable t) {
                    LOGGER.warn("Track room-context listener failed on credentials", t);
                }
            }
        });
    }

    private void notifyCredentialsTo(Room room, RoomContextListener single) {
        String token = "";
        String url = "";
        if (room != null) {
            try {
                RoomStateAccess access = RoomInternals.stateAccess(room);
                token = access.token() == null ? "" : access.token();
                url = access.url() == null ? "" : access.url();
            } catch (Throwable t) {
                LOGGER.warn("Failed to read room credentials for track context", t);
                return;
            }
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
