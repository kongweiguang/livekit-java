/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Room-session scoped registry of child resources (streams, readers, writers,
 * RPC tasks, runtime registrations).
 *
 * <p>Red Line 7 requires every room-owned resource to be closed deterministically
 * when the session ends. This registry closes resources in LIFO order with
 * per-resource error isolation and is idempotent: once {@link #closeAll()} has
 * run, any later {@link #register(AutoCloseable)} immediately closes the
 * resource instead of retaining it. A registration handle unregisters and
 * closes its resource individually; closing it twice is safe.
 */
public final class RoomResourceRegistry {

    private static final Logger LOGGER = LoggerFactory.getLogger(RoomResourceRegistry.class);

    private final Object lock = new Object();
    private final List<Entry> entries = new ArrayList<>();
    private boolean closed;

    /**
     * Registers a child resource for session-scoped cleanup.
     *
     * @return a handle that unregisters and closes the resource individually;
     *     if the registry is already closed the resource is closed immediately
     *     and the returned handle is a no-op
     */
    public AutoCloseable register(AutoCloseable resource) {
        Objects.requireNonNull(resource, "resource");
        Entry entry = new Entry(resource);
        boolean closeImmediately;
        synchronized (lock) {
            closeImmediately = closed;
            if (!closeImmediately) {
                entries.add(entry);
            }
        }
        if (closeImmediately) {
            entry.closeQuietly();
            return () -> { };
        }
        return entry;
    }

    /**
     * Closes every registered resource in reverse registration order (LIFO).
     * Individual close failures are logged and swallowed so every resource is
     * still attempted. Idempotent and safe under concurrent registration.
     */
    public void closeAll() {
        List<Entry> snapshot;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            snapshot = new ArrayList<>(entries);
            entries.clear();
        }
        for (int i = snapshot.size() - 1; i >= 0; i--) {
            snapshot.get(i).closeFromRegistry();
        }
    }

    /** Number of resources currently registered (excludes already closed ones). */
    public int size() {
        synchronized (lock) {
            return entries.size();
        }
    }

    /** Whether {@link #closeAll()} has already been called. */
    public boolean isClosed() {
        synchronized (lock) {
            return closed;
        }
    }

    private void remove(Entry entry) {
        synchronized (lock) {
            entries.remove(entry);
        }
    }

    private static void closeResource(Entry entry) {
        try {
            entry.resource.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close room resource {}", entry.resource, t);
        }
    }

    private final class Entry implements AutoCloseable {

        private final AutoCloseable resource;
        private final AtomicBoolean closedFlag = new AtomicBoolean();

        private Entry(AutoCloseable resource) {
            this.resource = resource;
        }

        @Override
        public void close() {
            if (!closedFlag.compareAndSet(false, true)) {
                return;
            }
            remove(this);
            closeResource(this);
        }

        private void closeFromRegistry() {
            if (!closedFlag.compareAndSet(false, true)) {
                return;
            }
            closeResource(this);
        }

        private void closeQuietly() {
            if (!closedFlag.compareAndSet(false, true)) {
                return;
            }
            closeResource(this);
        }
    }
}
