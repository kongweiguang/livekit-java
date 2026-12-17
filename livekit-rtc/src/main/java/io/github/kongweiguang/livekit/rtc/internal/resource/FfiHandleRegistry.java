/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.WeakHashMap;

/**
 * Weak-referenced tracker of live {@link FfiHandle} instances owned by one
 * {@code FfiRuntime}.
 *
 * <p>Only weak keys are stored (the map value is a shared constant), so
 * registering a handle never prevents Cleaner fallback. Before the native
 * runtime is disposed, {@link #invalidateAll()} marks every still-live handle
 * {@code INVALIDATED} so no later cleaner or explicit close attempts to call
 * {@code livekit_ffi_drop_handle} against a disposed runtime.
 */
public final class FfiHandleRegistry {

    private final WeakHashMap<FfiHandle, Boolean> liveHandles = new WeakHashMap<>();

    /** Registers a live handle without extending its lifetime. */
    public void register(FfiHandle handle) {
        if (handle == null) {
            return;
        }
        synchronized (liveHandles) {
            liveHandles.put(handle, Boolean.TRUE);
        }
    }

    /**
     * Invalidates every currently live handle without dropping it natively.
     * Handles are snapshotted first so invalidation callbacks cannot mutate the
     * map being traversed.
     */
    public void invalidateAll() {
        List<FfiHandle> snapshot;
        synchronized (liveHandles) {
            snapshot = new ArrayList<>(liveHandles.keySet());
            liveHandles.clear();
        }
        for (FfiHandle handle : snapshot) {
            handle.invalidate();
        }
    }

    /**
     * Number of still-owned handles tracked by this registry. Terminal
     * handles (closed, consumed or invalidated) are excluded and pruned here
     * so the count reflects live native resources rather than weak map size.
     */
    public int liveCount() {
        synchronized (liveHandles) {
            int live = 0;
            Iterator<FfiHandle> iterator = liveHandles.keySet().iterator();
            while (iterator.hasNext()) {
                FfiHandle handle = iterator.next();
                if (handle == null || !handle.isOwned()) {
                    iterator.remove();
                } else {
                    live++;
                }
            }
            return live;
        }
    }

    /** Unmodifiable view used by diagnostics/tests; does not retain handles. */
    public List<FfiHandle> liveHandles() {
        synchronized (liveHandles) {
            List<FfiHandle> live = new ArrayList<>();
            Iterator<FfiHandle> iterator = liveHandles.keySet().iterator();
            while (iterator.hasNext()) {
                FfiHandle handle = iterator.next();
                if (handle == null || !handle.isOwned()) {
                    iterator.remove();
                } else {
                    live.add(handle);
                }
            }
            return Collections.unmodifiableList(live);
        }
    }
}
