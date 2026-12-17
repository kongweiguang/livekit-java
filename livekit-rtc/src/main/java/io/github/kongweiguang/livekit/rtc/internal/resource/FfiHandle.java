/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import java.lang.ref.Cleaner;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ownership wrapper for a native {@code FfiOwnedHandle}.
 *
 * <p>The ownership state machine is a single atomic transition out of
 * {@link HandleState#OWNED}; once terminal, no further transition or drop can
 * occur. A static, non-capturing {@link CleanState} is registered with a shared
 * {@link Cleaner} so a forgotten handle still drops its native resource without
 * retaining the {@code FfiHandle} instance in the cleaner graph.
 *
 * <p>Borrow coordination uses a {@link ReentrantReadWriteLock}: native requests
 * that borrow the handle run under the read lock, while {@link #close()} first
 * atomically moves the state to {@code CLOSED} (rejecting new borrows) and then
 * acquires the write lock before dropping the native handle. This guarantees a
 * concurrent close cannot drop a handle while a borrowed request is in flight.
 */
public final class FfiHandle implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(FfiHandle.class);
    private static final Cleaner CLEANER = Cleaner.create();

    private final long id;
    private final FfiTransport transport;
    private final AtomicReference<HandleState> state = new AtomicReference<>(HandleState.OWNED);
    private final ReentrantReadWriteLock borrowLock = new ReentrantReadWriteLock();
    private final Cleaner.Cleanable cleanable;

    /**
     * Creates and tracks a handle without a runtime registry. Prefer
     * {@code FfiRuntime.adoptHandle(...)} in production so shutdown can
     * invalidate every live handle before native dispose.
     */
    public FfiHandle(long handleId, FfiTransport transport) {
        this(handleId, transport, null);
    }

    public FfiHandle(long handleId, FfiTransport transport, FfiHandleRegistry registry) {
        if (handleId == 0L) {
            throw new IllegalArgumentException("FFI handle id must be non-zero");
        }
        this.id = handleId;
        this.transport = Objects.requireNonNull(transport, "transport");
        this.cleanable = CLEANER.register(this, new CleanState(handleId, transport, state));
        if (registry != null) {
            registry.register(this);
        }
    }

    /** Native handle id passed to FFI requests. */
    public long id() {
        return id;
    }

    /** Returns whether this handle is still in the {@code OWNED} state. */
    public boolean isOwned() {
        return state.get() == HandleState.OWNED;
    }

    /** Current ownership state. */
    public HandleState state() {
        return state.get();
    }

    /**
     * Executes a native request that borrows this handle while preventing a
     * concurrent {@link #close()} from dropping it mid-call.
     *
     * @throws IllegalStateException if the handle is no longer {@code OWNED}
     */
    public <T> T withBorrow(LongFunction<T> action) {
        Objects.requireNonNull(action, "action");
        borrowLock.readLock().lock();
        try {
            HandleState current = state.get();
            if (current != HandleState.OWNED) {
                throw new IllegalStateException(
                        "FFI handle " + id + " is not owned (state=" + current + ")");
            }
            return action.apply(id);
        } finally {
            borrowLock.readLock().unlock();
        }
    }

    /** Void-returning counterpart of {@link #withBorrow(LongFunction)}. */
    public void withBorrowVoid(LongConsumer action) {
        Objects.requireNonNull(action, "action");
        withBorrow(handleId -> {
            action.accept(handleId);
            return null;
        });
    }

    /**
     * Transitions {@code OWNED -> CLOSED} and drops the native handle exactly
     * once. Idempotent and safe to call after any other terminal transition.
     */
    @Override
    public void close() {
        if (!state.compareAndSet(HandleState.OWNED, HandleState.CLOSED)) {
            return;
        }
        borrowLock.writeLock().lock();
        try {
            // Deregister from Cleaner; CleanState sees CLOSED and performs no drop.
            cleanable.clean();
            transport.dropHandle(id);
        } finally {
            borrowLock.writeLock().unlock();
        }
    }

    /**
     * Transactional native boundary for Rust {@code take_handle()} requests:
     * verifies the handle is still owned, atomically moves it
     * {@code OWNED -> CONSUMED}, suppresses the Cleaner fallback, and only
     * then invokes {@code nativeCall} while holding the borrow lock. All
     * Java-side admission/registration/request-building checks must have
     * completed before calling this method so pre-submission failures leave
     * the handle {@code OWNED} and individually droppable.
     *
     * <p>If {@code nativeCall} (the transport request) throws after native code
     * was entered, the handle stays {@code CONSUMED}: Rust may already have
     * taken ownership before reporting an error, so dropping it from Java
     * could double-free.
     */
    public <T> T consumeForNativeCall(LongFunction<T> nativeCall) {
        Objects.requireNonNull(nativeCall, "nativeCall");
        borrowLock.readLock().lock();
        try {
            HandleState current = state.get();
            if (current != HandleState.OWNED) {
                throw new IllegalStateException(
                        "FFI handle " + id + " is not owned (state=" + current + ")");
            }
            if (!state.compareAndSet(HandleState.OWNED, HandleState.CONSUMED)) {
                throw new IllegalStateException("FFI handle " + id
                        + " is no longer owned (state=" + state.get() + ")");
            }
            cleanable.clean();
            return nativeCall.apply(id);
        } finally {
            borrowLock.readLock().unlock();
        }
    }

    /**
     * Transitions {@code OWNED -> CONSUMED} for Rust {@code take_handle()}
     * requests. Suppresses the individual drop and cleaner fallback.
     *
     * @return {@code true} if this call performed the transition; {@code false}
     *     when another terminal transition already won (for example a
     *     concurrent {@link #close()} or runtime invalidation)
     */
    public boolean markConsumed() {
        if (state.compareAndSet(HandleState.OWNED, HandleState.CONSUMED)) {
            cleanable.clean();
            return true;
        }
        return false;
    }

    /**
     * Transitions {@code OWNED -> INVALIDATED} during process-wide FFI runtime
     * disposal. Suppresses the individual drop and cleaner fallback.
     */
    public void invalidate() {
        if (state.compareAndSet(HandleState.OWNED, HandleState.INVALIDATED)) {
            cleanable.clean();
        }
    }

    @Override
    public String toString() {
        return "FfiHandle{id=" + id + ", state=" + state.get() + "}";
    }

    /**
     * Cleaner action intentionally kept static and independent of the
     * {@code FfiHandle} instance so the Cleaner never keeps handles alive.
     */
    private static final class CleanState implements Runnable {

        private final long handleId;
        private final FfiTransport transport;
        private final AtomicReference<HandleState> state;

        private CleanState(long handleId, FfiTransport transport, AtomicReference<HandleState> state) {
            this.handleId = handleId;
            this.transport = transport;
            this.state = state;
        }

        @Override
        public void run() {
            if (!state.compareAndSet(HandleState.OWNED, HandleState.CLOSED)) {
                return;
            }
            try {
                transport.dropHandle(handleId);
            } catch (Throwable t) {
                LOGGER.warn("Failed to drop FFI handle {} during cleaner fallback", handleId, t);
            }
        }
    }
}
