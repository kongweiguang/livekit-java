/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Client-generated async operation registry implementing Red Line 3.
 *
 * <p>Every async request receives a monotonic positive id before the request
 * is sent, and its {@link PendingOperation} is registered before
 * {@code transport.request(...)} runs. This makes callbacks that arrive
 * synchronously before the request method returns safe: completion and
 * {@code acceptResponse(...)} are commutative, and duplicates or orphaned
 * callbacks are dropped without leaking owned native handles.
 */
public final class PendingOperationRegistry {

    private static final Logger LOGGER = LoggerFactory.getLogger(PendingOperationRegistry.class);

    /** Default cap on simultaneously outstanding async requests. */
    public static final int DEFAULT_MAX_OUTSTANDING = 65_536;

    private final AtomicLong nextAsyncId = new AtomicLong(1L);
    private final AtomicInteger outstanding = new AtomicInteger();
    private final ConcurrentHashMap<Long, PendingOperation<?>> pending = new ConcurrentHashMap<>();
    private final Executor applicationExecutor;
    private final FfiTransport transport;
    private final int maxOutstanding;

    public PendingOperationRegistry(
            Executor applicationExecutor, FfiTransport transport, int maxOutstanding) {
        this.applicationExecutor = Objects.requireNonNull(applicationExecutor, "applicationExecutor");
        this.transport = Objects.requireNonNull(transport, "transport");
        if (maxOutstanding <= 0) {
            throw new IllegalArgumentException("maxOutstanding must be positive");
        }
        this.maxOutstanding = maxOutstanding;
    }

    public PendingOperationRegistry(Executor applicationExecutor, FfiTransport transport) {
        this(applicationExecutor, transport, DEFAULT_MAX_OUTSTANDING);
    }

    /** Allocates the next strictly increasing positive async id. */
    public long nextAsyncId() {
        long id = nextAsyncId.getAndIncrement();
        if (id <= 0L) {
            throw new IllegalStateException("Async id space exhausted");
        }
        return id;
    }

    /**
     * Registers an operation before its request is submitted. The caller is
     * responsible for writing the returned {@code asyncId} into the request's
     * {@code request_async_id} field.
     */
    public <T> PendingOperation<T> register(
            long asyncId,
            FfiEvent.MessageCase expectedCase,
            Function<FfiEvent, T> mapper,
            Consumer<FfiEvent> lateCancelCleanup) {
        if (asyncId <= 0L) {
            throw new IllegalArgumentException("asyncId must be positive: " + asyncId);
        }
        Objects.requireNonNull(expectedCase, "expectedCase");
        Objects.requireNonNull(mapper, "mapper");
        Consumer<FfiEvent> cleanup = lateCancelCleanup != null
                ? lateCancelCleanup
                : event -> OwnedHandleExtractor.dropEventHandles(event, transport);

        reserveSlot();
        PendingOperation<T> operation = new PendingOperation<>(
                this, asyncId, expectedCase, mapper, cleanup, transport);
        if (pending.putIfAbsent(asyncId, operation) != null) {
            releaseSlot();
            throw new IllegalStateException("Duplicate async operation id " + asyncId);
        }
        return operation;
    }

    /**
     * Routes a callback event with the given async id. Unknown ids (late
     * duplicates, callbacks arriving after failAll/shutdown) are ignored after
     * dropping any owned handles carried by the event.
     *
     * @return true if the event completed a registered operation
     */
    public boolean completeFromEvent(FfiEvent event, long asyncId) {
        Objects.requireNonNull(event, "event");
        PendingOperation<?> operation = pending.get(asyncId);
        if (operation == null) {
            OwnedHandleExtractor.dropEventHandles(event, transport);
            return false;
        }
        return operation.completeFromEvent(event);
    }

    /**
     * Atomically fails every registered operation with {@code error}. Used on
     * runtime panic and graceful shutdown.
     */
    public void failAll(Throwable error) {
        Objects.requireNonNull(error, "error");
        Long[] ids = pending.keySet().toArray(new Long[0]);
        for (Long id : ids) {
            PendingOperation<?> operation = pending.remove(id);
            if (operation != null) {
                operation.failWithoutRemove(error);
            }
        }
    }

    /** Number of currently registered operations. */
    public int size() {
        return outstanding.get();
    }

    public int maxOutstanding() {
        return maxOutstanding;
    }

    FfiTransport transport() {
        return transport;
    }

    void remove(long asyncId, PendingOperation<?> operation) {
        pending.remove(asyncId, operation);
    }

    void releaseSlot() {
        outstanding.decrementAndGet();
    }

    /**
     * Runs application work on the app executor. If the executor was already
     * shut down (only possible after runtime teardown), runs inline so future
     * completion and cleanup still happen deterministically.
     */
    void executeOnApplicationExecutor(Runnable task) {
        try {
            applicationExecutor.execute(task);
        } catch (Throwable rejected) {
            LOGGER.warn("Application executor rejected callback task; running inline", rejected);
            task.run();
        }
    }

    private void reserveSlot() {
        while (true) {
            int current = outstanding.get();
            if (current >= maxOutstanding) {
                throw new LiveKitException(
                        "Maximum outstanding async operations reached: " + maxOutstanding);
            }
            if (outstanding.compareAndSet(current, current + 1)) {
                return;
            }
        }
    }
}
