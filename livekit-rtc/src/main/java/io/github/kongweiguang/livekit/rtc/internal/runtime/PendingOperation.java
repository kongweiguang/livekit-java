/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One registered async FFI operation whose callback is correlated by a
 * client-generated {@code asyncId}.
 *
 * <p>All terminal transitions are guarded by a single atomic flag so a
 * synchronous early callback, a late response id, caller cancellation and
 * duplicate callbacks can never race into double completion or a handle leak.
 */
public final class PendingOperation<T> {

    private static final Logger LOGGER = LoggerFactory.getLogger(PendingOperation.class);

    private final PendingOperationRegistry registry;
    private final long asyncId;
    private final FfiEvent.MessageCase expectedCase;
    private final Function<FfiEvent, T> mapper;
    private final Consumer<FfiEvent> lateCancelCleanup;
    private final Consumer<FfiEvent> orderedCallbackHandler;
    private final FfiTransport transport;
    private final CompletableFuture<T> future = new CompletableFuture<>();
    private final AtomicBoolean terminal = new AtomicBoolean();

    PendingOperation(
            PendingOperationRegistry registry,
            long asyncId,
            FfiEvent.MessageCase expectedCase,
            Function<FfiEvent, T> mapper,
            Consumer<FfiEvent> lateCancelCleanup,
            FfiTransport transport,
            Consumer<FfiEvent> orderedCallbackHandler) {
        this.registry = registry;
        this.asyncId = asyncId;
        this.expectedCase = expectedCase;
        this.mapper = mapper;
        this.lateCancelCleanup = lateCancelCleanup;
        this.orderedCallbackHandler = orderedCallbackHandler;
        this.transport = transport;
    }

    public long asyncId() {
        return asyncId;
    }

    public FfiEvent.MessageCase expectedCase() {
        return expectedCase;
    }

    /** Caller-visible future completed on the application executor. */
    public CompletableFuture<T> future() {
        return future;
    }

    /**
     * Validates the synchronous response's {@code async_id}. If a callback
     * already arrived synchronously before this call, the operation is already
     * terminal and a matching id is tolerated as a no-op.
     */
    public void acceptResponse(long returnedAsyncId) {
        if (returnedAsyncId != asyncId) {
            boolean failed = fail(new LiveKitException(
                    "Async response id mismatch: expected " + asyncId + " but got " + returnedAsyncId));
            if (!failed) {
                LOGGER.warn("Async response id mismatch for already completed operation {}: got {}",
                        asyncId, returnedAsyncId);
            }
        }
    }

    /** Fails submission when {@code transport.request(...)} throws. */
    public void rejectSubmission(Throwable error) {
        fail(error);
    }

    /** Fails the operation and removes its registration (idempotent). */
    public boolean fail(Throwable error) {
        Objects.requireNonNull(error, "error");
        if (!terminal.compareAndSet(false, true)) {
            return false;
        }
        registry.remove(asyncId, this);
        registry.releaseSlot();
        registry.executeOnApplicationExecutor(() -> future.completeExceptionally(error));
        return true;
    }

    /**
     * Completes a registered operation from its callback event.
     *
     * <p>Returns false and immediately drops any owned handles when the
     * operation is already terminal (duplicate callback).
     */
    public boolean completeFromEvent(FfiEvent event) {
        Objects.requireNonNull(event, "event");
        if (!terminal.compareAndSet(false, true)) {
            // Duplicate callback for an already completed operation: never leak
            // handles carried by the duplicate payload.
            OwnedHandleExtractor.dropEventHandles(event, transport);
            return false;
        }
        registry.remove(asyncId, this);
        registry.releaseSlot();

        if (event.getMessageCase() != expectedCase) {
            LiveKitException error = new LiveKitException("Async callback case mismatch: expected "
                    + expectedCase + " but got " + event.getMessageCase());
            registry.executeOnApplicationExecutor(() -> {
                OwnedHandleExtractor.dropEventHandles(event, transport);
                future.completeExceptionally(error);
            });
            return true;
        }

        if (orderedCallbackHandler != null) {
            // Runs on the control dispatcher thread before user-facing
            // completion so room-bound callbacks can be queued into the room
            // state lane in exact native FIFO order relative to RoomEvents.
            try {
                orderedCallbackHandler.accept(event);
            } catch (Throwable handlerFailure) {
                LOGGER.error(
                        "Ordered async callback handler failed for operation {}",
                        asyncId, handlerFailure);
            }
        }

        if (future.isCancelled()) {
            scheduleLateCancelCleanup(event);
            return true;
        }

        registry.executeOnApplicationExecutor(() -> {
            if (future.isCancelled()) {
                runLateCancelCleanup(event);
                return;
            }
            try {
                T result = mapper.apply(event);
                // Cancellation can race between the pre-check and completion.
                // If complete() loses to cancel(), the callback payload has
                // not been handed to the caller and its owned handles (for
                // example a late ConnectCallback) still need cleanup.
                if (!future.complete(result) && future.isCancelled()) {
                    runLateCancelCleanup(event);
                }
            } catch (Throwable mappingFailure) {
                if (!future.completeExceptionally(mappingFailure) && future.isCancelled()) {
                    runLateCancelCleanup(event);
                }
            }
        });
        return true;
    }

    /** Used by failAll after the registry has already removed this entry. */
    void failWithoutRemove(Throwable error) {
        if (!terminal.compareAndSet(false, true)) {
            return;
        }
        registry.releaseSlot();
        registry.executeOnApplicationExecutor(() -> future.completeExceptionally(error));
    }

    private void scheduleLateCancelCleanup(FfiEvent event) {
        registry.executeOnApplicationExecutor(() -> runLateCancelCleanup(event));
    }

    private void runLateCancelCleanup(FfiEvent event) {
        try {
            lateCancelCleanup.accept(event);
        } catch (Throwable cleanupFailure) {
            LOGGER.warn("Late-cancel cleanup failed for async operation {}", asyncId, cleanupFailure);
        }
    }
}
