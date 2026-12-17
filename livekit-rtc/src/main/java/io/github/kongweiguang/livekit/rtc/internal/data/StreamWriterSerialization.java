/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.data;

import io.github.kongweiguang.livekit.rtc.data.StreamException;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Cancellation-independent serialization chain shared by
 * {@code TextStreamWriter} and {@code ByteStreamWriter}.
 *
 * <p>The private tail chains only internal native futures and is never exposed
 * or cancelled by callers. Every caller receives an independent shielded copy;
 * cancelling it can neither interrupt an in-flight native write nor prevent a
 * queued close from executing.
 */
public final class StreamWriterSerialization {

    private final FfiRuntime runtime;
    private final Object lock = new Object();
    private CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);
    private CompletableFuture<Void> closeResult;
    private boolean closing;
    private boolean closed;

    public StreamWriterSerialization(FfiRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    public CompletableFuture<Void> write(Supplier<CompletableFuture<Void>> submit) {
        Objects.requireNonNull(submit, "submit");
        CompletableFuture<Void> delivery = new CompletableFuture<>();
        synchronized (lock) {
            if (closing || closed) {
                return CompletableFuture.failedFuture(
                        new StreamException("Cannot write after stream is closed"));
            }
            CompletableFuture<Void> previous = tail;
            CompletableFuture<Void> step = previous
                    .handle((ignored, error) -> null)
                    .thenCompose(ignored -> {
                        try {
                            CompletableFuture<Void> submitted = submit.get();
                            return submitted != null
                                    ? submitted
                                    : CompletableFuture.failedFuture(
                                            new StreamException("Stream write submit returned null"));
                        } catch (Throwable t) {
                            return CompletableFuture.failedFuture(t);
                        }
                    });
            step.whenComplete((ignored, error) -> completeDelivery(delivery, error));
            tail = step.handle((ignored, error) -> null);
        }
        return shield(delivery);
    }

    public CompletableFuture<Void> closeAsync(
            String reason, Function<String, CompletableFuture<Void>> submit) {
        Objects.requireNonNull(submit, "submit");
        String effectiveReason = reason == null ? "" : reason;
        CompletableFuture<Void> internal;
        synchronized (lock) {
            if (closeResult != null) {
                return shield(closeResult);
            }
            if (closed) {
                closeResult = CompletableFuture.failedFuture(
                        new StreamException("Stream is closed"));
                return shield(closeResult);
            }
            closing = true;
            internal = new CompletableFuture<>();
            closeResult = internal;
            CompletableFuture<Void> previous = tail;
            CompletableFuture<Void> step = previous
                    .handle((ignored, error) -> null)
                    .thenCompose(ignored -> {
                        try {
                            CompletableFuture<Void> submitted = submit.apply(effectiveReason);
                            return submitted != null
                                    ? submitted
                                    : CompletableFuture.failedFuture(
                                            new StreamException("Stream close submit returned null"));
                        } catch (Throwable t) {
                            return CompletableFuture.failedFuture(t);
                        }
                    });
            step.whenComplete((ignored, error) -> completeDelivery(internal, error));
            tail = step.handle((ignored, error) -> null);
        }
        return shield(internal);
    }

    /** Marks the writer unusable after the owning room session closes. */
    public void markClosed() {
        synchronized (lock) {
            closed = true;
        }
    }

    private void completeDelivery(CompletableFuture<Void> target, Throwable error) {
        if (error == null) {
            runtime.runOnApplicationExecutor(() -> target.complete(null));
        } else {
            Throwable cause = unwrap(error);
            runtime.runOnApplicationExecutor(() -> target.completeExceptionally(cause));
        }
    }

    private static CompletableFuture<Void> shield(CompletableFuture<Void> source) {
        CompletableFuture<Void> copy = new CompletableFuture<>();
        source.whenComplete((ignored, error) -> {
            if (error == null) {
                copy.complete(null);
            } else {
                copy.completeExceptionally(unwrap(error));
            }
        });
        return copy;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
