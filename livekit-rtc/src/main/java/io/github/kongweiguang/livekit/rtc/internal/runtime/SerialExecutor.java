/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Per-registration ordered executor backed by the shared application callback
 * pool.
 *
 * <p>Events for one room or media stream must retain arrival order while never
 * executing on the control dispatcher thread. Each registration owns one
 * serial lane; the shared app pool may run different registrations in
 * parallel. The drain loop batches queued tasks into one pool task so
 * high-frequency media routing does not submit one task per frame.
 */
public final class SerialExecutor implements Executor {

    private static final Logger LOGGER = LoggerFactory.getLogger(SerialExecutor.class);

    private final Executor delegate;
    private final FfiRuntime runtime;
    private final ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean scheduled = new AtomicBoolean();
    private final AtomicInteger outstandingTasks = new AtomicInteger();
    private final Object idleMonitor = new Object();

    SerialExecutor(Executor delegate) {
        this(delegate, null);
    }

    SerialExecutor(Executor delegate, FfiRuntime runtime) {
        this.delegate = delegate;
        this.runtime = runtime;
    }

    @Override
    public void execute(Runnable task) {
        Objects.requireNonNull(task, "task");
        outstandingTasks.incrementAndGet();
        queue.add(task);
        if (scheduled.compareAndSet(false, true)) {
            scheduleDrain();
        }
    }

    /** True when no task is queued and no drain loop is active. */
    public boolean isIdle() {
        return outstandingTasks.get() == 0 && queue.isEmpty() && !scheduled.get();
    }

    /**
     * Blocks until every task accepted by this lane has finished running.
     * Used by runtime teardown to drain room/media callbacks before native
     * handles are invalidated and the transport is disposed.
     */
    public void awaitIdle() {
        synchronized (idleMonitor) {
            while (!isIdle()) {
                try {
                    idleMonitor.wait(50L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void scheduleDrain() {
        try {
            delegate.execute(this::drain);
        } catch (Throwable rejected) {
            scheduled.set(false);
            LOGGER.warn("Application executor rejected serial lane task; draining inline", rejected);
            if (scheduled.compareAndSet(false, true)) {
                drain();
            }
        }
    }

    private void drain() {
        try {
            Runnable task;
            while ((task = queue.poll()) != null) {
                if (runtime != null) {
                    runtime.enterLaneTask();
                }
                try {
                    task.run();
                } catch (Throwable t) {
                    LOGGER.error("Serial application callback failed", t);
                } finally {
                    if (runtime != null) {
                        runtime.exitLaneTask();
                    }
                    if (outstandingTasks.decrementAndGet() == 0) {
                        synchronized (idleMonitor) {
                            idleMonitor.notifyAll();
                        }
                    }
                }
            }
        } finally {
            scheduled.set(false);
            if (!queue.isEmpty() && scheduled.compareAndSet(false, true)) {
                scheduleDrain();
            } else if (outstandingTasks.get() == 0) {
                synchronized (idleMonitor) {
                    idleMonitor.notifyAll();
                }
            }
        }
    }
}
