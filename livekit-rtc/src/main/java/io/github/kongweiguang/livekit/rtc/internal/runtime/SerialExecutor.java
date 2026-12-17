/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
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
    private final ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean scheduled = new AtomicBoolean();

    SerialExecutor(Executor delegate) {
        this.delegate = delegate;
    }

    @Override
    public void execute(Runnable task) {
        queue.add(task);
        if (scheduled.compareAndSet(false, true)) {
            scheduleDrain();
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
                try {
                    task.run();
                } catch (Throwable t) {
                    LOGGER.error("Serial application callback failed", t);
                }
            }
        } finally {
            scheduled.set(false);
            if (!queue.isEmpty() && scheduled.compareAndSet(false, true)) {
                scheduleDrain();
            }
        }
    }
}
