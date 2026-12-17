/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bounded (or explicitly unbounded) media ring queue with non-droppable EOS
 * and terminal error states.
 *
 * <p>When a bounded queue overflows, the oldest item is removed and handed to
 * {@code onEvict} immediately so native frame handles are released. EOS and
 * terminal errors live outside the ring capacity and are therefore never
 * discarded when the queue is full. Blocking pulls wake on item arrival, EOS
 * and terminal failure.
 *
 * @param <T> queued frame/event type
 */
public final class MediaStreamQueue<T> {

    private static final Logger LOGGER = LoggerFactory.getLogger(MediaStreamQueue.class);

    private final int capacity;
    private final Consumer<T> onEvict;
    private final ArrayDeque<T> items;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();

    private volatile Consumer<T> pushListener;
    private boolean eos;
    private Throwable terminalError;

    /**
     * @param capacity positive bounded capacity, or {@code 0} for unbounded
     * @param onEvict  callback invoked with each evicted item (and with items
     *                 offered after termination), may be {@code null}
     */
    public MediaStreamQueue(int capacity, Consumer<T> onEvict) {
        if (capacity < 0) {
            throw new IllegalArgumentException("capacity must be >= 0: " + capacity);
        }
        this.capacity = capacity;
        this.onEvict = onEvict != null ? onEvict : item -> { };
        this.items = new ArrayDeque<>();
    }

    public MediaStreamQueue(int capacity) {
        this(capacity, null);
    }

    public int capacity() {
        return capacity;
    }

    public int size() {
        lock.lock();
        try {
            return items.size();
        } finally {
            lock.unlock();
        }
    }

    /** Installs a lightweight non-blocking push notification hook. */
    public void setPushListener(Consumer<T> pushListener) {
        this.pushListener = pushListener;
    }

    /**
     * Non-blocking enqueue. Returns false and invokes {@code onEvict} for the
     * incoming item if the stream has already reached EOS or terminal failure.
     */
    public boolean offer(T item) {
        T evicted = null;
        boolean accepted;
        lock.lock();
        try {
            if (eos || terminalError != null) {
                accepted = false;
            } else {
                if (capacity > 0 && items.size() >= capacity) {
                    evicted = items.removeFirst();
                }
                items.addLast(item);
                notEmpty.signal();
                accepted = true;
            }
        } finally {
            lock.unlock();
        }

        if (evicted != null) {
            invokeEvict(evicted);
        }
        if (!accepted) {
            invokeEvict(item);
            return false;
        }
        notifyPush(item);
        return true;
    }

    /** Marks EOS; idempotent and preserves all queued items before EOS. */
    public void complete() {
        lock.lock();
        try {
            if (eos || terminalError != null) {
                return;
            }
            eos = true;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Marks terminal failure; idempotent and wakes all blocked consumers. */
    public void fail(Throwable error) {
        Objects.requireNonNull(error, "error");
        lock.lock();
        try {
            if (eos || terminalError != null) {
                return;
            }
            terminalError = error;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public boolean isEos() {
        lock.lock();
        try {
            return eos;
        } finally {
            lock.unlock();
        }
    }

    public boolean isFailed() {
        lock.lock();
        try {
            return terminalError != null;
        } finally {
            lock.unlock();
        }
    }

    public boolean isTerminal() {
        lock.lock();
        try {
            return eos || terminalError != null;
        } finally {
            lock.unlock();
        }
    }

    public Throwable terminalError() {
        lock.lock();
        try {
            return terminalError;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Non-blocking pull. Returns {@code null} when no item is currently
     * available; callers inspect {@link #isEos()} / {@link #isFailed()} to
     * distinguish timeout from stream termination.
     */
    public T poll() {
        lock.lock();
        try {
            return items.isEmpty() ? null : items.removeFirst();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Blocking pull with timeout. Returns the next item, or {@code null} on
     * timeout or EOS; throws {@link LiveKitException} if the stream failed.
     */
    public T poll(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        long remainingNanos = timeout.toNanos();
        lock.lock();
        try {
            while (true) {
                if (!items.isEmpty()) {
                    return items.removeFirst();
                }
                if (eos || terminalError != null) {
                    return terminalResult();
                }
                if (remainingNanos <= 0L) {
                    return null;
                }
                remainingNanos = notEmpty.awaitNanos(remainingNanos);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Blocking pull until an item arrives or the stream terminates. Returns
     * {@code null} on EOS; throws {@link LiveKitException} on terminal failure.
     */
    public T take() throws InterruptedException {
        lock.lock();
        try {
            while (true) {
                if (!items.isEmpty()) {
                    return items.removeFirst();
                }
                if (eos || terminalError != null) {
                    return terminalResult();
                }
                notEmpty.await();
            }
        } finally {
            lock.unlock();
        }
    }

    private T terminalResult() {
        if (terminalError != null) {
            throw new LiveKitException("Media stream terminated with failure", terminalError);
        }
        return null;
    }

    private void invokeEvict(T item) {
        try {
            onEvict.accept(item);
        } catch (Throwable t) {
            LOGGER.warn("Media queue onEvict callback failed", t);
        }
    }

    private void notifyPush(T item) {
        Consumer<T> listener = pushListener;
        if (listener == null) {
            return;
        }
        try {
            listener.accept(item);
        } catch (Throwable t) {
            LOGGER.warn("Media queue push listener failed", t);
        }
    }
}
