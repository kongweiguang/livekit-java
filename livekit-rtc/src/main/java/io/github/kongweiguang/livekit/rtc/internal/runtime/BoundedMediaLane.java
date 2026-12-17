/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bounded per-media-stream pre-processing lane.
 *
 * <p>Replaces an unbounded serial executor between the native control
 * dispatcher and a media stream handler. Frame events are kept in a bounded
 * FIFO ring; overflow evicts the oldest unprocessed event and immediately
 * drops every owned native handle it carries, so slow handlers cannot pin
 * native frame buffers. EOS and terminal failure live in independent slots and
 * are never evicted. Draining is scheduled on the shared application executor
 * and preserves per-stream FIFO order.
 *
 * <p>All lifecycle state, queue mutations and idle notifications are guarded
 * by one {@link ReentrantLock} and its single {@link Condition}, eliminating
 * any lock-order inversion between drain/close and idle waiters. Closing the
 * lane discards both queued frames and pending terminal slots so a failure
 * followed immediately by close can never leave the lane permanently busy.
 *
 * <p>An optional {@code onEvict} callback is invoked for overflow-evicted
 * frames after their handles are dropped. It may run on the event producer
 * thread (including the control dispatcher), so callbacks must never block or
 * issue transport requests synchronously; demand-driven streams such as data
 * tracks use it only to schedule replenishment off that thread.
 */
final class BoundedMediaLane {

    private static final Logger LOGGER = LoggerFactory.getLogger(BoundedMediaLane.class);

    private final int capacity;
    private final Consumer<Runnable> scheduler;
    private final FfiTransport transport;
    private final Consumer<FfiEvent> handler;
    private final Consumer<Throwable> terminalHandler;
    private final Consumer<FfiEvent> onEvict;
    private final FfiRuntime runtime;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition idleCondition = lock.newCondition();
    private final ArrayDeque<FfiEvent> frames = new ArrayDeque<>();

    private boolean scheduled;
    private boolean running;
    private boolean closed;
    private FfiEvent eosEvent;
    private boolean eosDelivered;
    private Throwable terminalFailure;
    private boolean failureDelivered;

    BoundedMediaLane(
            int capacity,
            Consumer<Runnable> scheduler,
            FfiTransport transport,
            Consumer<FfiEvent> handler,
            Consumer<Throwable> terminalHandler) {
        this(capacity, scheduler, transport, handler, terminalHandler, null, null);
    }

    BoundedMediaLane(
            int capacity,
            Consumer<Runnable> scheduler,
            FfiTransport transport,
            Consumer<FfiEvent> handler,
            Consumer<Throwable> terminalHandler,
            Consumer<FfiEvent> onEvict) {
        this(capacity, scheduler, transport, handler, terminalHandler, onEvict, null);
    }

    BoundedMediaLane(
            int capacity,
            Consumer<Runnable> scheduler,
            FfiTransport transport,
            Consumer<FfiEvent> handler,
            Consumer<Throwable> terminalHandler,
            Consumer<FfiEvent> onEvict,
            FfiRuntime runtime) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive: " + capacity);
        }
        this.capacity = capacity;
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.handler = Objects.requireNonNull(handler, "handler");
        this.terminalHandler = terminalHandler;
        this.onEvict = onEvict != null ? onEvict : event -> { };
        this.runtime = runtime;
    }

    /** Enqueues one raw media event, evicting the oldest frame when full. */
    void offer(FfiEvent event) {
        if (event == null) {
            return;
        }
        FfiEvent evicted = null;
        boolean schedule = false;
        boolean reject = false;
        boolean terminal = isTerminalEvent(event);
        lock.lock();
        try {
            if (closed || terminalFailure != null || eosEvent != null || eosDelivered) {
                reject = true;
            } else if (terminal) {
                eosEvent = event;
                schedule = markScheduledLocked();
            } else {
                if (frames.size() >= capacity) {
                    evicted = frames.removeFirst();
                }
                frames.addLast(event);
                schedule = markScheduledLocked();
            }
        } finally {
            lock.unlock();
        }
        if (evicted != null) {
            drop(evicted);
            notifyEvicted(evicted);
        }
        if (reject) {
            drop(event);
        }
        if (schedule) {
            scheduleDrain();
        }
    }

    /** Stores a non-droppable terminal failure and releases queued frames. */
    void fail(Throwable error) {
        if (error == null) {
            return;
        }
        List<FfiEvent> dropped = new ArrayList<>();
        boolean schedule = false;
        lock.lock();
        try {
            if (closed || failureDelivered || terminalFailure != null) {
                return;
            }
            terminalFailure = error;
            if (eosEvent != null && !eosDelivered) {
                dropped.add(eosEvent);
                eosEvent = null;
                eosDelivered = true;
            }
            if (!frames.isEmpty()) {
                dropped.addAll(frames);
                frames.clear();
            }
            schedule = markScheduledLocked();
        } finally {
            lock.unlock();
        }
        for (FfiEvent event : dropped) {
            drop(event);
        }
        if (schedule) {
            scheduleDrain();
        }
    }

    /** Unregisters the lane and immediately drops all still-queued events. */
    void close() {
        List<FfiEvent> dropped = new ArrayList<>();
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (eosEvent != null && !eosDelivered) {
                dropped.add(eosEvent);
            }
            eosEvent = null;
            eosDelivered = true;
            if (!frames.isEmpty()) {
                dropped.addAll(frames);
                frames.clear();
            }
            // Discard pending terminal failure: a closed lane must report idle
            // immediately rather than waiting for a drain that will skip it.
            terminalFailure = null;
            failureDelivered = true;
            if (!running) {
                // A queued but not-yet-started drain task will observe closed
                // and exit immediately; the lane is already idle for waiters.
                scheduled = false;
                idleCondition.signalAll();
            }
        } finally {
            lock.unlock();
        }
        for (FfiEvent event : dropped) {
            drop(event);
        }
    }

    boolean isIdle() {
        lock.lock();
        try {
            return isIdleLocked();
        } finally {
            lock.unlock();
        }
    }

    void awaitIdle() {
        lock.lock();
        try {
            while (!isIdleLocked()) {
                try {
                    if (!idleCondition.await(50L, TimeUnit.MILLISECONDS)) {
                        continue;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private boolean isIdleLocked() {
        return !scheduled && !running && frames.isEmpty()
                && (closed || ((eosEvent == null || eosDelivered)
                        && (terminalFailure == null || failureDelivered)));
    }

    private boolean markScheduledLocked() {
        if (scheduled) {
            return false;
        }
        scheduled = true;
        return true;
    }

    private void scheduleDrain() {
        try {
            scheduler.accept(this::drain);
        } catch (Throwable rejected) {
            LOGGER.warn("Media lane scheduler rejected drain; running inline", rejected);
            drain();
        }
    }

    private void drain() {
        while (true) {
            FfiEvent frame = null;
            FfiEvent eos = null;
            Throwable failure = null;
            lock.lock();
            try {
                running = true;
                if (closed) {
                    scheduled = false;
                    running = false;
                    idleCondition.signalAll();
                    return;
                }
                if (terminalFailure != null && !failureDelivered) {
                    failure = terminalFailure;
                    failureDelivered = true;
                } else if (!frames.isEmpty()) {
                    frame = frames.removeFirst();
                } else if (eosEvent != null && !eosDelivered) {
                    eos = eosEvent;
                    eosEvent = null;
                    eosDelivered = true;
                } else {
                    scheduled = false;
                    running = false;
                    idleCondition.signalAll();
                    return;
                }
            } finally {
                lock.unlock();
            }

            if (frame != null) {
                deliver(frame);
            } else if (failure != null) {
                deliverFailure(failure);
            } else if (eos != null) {
                deliver(eos);
            }
        }
    }

    private void deliver(FfiEvent event) {
        if (runtime != null) {
            runtime.enterLaneTask();
        }
        try {
            handler.accept(event);
        } catch (Throwable t) {
            LOGGER.error("Media stream handler failed", t);
        } finally {
            if (runtime != null) {
                runtime.exitLaneTask();
            }
        }
    }

    private void deliverFailure(Throwable error) {
        if (terminalHandler == null) {
            return;
        }
        if (runtime != null) {
            runtime.enterLaneTask();
        }
        try {
            terminalHandler.accept(error);
        } catch (Throwable t) {
            LOGGER.error("Media stream terminal failure callback failed", t);
        } finally {
            if (runtime != null) {
                runtime.exitLaneTask();
            }
        }
    }

    private void drop(FfiEvent event) {
        OwnedHandleExtractor.dropEventHandles(event, transport);
    }

    private void notifyEvicted(FfiEvent event) {
        try {
            onEvict.accept(event);
        } catch (Throwable t) {
            LOGGER.warn("Media lane eviction callback failed", t);
        }
    }

    static boolean isTerminalEvent(FfiEvent event) {
        return switch (event.getMessageCase()) {
            case AUDIO_STREAM_EVENT -> event.getAudioStreamEvent().getMessageCase()
                    == io.github.kongweiguang.livekit.rtc.internal.proto.AudioStreamEvent
                            .MessageCase.EOS;
            case VIDEO_STREAM_EVENT -> event.getVideoStreamEvent().getMessageCase()
                    == io.github.kongweiguang.livekit.rtc.internal.proto.VideoStreamEvent
                            .MessageCase.EOS;
            case DATA_TRACK_STREAM_EVENT -> event.getDataTrackStreamEvent().getDetailCase()
                    == io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackStreamEvent
                            .DetailCase.EOS;
            default -> false;
        };
    }
}
