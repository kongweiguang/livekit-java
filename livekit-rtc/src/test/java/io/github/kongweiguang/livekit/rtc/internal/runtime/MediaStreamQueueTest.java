/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class MediaStreamQueueTest {

    @Test
    void boundedQueueEvictsOldestAndInvokesOnEvictImmediately() {
        List<Integer> evicted = new CopyOnWriteArrayList<>();
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(2, evicted::add);

        assertThat(queue.offer(1)).isTrue();
        assertThat(queue.offer(2)).isTrue();
        assertThat(queue.offer(3)).isTrue();

        assertThat(evicted).containsExactly(1);
        assertThat(queue.size()).isEqualTo(2);
        assertThat(queue.poll()).isEqualTo(2);
        assertThat(queue.poll()).isEqualTo(3);
        assertThat(queue.poll()).isNull();
    }

    @Test
    void capacityZeroUsesFiniteDefaultAndStaysBounded() {
        List<Integer> evicted = new CopyOnWriteArrayList<>();
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(0, evicted::add);
        assertThat(queue.capacity()).isEqualTo(MediaStreamQueue.DEFAULT_CAPACITY);

        for (int i = 0; i < 500; i++) {
            assertThat(queue.offer(i)).isTrue();
        }
        assertThat(queue.size()).isEqualTo(MediaStreamQueue.DEFAULT_CAPACITY);
        assertThat(evicted).hasSize(500 - MediaStreamQueue.DEFAULT_CAPACITY);
        assertThat(evicted.get(0)).isZero();
        assertThat(queue.poll()).isEqualTo(500 - MediaStreamQueue.DEFAULT_CAPACITY);
    }

    @Test
    void pushOnlyModeDeliversWithoutRetainingItems() {
        List<Integer> pushed = new CopyOnWriteArrayList<>();
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(3);
        queue.setPushListener(pushed::add);
        queue.setRetainItems(false);

        for (int i = 0; i < 500; i++) {
            assertThat(queue.offer(i)).isTrue();
        }
        assertThat(pushed).hasSize(500);
        assertThat(queue.size()).isZero();
        assertThat(queue.poll()).isNull();
        assertThat(queue.retainsItems()).isFalse();
    }

    @Test
    void eosIsPreservedWhenQueueIsFull() {
        List<Integer> evicted = new CopyOnWriteArrayList<>();
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(2, evicted::add);
        assertThat(queue.offer(1)).isTrue();
        assertThat(queue.offer(2)).isTrue();

        queue.complete();
        assertThat(queue.isEos()).isTrue();
        assertThat(queue.isFailed()).isFalse();
        assertThat(queue.isTerminal()).isTrue();

        assertThat(queue.offer(3)).isFalse();
        assertThat(evicted).containsExactly(3);
        assertThat(queue.size()).isEqualTo(2);
        assertThat(queue.poll()).isEqualTo(1);
        assertThat(queue.poll()).isEqualTo(2);
        assertThat(queue.poll()).isNull();
        assertThat(queue.isEos()).isTrue();
    }

    @Test
    void terminalErrorIsPreservedWhenQueueIsFull() {
        List<Integer> evicted = new CopyOnWriteArrayList<>();
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(2, evicted::add);
        assertThat(queue.offer(1)).isTrue();
        assertThat(queue.offer(2)).isTrue();

        RuntimeException failure = new RuntimeException("stream failed");
        queue.fail(failure);
        assertThat(queue.isFailed()).isTrue();
        assertThat(queue.isEos()).isFalse();
        assertThat(queue.terminalError()).isSameAs(failure);

        assertThat(queue.offer(3)).isFalse();
        assertThat(evicted).containsExactly(3);
        assertThat(queue.poll()).isEqualTo(1);
        assertThat(queue.poll()).isEqualTo(2);
        assertThat(queue.poll()).isNull();

        assertThatThrownBy(queue::take)
                .isInstanceOf(LiveKitException.class)
                .hasCause(failure);
        assertThatThrownBy(() -> queue.poll(Duration.ofMillis(10)))
                .isInstanceOf(LiveKitException.class)
                .hasCause(failure);
    }

    @Test
    void blockingTakeWakesOnEos() throws Exception {
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(2);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicReference<Object> result = new AtomicReference<>();

        Thread consumer = new Thread(() -> {
            started.countDown();
            try {
                result.set(queue.take());
            } catch (Throwable t) {
                result.set(t);
            } finally {
                finished.countDown();
            }
        }, "queue-consumer");
        consumer.start();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

        queue.complete();
        assertThat(finished.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(result.get()).isNull();
    }

    @Test
    void blockingTakeWakesOnTerminalError() throws Exception {
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(2);
        RuntimeException failure = new RuntimeException("stream died");
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();

        Thread consumer = new Thread(() -> {
            started.countDown();
            try {
                queue.take();
            } catch (Throwable t) {
                thrown.set(t);
            } finally {
                finished.countDown();
            }
        }, "queue-consumer");
        consumer.start();
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

        queue.fail(failure);
        assertThat(finished.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(thrown.get())
                .isInstanceOf(LiveKitException.class)
                .hasCause(failure);
    }

    @Test
    void timedPollReturnsNullOnTimeoutAndItemsWhenAvailable() throws Exception {
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(4);

        assertThat(queue.poll(Duration.ofMillis(20))).isNull();

        assertThat(queue.offer(7)).isTrue();
        assertThat(queue.poll(Duration.ofMillis(20))).isEqualTo(7);

        queue.complete();
        assertThat(queue.poll(Duration.ofMillis(20))).isNull();
    }

    @Test
    void pushListenerRunsAndExceptionsAreIsolated() {
        List<Integer> pushed = new CopyOnWriteArrayList<>();
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(4);
        queue.setPushListener(item -> {
            pushed.add(item);
            if (item == 2) {
                throw new IllegalStateException("listener failure");
            }
        });

        assertThat(queue.offer(1)).isTrue();
        assertThat(queue.offer(2)).isTrue();
        assertThat(pushed).containsExactly(1, 2);
        assertThat(queue.poll()).isEqualTo(1);
        assertThat(queue.poll()).isEqualTo(2);
    }

    @Test
    void onEvictExceptionDoesNotBreakQueue() {
        MediaStreamQueue<Integer> queue = new MediaStreamQueue<>(1, item -> {
            throw new IllegalStateException("evict failure for " + item);
        });
        assertThat(queue.offer(1)).isTrue();
        assertThat(queue.offer(2)).isTrue();
        assertThat(queue.size()).isEqualTo(1);
        assertThat(queue.poll()).isEqualTo(2);
    }
}
