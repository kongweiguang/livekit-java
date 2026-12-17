/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class FfiHandleTest {

    @Test
    void closeTransitionsOwnedToClosedAndDropsExactlyOnce() {
        RecordingTransport transport = new RecordingTransport();
        FfiHandle handle = new FfiHandle(42L, transport);

        assertThat(handle.id()).isEqualTo(42L);
        assertThat(handle.isOwned()).isTrue();
        assertThat(handle.state()).isEqualTo(HandleState.OWNED);

        handle.close();
        assertThat(handle.state()).isEqualTo(HandleState.CLOSED);
        assertThat(handle.isOwned()).isFalse();
        assertThat(transport.drops).containsExactly(42L);

        handle.close();
        assertThat(transport.drops).containsExactly(42L);
    }

    @Test
    void markConsumedSuppressesDropAndRejectsFurtherBorrows() {
        RecordingTransport transport = new RecordingTransport();
        FfiHandle handle = new FfiHandle(7L, transport);

        handle.markConsumed();
        assertThat(handle.state()).isEqualTo(HandleState.CONSUMED);
        handle.close();
        handle.markConsumed();
        assertThat(transport.drops).isEmpty();

        assertThatThrownBy(() -> handle.withBorrow(id -> id))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not owned");
        assertThatThrownBy(() -> handle.withBorrowVoid(id -> { }))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void invalidateSuppressesDrop() {
        RecordingTransport transport = new RecordingTransport();
        FfiHandle handle = new FfiHandle(8L, transport);

        handle.invalidate();
        assertThat(handle.state()).isEqualTo(HandleState.INVALIDATED);
        handle.close();
        handle.invalidate();
        assertThat(transport.drops).isEmpty();
    }

    @Test
    void withBorrowExecutesWithHandleIdAndVoidCounterpart() {
        RecordingTransport transport = new RecordingTransport();
        FfiHandle handle = new FfiHandle(55L, transport);

        long borrowed = handle.withBorrow(id -> id + 1L);
        AtomicLong observed = new AtomicLong();
        handle.withBorrowVoid(observed::set);

        assertThat(borrowed).isEqualTo(56L);
        assertThat(observed).hasValue(55L);
        assertThat(transport.drops).isEmpty();
    }

    @Test
    void closeWaitsForInFlightBorrowBeforeDropping() throws Exception {
        RecordingTransport transport = new RecordingTransport();
        FfiHandle handle = new FfiHandle(99L, transport);

        CountDownLatch borrowEntered = new CountDownLatch(1);
        CountDownLatch releaseBorrow = new CountDownLatch(1);
        CountDownLatch borrowFinished = new CountDownLatch(1);
        AtomicLong borrowedId = new AtomicLong();

        Thread borrower = new Thread(() -> {
            try {
                borrowedId.set(handle.withBorrow(id -> {
                    borrowEntered.countDown();
                    try {
                        releaseBorrow.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                    return id;
                }));
            } finally {
                borrowFinished.countDown();
            }
        }, "borrower");
        borrower.start();
        assertThat(borrowEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch closeFinished = new CountDownLatch(1);
        Thread closer = new Thread(() -> {
            handle.close();
            closeFinished.countDown();
        }, "closer");
        closer.start();

        awaitState(handle, HandleState.CLOSED);
        assertThat(closeFinished.await(150, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(transport.drops).isEmpty();

        releaseBorrow.countDown();
        assertThat(borrowFinished.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(closeFinished.await(5, TimeUnit.SECONDS)).isTrue();

        assertThat(borrowedId).hasValue(99L);
        assertThat(transport.drops).containsExactly(99L);

        assertThatThrownBy(() -> handle.withBorrow(id -> id))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void cleanerFallbackDropsHandleWithoutCapturingInstance() throws Exception {
        Class<?> cleanStateClass =
                Class.forName("io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle$CleanState");
        assertThat(Modifier.isStatic(cleanStateClass.getModifiers())).isTrue();
        for (Field field : cleanStateClass.getDeclaredFields()) {
            assertThat(field.getType()).isNotEqualTo(FfiHandle.class);
        }

        RecordingTransport transport = new RecordingTransport();
        createAndForgetHandle(transport);

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            System.gc();
            if (transport.droppedLatch.await(50, TimeUnit.MILLISECONDS)) {
                break;
            }
        }

        assertThat(transport.droppedLatch.getCount()).isZero();
        assertThat(transport.drops).containsExactly(1234L);
    }

    @Test
    void registryInvalidatesAllLiveHandlesWithoutDropping() {
        RecordingTransport transport = new RecordingTransport();
        FfiHandleRegistry registry = new FfiHandleRegistry();
        FfiHandle first = new FfiHandle(11L, transport, registry);
        FfiHandle second = new FfiHandle(12L, transport, registry);

        assertThat(registry.liveCount()).isEqualTo(2);
        assertThat(registry.liveHandles()).containsExactlyInAnyOrder(first, second);

        registry.invalidateAll();

        assertThat(first.state()).isEqualTo(HandleState.INVALIDATED);
        assertThat(second.state()).isEqualTo(HandleState.INVALIDATED);
        assertThat(registry.liveCount()).isZero();
        first.close();
        second.close();
        assertThat(transport.drops).isEmpty();
    }

    @Test
    void registryLiveCountExcludesTerminalHandles() {
        RecordingTransport transport = new RecordingTransport();
        FfiHandleRegistry registry = new FfiHandleRegistry();
        FfiHandle closed = new FfiHandle(21L, transport, registry);
        FfiHandle consumed = new FfiHandle(22L, transport, registry);
        FfiHandle owned = new FfiHandle(23L, transport, registry);

        closed.close();
        consumed.markConsumed();

        assertThat(registry.liveCount()).isEqualTo(1);
        assertThat(registry.liveHandles()).containsExactly(owned);
        assertThat(transport.drops).containsExactly(21L);
        owned.close();
        assertThat(registry.liveCount()).isZero();
    }

    private static void createAndForgetHandle(FfiTransport transport) {
        FfiHandle handle = new FfiHandle(1234L, transport);
        assertThat(handle.isOwned()).isTrue();
        // Deliberately drop the strong reference without closing.
    }

    private static void awaitState(FfiHandle handle, HandleState expected) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (handle.state() != expected && System.nanoTime() < deadline) {
            Thread.yield();
        }
        assertThat(handle.state()).isEqualTo(expected);
    }

    private static final class RecordingTransport implements FfiTransport {

        final List<Long> drops = new CopyOnWriteArrayList<>();
        final CountDownLatch droppedLatch = new CountDownLatch(1);

        @Override
        public void initialize(
                Consumer<byte[]> eventCallback, boolean captureLogs, String sdk, String sdkVersion) {
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            return new byte[0];
        }

        @Override
        public boolean dropHandle(long handleId) {
            drops.add(handleId);
            droppedLatch.countDown();
            return true;
        }

        @Override
        public void dispose() {
        }
    }
}
