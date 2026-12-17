/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.resource;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class RoomResourceRegistryTest {

    @Test
    void closeAllClosesInLifoOrderWithErrorIsolationAndIsIdempotent() {
        RoomResourceRegistry registry = new RoomResourceRegistry();
        List<String> closed = new ArrayList<>();
        registry.register(() -> closed.add("first"));
        registry.register(() -> {
            closed.add("second");
            throw new IllegalStateException("boom");
        });
        registry.register(() -> closed.add("third"));

        assertThat(registry.size()).isEqualTo(3);
        registry.closeAll();

        assertThat(closed).containsExactly("third", "second", "first");
        assertThat(registry.isClosed()).isTrue();
        assertThat(registry.size()).isZero();

        registry.closeAll();
        assertThat(closed).containsExactly("third", "second", "first");
    }

    @Test
    void registerAfterCloseClosesImmediatelyAndReturnsNoOpHandle() throws Exception {
        RoomResourceRegistry registry = new RoomResourceRegistry();
        registry.closeAll();

        AtomicBoolean closed = new AtomicBoolean();
        AutoCloseable handle = registry.register(() -> closed.set(true));
        assertThat(closed).isTrue();
        handle.close();
        assertThat(closed).isTrue();
        assertThat(registry.size()).isZero();
    }

    @Test
    void closingIndividualRegistrationHandleRemovesAndClosesOnce() throws Exception {
        RoomResourceRegistry registry = new RoomResourceRegistry();
        List<String> closed = new CopyOnWriteArrayList<>();
        AutoCloseable firstHandle = registry.register(() -> closed.add("first"));
        registry.register(() -> closed.add("second"));

        firstHandle.close();
        firstHandle.close();
        assertThat(closed).containsExactly("first");
        assertThat(registry.size()).isEqualTo(1);

        registry.closeAll();
        assertThat(closed).containsExactly("first", "second");
    }
}
