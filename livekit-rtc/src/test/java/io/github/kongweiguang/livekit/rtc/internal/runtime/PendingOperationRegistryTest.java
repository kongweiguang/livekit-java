/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.FfiException;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class PendingOperationRegistryTest {

    private ExecutorService appExecutor;
    private final RecordingTransport transport = new RecordingTransport();

    @AfterEach
    void tearDown() {
        if (appExecutor != null) {
            appExecutor.shutdownNow();
        }
    }

    @Test
    void synchronousEarlyCallbackBeforeAcceptResponseCompletesCorrectly() throws Exception {
        PendingOperationRegistry registry = newRegistry();
        long id = registry.nextAsyncId();
        assertThat(id).isEqualTo(1L);

        PendingOperation<String> operation = registry.register(
                id, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> event.getPublishData().getError(),
                event -> { });
        FfiEvent early = publishDataCallback(id, "early-result");

        assertThat(operation.completeFromEvent(early)).isTrue();
        assertThat(operation.future().get(5, TimeUnit.SECONDS)).isEqualTo("early-result");

        // Response arrives after the synchronous callback: matching id is tolerated.
        operation.acceptResponse(id);
        assertThat(operation.future()).isCompletedWithValue("early-result");
        assertThat(registry.size()).isZero();
    }

    @Test
    void acceptResponseMismatchFailsFutureCleanly() {
        PendingOperationRegistry registry = newRegistry();
        long id = registry.nextAsyncId();
        PendingOperation<String> operation = registry.register(
                id, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> event.getPublishData().getError(),
                event -> { });

        operation.acceptResponse(id + 100L);

        assertThatThrownBy(() -> operation.future().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(LiveKitException.class)
                .hasMessageContaining("mismatch");
        assertThat(registry.size()).isZero();
    }

    @Test
    void rejectSubmissionRemovesRegistrationAndFailsFuture() {
        PendingOperationRegistry registry = newRegistry();
        long id = registry.nextAsyncId();
        PendingOperation<String> operation = registry.register(
                id, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> event.getPublishData().getError(),
                event -> { });

        operation.rejectSubmission(new FfiException("request submission failed"));
        assertThat(registry.size()).isZero();

        assertThatThrownBy(() -> operation.future().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(FfiException.class)
                .hasMessageContaining("request submission failed");

        operation.acceptResponse(id);
        assertThat(operation.future()).isCompletedExceptionally();
    }

    @Test
    void concurrentMultiThreadSubmissionsAndCompletionsAreUnique() throws Exception {
        PendingOperationRegistry registry = newRegistry();
        int threads = 8;
        int perThread = 100;
        ExecutorService submitters = Executors.newFixedThreadPool(threads);
        try {
            CyclicBarrier barrier = new CyclicBarrier(threads);
            Set<Long> ids = ConcurrentHashMap.newKeySet();
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(submitters.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    for (int i = 0; i < perThread; i++) {
                        long id = registry.nextAsyncId();
                        ids.add(id);
                        PendingOperation<String> operation = registry.register(
                                id, FfiEvent.MessageCase.PUBLISH_DATA,
                                event -> event.getPublishData().getError(),
                                event -> { });
                        FfiEvent callback = publishDataCallback(id, "v" + id);
                        assertThat(registry.completeFromEvent(callback, id)).isTrue();
                        assertThat(operation.future().get(5, TimeUnit.SECONDS)).isEqualTo("v" + id);
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get(15, TimeUnit.SECONDS);
            }
            assertThat(ids).hasSize(threads * perThread);
            assertThat(ids).allMatch(id -> id > 0L);
            assertThat(registry.size()).isZero();
        } finally {
            submitters.shutdownNow();
        }
    }

    @Test
    void maxOutstandingIsEnforcedAndReleasedOnCompletion() throws Exception {
        appExecutor = Executors.newSingleThreadExecutor(namedThreads("test-app"));
        PendingOperationRegistry registry = new PendingOperationRegistry(appExecutor, transport, 2);

        long id1 = registry.nextAsyncId();
        long id2 = registry.nextAsyncId();
        PendingOperation<String> op1 = registry.register(
                id1, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> event.getPublishData().getError(), event -> { });
        PendingOperation<String> op2 = registry.register(
                id2, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> event.getPublishData().getError(), event -> { });

        assertThatThrownBy(() -> registry.register(
                registry.nextAsyncId(), FfiEvent.MessageCase.PUBLISH_DATA,
                event -> "never", event -> { }))
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("Maximum outstanding");

        assertThat(registry.completeFromEvent(publishDataCallback(id1, "one"), id1)).isTrue();
        assertThat(op1.future().get(5, TimeUnit.SECONDS)).isEqualTo("one");
        assertThat(registry.size()).isEqualTo(1);

        long id3 = registry.nextAsyncId();
        PendingOperation<String> op3 = registry.register(
                id3, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> event.getPublishData().getError(), event -> { });
        assertThat(registry.completeFromEvent(publishDataCallback(id3, "three"), id3)).isTrue();
        assertThat(op3.future().get(5, TimeUnit.SECONDS)).isEqualTo("three");
        assertThat(op2.future()).isNotDone();
    }

    @Test
    void callerCancellationTriggersLateCancelCleanupWithoutMapping() throws Exception {
        PendingOperationRegistry registry = newRegistry();
        long id = registry.nextAsyncId();
        AtomicBoolean mapperCalled = new AtomicBoolean();
        AtomicReference<FfiEvent> cleanedEvent = new AtomicReference<>();
        CountDownLatch cleanupLatch = new CountDownLatch(1);
        PendingOperation<String> operation = registry.register(
                id, FfiEvent.MessageCase.PUBLISH_TRACK,
                event -> {
                    mapperCalled.set(true);
                    return "mapped";
                },
                event -> {
                    OwnedHandleExtractor.dropEventHandles(event, transport);
                    cleanedEvent.set(event);
                    cleanupLatch.countDown();
                });

        assertThat(operation.future().cancel(false)).isTrue();
        FfiEvent late = publishTrackCallback(id, 555L);
        assertThat(registry.completeFromEvent(late, id)).isTrue();

        assertThat(cleanupLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(cleanedEvent.get()).isEqualTo(late);
        assertThat(mapperCalled).isFalse();
        assertThat(operation.future().isCancelled()).isTrue();
        assertThat(transport.drops).containsExactly(555L);
        assertThat(registry.size()).isZero();
    }

    @Test
    void duplicateEventAfterCompletionDropsHandlesAndIsIgnored() throws Exception {
        PendingOperationRegistry registry = newRegistry();
        long id = registry.nextAsyncId();
        PendingOperation<Long> operation = registry.register(
                id, FfiEvent.MessageCase.PUBLISH_TRACK,
                event -> event.getPublishTrack().getPublication().getHandle().getId(),
                event -> { });

        FfiEvent first = publishTrackCallback(id, 600L);
        assertThat(registry.completeFromEvent(first, id)).isTrue();
        assertThat(operation.future().get(5, TimeUnit.SECONDS)).isEqualTo(600L);

        FfiEvent duplicate = publishTrackCallback(id, 601L);
        assertThat(registry.completeFromEvent(duplicate, id)).isFalse();
        assertThat(transport.drops).containsExactly(601L);

        FfiEvent duplicateDirect = publishTrackCallback(id, 602L);
        assertThat(operation.completeFromEvent(duplicateDirect)).isFalse();
        assertThat(transport.drops).containsExactly(601L, 602L);

        FfiEvent orphan = publishTrackCallback(id + 999L, 603L);
        assertThat(registry.completeFromEvent(orphan, id + 999L)).isFalse();
        assertThat(transport.drops).containsExactly(601L, 602L, 603L);
        assertThat(operation.future()).isCompletedWithValue(600L);
    }

    @Test
    void failAllFailsEveryPendingOperationAndLaterEventsDropHandles() throws Exception {
        PendingOperationRegistry registry = newRegistry();
        long id1 = registry.nextAsyncId();
        long id2 = registry.nextAsyncId();
        PendingOperation<String> op1 = registry.register(
                id1, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> event.getPublishData().getError(), event -> { });
        PendingOperation<String> op2 = registry.register(
                id2, FfiEvent.MessageCase.PUBLISH_TRACK,
                event -> "never", event -> { });

        LiveKitException failure = new LiveKitException("panic failure");
        registry.failAll(failure);
        assertThat(registry.size()).isZero();

        assertThatThrownBy(() -> op1.future().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCause(failure);
        assertThatThrownBy(() -> op2.future().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCause(failure);

        FfiEvent late = publishTrackCallback(id2, 777L);
        assertThat(registry.completeFromEvent(late, id2)).isFalse();
        assertThat(transport.drops).containsExactly(777L);
    }

    @Test
    void mapperAndContinuationRunOnApplicationExecutor() throws Exception {
        appExecutor = Executors.newSingleThreadExecutor(namedThreads("test-app"));
        PendingOperationRegistry registry = new PendingOperationRegistry(appExecutor, transport);
        long id = registry.nextAsyncId();
        AtomicReference<String> mapperThread = new AtomicReference<>();
        PendingOperation<String> operation = registry.register(
                id, FfiEvent.MessageCase.PUBLISH_DATA,
                event -> {
                    mapperThread.set(Thread.currentThread().getName());
                    return event.getPublishData().getError();
                },
                event -> { });

        CountDownLatch continuationLatch = new CountDownLatch(1);
        AtomicReference<String> continuationThread = new AtomicReference<>();
        AtomicReference<String> value = new AtomicReference<>();
        operation.future().whenComplete((result, error) -> {
            value.set(result);
            continuationThread.set(Thread.currentThread().getName());
            continuationLatch.countDown();
        });

        assertThat(registry.completeFromEvent(publishDataCallback(id, "offloaded"), id)).isTrue();
        assertThat(continuationLatch.await(5, TimeUnit.SECONDS)).isTrue();

        assertThat(value).hasValue("offloaded");
        assertThat(mapperThread.get()).startsWith("test-app");
        assertThat(continuationThread.get()).startsWith("test-app");
    }

    private PendingOperationRegistry newRegistry() {
        appExecutor = Executors.newSingleThreadExecutor(namedThreads("test-app"));
        return new PendingOperationRegistry(appExecutor, transport);
    }

    private static java.util.concurrent.ThreadFactory namedThreads(String prefix) {
        return runnable -> {
            Thread thread = new Thread(runnable, prefix);
            thread.setDaemon(true);
            return thread;
        };
    }

    private static FfiEvent publishDataCallback(long asyncId, String error) {
        return FfiEvent.newBuilder()
                .setPublishData(PublishDataCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .setError(error)
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent publishTrackCallback(long asyncId, long handleId) {
        return FfiEvent.newBuilder()
                .setPublishTrack(PublishTrackCallback.newBuilder()
                        .setAsyncId(asyncId)
                        .setPublication(OwnedTrackPublication.newBuilder()
                                .setHandle(FfiOwnedHandle.newBuilder()
                                        .setId(handleId)
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static final class RecordingTransport implements FfiTransport {

        final List<Long> drops = new CopyOnWriteArrayList<>();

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
            return true;
        }

        @Override
        public void dispose() {
        }
    }
}
