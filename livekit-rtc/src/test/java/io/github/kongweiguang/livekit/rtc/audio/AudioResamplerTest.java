/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FlushSoxResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewSoxResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedSoxResampler;
import io.github.kongweiguang.livekit.rtc.internal.proto.PushSoxResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SoxResamplerInfo;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class AudioResamplerTest {

    private static final long RESAMPLER_HANDLE = 7001L;
    private static final long OUTPUT_PTR = 0x9000L;

    @Test
    void closeCannotDropResamplerWhileReadMemoryIsInProgress() throws Exception {
        ScriptedResamplerTransport fake = new ScriptedResamplerTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        AudioResampler resampler = new AudioResampler(
                runtime, 48_000, 16_000, 1, AudioResamplerQuality.MEDIUM);
        try {
            CountDownLatch readEntered = new CountDownLatch(1);
            CountDownLatch releaseRead = new CountDownLatch(1);
            fake.blockRead(readEntered, releaseRead);

            AtomicReference<List<AudioFrame>> pushed = new AtomicReference<>();
            AtomicReference<Throwable> pushError = new AtomicReference<>();
            Thread pusher = new Thread(() -> {
                try {
                    pushed.set(resampler.push(new byte[] {1, 0, 2, 0}));
                } catch (Throwable t) {
                    pushError.set(t);
                }
            }, "resampler-push");
            pusher.start();
            assertThat(readEntered.await(5, TimeUnit.SECONDS)).isTrue();

            AtomicBoolean closeReturned = new AtomicBoolean();
            Thread closer = new Thread(() -> {
                resampler.close();
                closeReturned.set(true);
            }, "resampler-close");
            closer.start();

            // While readMemory is blocked the handle borrow must still be
            // held, so close cannot drop the native resampler yet.
            Thread.sleep(100);
            assertThat(closeReturned).isFalse();
            assertThat(fake.liveHandles).contains(RESAMPLER_HANDLE);
            assertThat(fake.drops).isEmpty();

            releaseRead.countDown();
            pusher.join(5_000);
            closer.join(5_000);
            assertThat(pusher.isAlive()).isFalse();
            assertThat(closer.isAlive()).isFalse();
            assertThat(pushError.get()).isNull();
            assertThat(pushed.get()).hasSize(1);
            assertThat(pushed.get().get(0).pcm16()).containsExactly((short) 1);
            assertThat(fake.liveHandles).doesNotContain(RESAMPLER_HANDLE);
            assertThat(fake.drops).containsExactly(RESAMPLER_HANDLE);
        } finally {
            resampler.close();
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    @Test
    void concurrentPushFlushAndCloseNeverOverlapOrReadFreedOutput() throws Exception {
        ScriptedResamplerTransport fake = new ScriptedResamplerTransport();
        FfiRuntime runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        AudioResampler resampler = new AudioResampler(
                runtime, 48_000, 16_000, 1, AudioResamplerQuality.MEDIUM);
        AtomicReference<Throwable> unexpected = new AtomicReference<>();
        AtomicInteger operations = new AtomicInteger();
        try {
            Runnable pushLoop = () -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        List<AudioFrame> frames = resampler.push(new byte[] {1, 0, 2, 0});
                        for (AudioFrame frame : frames) {
                            assertThat(frame.samplesPerChannel()).isPositive();
                        }
                        operations.incrementAndGet();
                    } catch (Throwable t) {
                        if (!isClosedFailure(t)) {
                            unexpected.compareAndSet(null, t);
                            return;
                        }
                        return;
                    }
                }
            };
            Runnable flushLoop = () -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        resampler.flush();
                        operations.incrementAndGet();
                    } catch (Throwable t) {
                        if (!isClosedFailure(t)) {
                            unexpected.compareAndSet(null, t);
                            return;
                        }
                        return;
                    }
                }
            };
            List<Thread> workers = new CopyOnWriteArrayList<>();
            for (int i = 0; i < 3; i++) {
                Thread t = new Thread(pushLoop, "resampler-push-" + i);
                workers.add(t);
                t.start();
            }
            for (int i = 0; i < 2; i++) {
                Thread t = new Thread(flushLoop, "resampler-flush-" + i);
                workers.add(t);
                t.start();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (operations.get() < 100 && System.nanoTime() < deadline
                    && unexpected.get() == null) {
                Thread.sleep(5);
            }
            resampler.close();
            for (Thread worker : workers) {
                worker.join(5_000);
                assertThat(worker.isAlive()).isFalse();
            }
            assertThat(unexpected.get()).isNull();
            assertThat(fake.overlapDetected).isFalse();
            assertThat(fake.readAfterDrop).isFalse();
            assertThat(fake.drops).containsExactly(RESAMPLER_HANDLE);
        } finally {
            resampler.close();
            runtime.shutdown();
        }
        assertThat(fake.liveHandles).isEmpty();
        assertThat(fake.allDrops).doesNotHaveDuplicates();
    }

    private static boolean isClosedFailure(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof IllegalStateException
                    && current.getMessage() != null
                    && current.getMessage().contains("not owned")) {
                return true;
            }
            if (current instanceof io.github.kongweiguang.livekit.rtc.LiveKitException
                    && current.getMessage() != null
                    && current.getMessage().contains("closed")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static final class ScriptedResamplerTransport implements FfiTransport {

        private final Object stateLock = new Object();
        final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();
        final List<Long> drops = new CopyOnWriteArrayList<>();
        final List<Long> allDrops = new CopyOnWriteArrayList<>();
        volatile boolean overlapDetected;
        volatile boolean readAfterDrop;
        private volatile Consumer<byte[]> callback;
        private boolean pendingRead;
        private boolean reading;
        private boolean dropped;
        private int generation;
        private byte[] outputBytes = new byte[] {0, 0};
        private volatile CountDownLatch readEntered;
        private volatile CountDownLatch readRelease;

        void blockRead(CountDownLatch entered, CountDownLatch release) {
            this.readEntered = entered;
            this.readRelease = release;
        }

        @Override
        public void initialize(
                Consumer<byte[]> eventCallback,
                boolean captureLogs,
                String sdk,
                String sdkVersion) {
            this.callback = eventCallback;
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            FfiRequest request;
            try {
                request = FfiRequest.parseFrom(requestBytes);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("malformed request", e);
            }
            return switch (request.getMessageCase()) {
                case NEW_SOX_RESAMPLER -> {
                    liveHandles.add(RESAMPLER_HANDLE);
                    yield FfiResponse.newBuilder()
                            .setNewSoxResampler(NewSoxResamplerResponse.newBuilder()
                                    .setResampler(OwnedSoxResampler.newBuilder()
                                            .setHandle(FfiOwnedHandle.newBuilder()
                                                    .setId(RESAMPLER_HANDLE))
                                            .setInfo(SoxResamplerInfo.getDefaultInstance())
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial()
                            .toByteArray();
                }
                case PUSH_SOX_RESAMPLER -> {
                    FfiResponse.Builder builder = FfiResponse.newBuilder()
                            .setPushSoxResampler(PushSoxResamplerResponse.newBuilder()
                                    .setOutputPtr(OUTPUT_PTR)
                                    .setSize(2)
                                    .buildPartial());
                    yield beginOutput(builder);
                }
                case FLUSH_SOX_RESAMPLER -> {
                    FfiResponse.Builder builder = FfiResponse.newBuilder()
                            .setFlushSoxResampler(FlushSoxResamplerResponse.newBuilder()
                                    .setOutputPtr(OUTPUT_PTR)
                                    .setSize(2)
                                    .buildPartial());
                    yield beginOutput(builder);
                }
                default -> FfiResponse.getDefaultInstance().toByteArray();
            };
        }

        private byte[] beginOutput(FfiResponse.Builder response) {
            synchronized (stateLock) {
                if (dropped) {
                    throw new AssertionError("resampler request reached dropped native handle");
                }
                if (pendingRead || reading) {
                    overlapDetected = true;
                    throw new AssertionError(
                            "concurrent native resampler op overwrote out_buf before prior read");
                }
                generation++;
                short sample = (short) generation;
                outputBytes = new byte[] {(byte) (sample & 0xff), (byte) ((sample >> 8) & 0xff)};
                pendingRead = true;
                return response.buildPartial().toByteArray();
            }
        }

        @Override
        public NativeBuffer allocateBuffer(byte[] bytes) {
            return new NativeBuffer() {
                @Override
                public long address() {
                    return 0x1000L;
                }

                @Override
                public int length() {
                    return bytes.length;
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public byte[] readMemory(long address, int length) {
            if (address != OUTPUT_PTR) {
                throw new AssertionError("unexpected read address " + address);
            }
            byte[] result;
            synchronized (stateLock) {
                if (dropped) {
                    readAfterDrop = true;
                    throw new AssertionError("read native resampler output after handle drop");
                }
                if (!pendingRead) {
                    throw new AssertionError("readMemory without pending resampler output");
                }
                pendingRead = false;
                reading = true;
                result = Arrays.copyOf(outputBytes, length);
            }
            CountDownLatch entered = readEntered;
            CountDownLatch release = readRelease;
            try {
                if (entered != null && release != null) {
                    entered.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS)) {
                            throw new AssertionError("read release timed out");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError("interrupted read", e);
                    }
                }
                return result;
            } finally {
                synchronized (stateLock) {
                    reading = false;
                }
            }
        }

        @Override
        public boolean dropHandle(long handleId) {
            synchronized (stateLock) {
                dropped = true;
            }
            allDrops.add(handleId);
            boolean removed = liveHandles.remove(handleId);
            if (removed) {
                drops.add(handleId);
            }
            return removed;
        }

        @Override
        public void dispose() {
        }
    }
}
