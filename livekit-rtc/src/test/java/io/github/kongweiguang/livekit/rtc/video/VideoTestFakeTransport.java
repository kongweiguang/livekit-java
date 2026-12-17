/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

/** Deterministic in-memory {@link FfiTransport} shared by video unit tests. */
final class VideoTestFakeTransport implements FfiTransport {

    private volatile Consumer<byte[]> callback;
    volatile Consumer<FfiRequest> requestHook;
    volatile Function<FfiRequest, FfiResponse> requestHandler =
            request -> FfiResponse.getDefaultInstance();

    final List<FfiRequest> requests = new CopyOnWriteArrayList<>();
    final List<Long> allDrops = new CopyOnWriteArrayList<>();
    final List<Long> dropsAfterDispose = new CopyOnWriteArrayList<>();
    final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();
    final Map<Long, byte[]> memory = new ConcurrentHashMap<>();
    private final Map<Long, FakeNativeBuffer> buffers = new ConcurrentHashMap<>();
    private final List<FakeNativeBuffer> allocatedBuffers = new CopyOnWriteArrayList<>();
    private final AtomicLong nextAddress = new AtomicLong(0x100000L);
    final AtomicInteger disposeCalls = new AtomicInteger();
    private volatile boolean disposed;

    void trackHandle(long handleId) {
        liveHandles.add(handleId);
    }

    void preloadMemory(long address, byte[] bytes) {
        memory.put(address, bytes.clone());
    }

    FakeNativeBuffer lastBuffer() {
        return allocatedBuffers.get(allocatedBuffers.size() - 1);
    }

    int openBufferCount() {
        int open = 0;
        for (FakeNativeBuffer buffer : allocatedBuffers) {
            if (!buffer.closed) {
                open++;
            }
        }
        return open;
    }

    void emit(FfiEvent event) {
        Consumer<byte[]> current = callback;
        if (current == null) {
            throw new IllegalStateException("transport not initialized");
        }
        current.accept(event.toByteArray());
    }

    FfiRequest lastRequest(FfiRequest.MessageCase messageCase) {
        for (int i = requests.size() - 1; i >= 0; i--) {
            FfiRequest request = requests.get(i);
            if (request.getMessageCase() == messageCase) {
                return request;
            }
        }
        return null;
    }

    int requestCount(FfiRequest.MessageCase messageCase) {
        int count = 0;
        for (FfiRequest request : requests) {
            if (request.getMessageCase() == messageCase) {
                count++;
            }
        }
        return count;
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
        requests.add(request);
        Consumer<FfiRequest> hook = requestHook;
        if (hook != null) {
            hook.accept(request);
        }
        FfiResponse response = requestHandler.apply(request);
        return (response == null ? FfiResponse.getDefaultInstance() : response).toByteArray();
    }

    @Override
    public NativeBuffer allocateBuffer(byte[] bytes) {
        long address = nextAddress.addAndGet(128L);
        FakeNativeBuffer buffer = new FakeNativeBuffer(address, bytes);
        buffers.put(address, buffer);
        memory.put(address, bytes.clone());
        allocatedBuffers.add(buffer);
        return new NativeBuffer() {
            @Override
            public long address() {
                return address;
            }

            @Override
            public int length() {
                return bytes.length;
            }

            @Override
            public void close() {
                if (buffer.closed) {
                    return;
                }
                buffer.closed = true;
                buffers.remove(address, buffer);
                memory.remove(address);
            }
        };
    }

    @Override
    public byte[] readMemory(long address, int length) {
        if (length < 0) {
            throw new IllegalArgumentException("negative length");
        }
        if (length == 0) {
            return new byte[0];
        }
        byte[] value = memory.get(address);
        if (value == null) {
            throw new IllegalArgumentException("unmapped native address " + address);
        }
        if (length > value.length) {
            throw new IllegalArgumentException("read past end of native buffer");
        }
        return Arrays.copyOf(value, length);
    }

    @Override
    public boolean dropHandle(long handleId) {
        if (handleId == 0L) {
            return false;
        }
        if (disposed) {
            dropsAfterDispose.add(handleId);
            return false;
        }
        boolean removed = liveHandles.remove(handleId);
        allDrops.add(handleId);
        return removed;
    }

    @Override
    public void dispose() {
        disposeCalls.incrementAndGet();
        disposed = true;
    }

    static final class FakeNativeBuffer {
        final long address;
        final byte[] bytes;
        volatile boolean closed;

        FakeNativeBuffer(long address, byte[] bytes) {
            this.address = address;
            this.bytes = bytes.clone();
        }
    }
}
