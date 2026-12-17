/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import com.sun.jna.CallbackThreadInitializer;
import com.sun.jna.Library;
import com.sun.jna.Memory;
import com.sun.jna.Native;
import com.sun.jna.Pointer;
import com.sun.jna.ptr.PointerByReference;
import io.github.kongweiguang.livekit.rtc.FfiException;
import java.lang.ref.Reference;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JNA-backed {@link FfiTransport} for {@code livekit-ffi} v0.18.0.
 *
 * <p>Memory-safety invariants enforced here:
 * <ul>
 *   <li>Rust {@code bool} arguments are encoded as explicit one-byte values.</li>
 *   <li>Request buffers are never null even for zero-length requests, because
 *       Rust {@code slice::from_raw_parts(NULL, 0)} is undefined behavior.</li>
 *   <li>The request {@link Memory} stays reachable via
 *       {@link Reference#reachabilityFence} until the synchronous native call
 *       returns.</li>
 *   <li>Response bytes are copied before the response handle is dropped in a
 *       {@code finally} block, so the native buffer is never read after free
 *       and the handle never leaks.</li>
 *   <li>The native event callback copies bytes immediately and swallows every
 *       {@link Throwable}, preventing Java exceptions from unwinding through
 *       the Rust callback frame.</li>
 * </ul>
 */
public final class JnaFfiTransport implements FfiTransport {

    private static final Logger LOGGER = LoggerFactory.getLogger(JnaFfiTransport.class);

    private static final byte RUST_BOOL_FALSE = 0;
    private static final byte RUST_BOOL_TRUE = 1;
    private static final long INVALID_HANDLE = 0L;
    private static final String CALLBACK_THREAD_NAME = "livekit-ffi-callback";

    private final LiveKitFfi library;
    private final LiveKitFfi.FfiEventCallback callback;
    private final Object lifecycleLock = new Object();
    /**
     * Transport-level lifecycle barrier: every native call holds the read lock
     * while dispose requires the write lock, so direct transport users (and
     * FfiHandle/Cleaner drops) can never enter native code concurrently with
     * or after {@code livekit_ffi_dispose()}. Runtime-level barriers remain
     * the primary admission gate.
     */
    private final ReentrantReadWriteLock lifecycleGate = new ReentrantReadWriteLock();

    private volatile Consumer<byte[]> eventConsumer;
    private volatile boolean initialized;
    private volatile boolean disposed;

    /** Loads the platform native library resolved by {@link NativeLoader}. */
    public JnaFfiTransport() {
        this(loadLibrary());
    }

    /**
     * Injection seam for deterministic unit tests with a fake
     * {@link LiveKitFfi}; production always loads through JNA.
     */
    JnaFfiTransport(LiveKitFfi library) {
        this.library = Objects.requireNonNull(library, "library");
        this.callback = new LiveKitFfi.FfiEventCallback() {
            @Override
            public void invoke(Pointer data, SizeT len) {
                deliverNativeEvent(data, len);
            }
        };

        // daemon=true: native Tokio callback threads must never keep the JVM alive.
        // detach=false: keep the thread attached across the high-frequency audio/video
        // callback stream instead of re-attaching after every single frame. JNA
        // releases the attachment when the native thread exits.
        Native.setCallbackThreadInitializer(
                callback, new CallbackThreadInitializer(true, false, CALLBACK_THREAD_NAME));
    }

    private static LiveKitFfi loadLibrary() {
        String absolutePath = NativeLoader.resolveLibraryPath();
        // Rust C strings are UTF-8; pin the encoding instead of relying on JNA defaults.
        return Native.load(absolutePath, LiveKitFfi.class, Map.of(Library.OPTION_STRING_ENCODING, "UTF-8"));
    }

    @Override
    public void initialize(Consumer<byte[]> eventCallback, boolean captureLogs, String sdk, String sdkVersion) {
        Objects.requireNonNull(eventCallback, "eventCallback");
        Objects.requireNonNull(sdk, "sdk");
        Objects.requireNonNull(sdkVersion, "sdkVersion");

        synchronized (lifecycleLock) {
            if (disposed) {
                throw new IllegalStateException("FfiTransport is already disposed");
            }
            if (initialized) {
                throw new IllegalStateException("FfiTransport is already initialized");
            }
            lifecycleGate.writeLock().lock();
            try {
                // Publish the consumer before entering native code: the runtime may emit
                // logs or callbacks synchronously from inside livekit_ffi_initialize.
                this.eventConsumer = eventCallback;
                try {
                    library.livekit_ffi_initialize(
                            callback, captureLogs ? RUST_BOOL_TRUE : RUST_BOOL_FALSE, sdk, sdkVersion);
                    this.initialized = true;
                } catch (RuntimeException | Error e) {
                    this.eventConsumer = null;
                    throw e;
                }
            } finally {
                lifecycleGate.writeLock().unlock();
            }
        }
    }

    @Override
    public byte[] request(byte[] requestBytes) {
        return request(requestBytes, () -> { });
    }

    @Override
    public byte[] request(byte[] requestBytes, Runnable beforeNativeCall) {
        Objects.requireNonNull(requestBytes, "requestBytes");
        Objects.requireNonNull(beforeNativeCall, "beforeNativeCall");
        lifecycleGate.readLock().lock();
        try {
            if (!initialized) {
                throw new IllegalStateException("FfiTransport is not initialized");
            }
            if (disposed) {
                throw new IllegalStateException("FfiTransport is already disposed");
            }

            int requestLength = requestBytes.length;
            // Rust creates a slice from this pointer even when len == 0; a null pointer
            // would be UB, so always allocate at least one byte.
            Memory requestMemory = new Memory(Math.max(1L, requestLength));
            if (requestLength > 0) {
                requestMemory.write(0L, requestBytes, 0, requestLength);
            }

            PointerByReference responsePtr = new PointerByReference();
            SizeTByReference responseLen = new SizeTByReference(SizeT.ZERO);
            SizeT requestSize = new SizeT(requestLength);

            long handleId;
            try {
                // All Java/JNA argument preparation is complete; only now may
                // the caller perform its final OWNED -> CONSUMED transition.
                beforeNativeCall.run();
                handleId = library.livekit_ffi_request(
                        requestMemory, requestSize, responsePtr, responseLen);
            } finally {
                // The native call is synchronous, but GC may still move collection before
                // the native frame has finished reading the request buffer.
                Reference.reachabilityFence(requestMemory);
            }

            if (handleId == INVALID_HANDLE) {
                throw new FfiException("Native livekit-ffi rejected request (INVALID_HANDLE)");
            }

            byte[] response;
            RuntimeException readFailure = null;
            try {
                response = readResponse(responsePtr, responseLen, handleId);
            } catch (RuntimeException e) {
                readFailure = e;
                throw e;
            } finally {
                try {
                    dropHandle(handleId);
                } catch (RuntimeException dropFailure) {
                    if (readFailure != null) {
                        readFailure.addSuppressed(dropFailure);
                    } else {
                        throw dropFailure;
                    }
                }
            }
            return response;
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    @Override
    public NativeBuffer allocateBuffer(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        lifecycleGate.readLock().lock();
        try {
            if (disposed) {
                throw new IllegalStateException("FfiTransport is already disposed");
            }
            int length = bytes.length;
            // Match the request contract: Rust may form a slice from this pointer
            // even when data_len is zero, so never allocate a zero-byte block.
            Memory memory = new Memory(Math.max(1L, length));
            if (length > 0) {
                memory.write(0L, bytes, 0, length);
            }
            return new JnaNativeBuffer(memory, length);
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    @Override
    public byte[] readMemory(long address, int length) {
        if (length < 0) {
            throw new IllegalArgumentException("length must be non-negative: " + length);
        }
        lifecycleGate.readLock().lock();
        try {
            if (disposed) {
                throw new IllegalStateException("FfiTransport is already disposed");
            }
            if (length == 0) {
                return new byte[0];
            }
            if (address == 0L) {
                throw new IllegalArgumentException(
                        "Native address must be non-zero when reading " + length + " bytes");
            }
            return new Pointer(address).getByteArray(0, length);
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    @Override
    public boolean dropHandle(long handleId) {
        lifecycleGate.readLock().lock();
        try {
            if (handleId == INVALID_HANDLE || disposed) {
                return false;
            }
            return library.livekit_ffi_drop_handle(handleId) != 0;
        } finally {
            lifecycleGate.readLock().unlock();
        }
    }

    @Override
    public void dispose() {
        synchronized (lifecycleLock) {
            if (disposed) {
                return;
            }
            lifecycleGate.writeLock().lock();
            try {
                disposed = true;
                eventConsumer = null;
                if (initialized) {
                    initialized = false;
                    library.livekit_ffi_dispose();
                }
            } finally {
                lifecycleGate.writeLock().unlock();
            }
        }
    }

    private static byte[] readResponse(PointerByReference responsePtr, SizeTByReference responseLen, long handleId) {
        SizeT rawLength = responseLen.getValue();
        if (rawLength == null) {
            throw new FfiException("Native livekit-ffi returned null response length for handle "
                    + Long.toUnsignedString(handleId));
        }
        int length;
        try {
            length = rawLength.toIntExact();
        } catch (ArithmeticException e) {
            throw new FfiException("Native livekit-ffi returned out-of-range response length " + rawLength
                    + " for handle " + Long.toUnsignedString(handleId), e);
        }
        if (length == 0) {
            return new byte[0];
        }
        Pointer pointer = responsePtr.getValue();
        if (pointer == null) {
            throw new FfiException("Native livekit-ffi returned null response pointer for length " + length
                    + " (handle " + Long.toUnsignedString(handleId) + ")");
        }
        return pointer.getByteArray(0, length);
    }

    /** JNA-backed {@link NativeBuffer}; the only place that closes {@link Memory}. */
    private static final class JnaNativeBuffer implements NativeBuffer {

        private final Memory memory;
        private final int length;
        private final AtomicBoolean closed = new AtomicBoolean();

        private JnaNativeBuffer(Memory memory, int length) {
            this.memory = memory;
            this.length = length;
        }

        @Override
        public long address() {
            if (closed.get()) {
                throw new IllegalStateException("NativeBuffer is already closed");
            }
            return Pointer.nativeValue(memory);
        }

        @Override
        public int length() {
            return length;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                memory.close();
            }
        }
    }

    private void deliverNativeEvent(Pointer data, SizeT len) {
        try {
            if (len == null) {
                return;
            }
            int length = len.toIntExact();
            if (length > 0 && data == null) {
                LOGGER.warn("Ignoring native FFI event with null data pointer and length {}", length);
                return;
            }
            byte[] payload = length == 0 ? new byte[0] : data.getByteArray(0, length);
            Consumer<byte[]> consumer = this.eventConsumer;
            if (consumer != null) {
                consumer.accept(payload);
            }
        } catch (Throwable t) {
            // Never let a Java exception escape into a Rust callback frame.
            try {
                LOGGER.warn("Native FFI event callback failed; event dropped", t);
            } catch (Throwable ignored) {
                // Logging must not break the native callback contract either.
            }
        }
    }
}
