/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import java.util.function.Consumer;

/**
 * Narrow, mockable boundary between the Java runtime and the native
 * {@code livekit-ffi} library.
 *
 * <p>Protocol messages cross this boundary as raw protobuf bytes so that the
 * native callback thread only copies bytes and hands them to the runtime
 * dispatcher; no JNA types or protobuf deserialization appear here.
 */
public interface FfiTransport {

    /**
     * Starts the native FFI runtime and installs the raw event callback.
     *
     * <p>The callback receives a freshly copied {@code byte[]} per event and
     * must be fast and non-blocking because it is invoked from a native Tokio
     * thread. Exceptions thrown by the callback are swallowed at the JNA
     * boundary and never propagate into native code.
     */
    void initialize(Consumer<byte[]> eventCallback, boolean captureLogs, String sdk, String sdkVersion);

    /**
     * Sends an encoded {@code FfiRequest} and returns a copy of the encoded
     * {@code FfiResponse}.
     *
     * <p>The response handle backing the returned native buffer is always
     * dropped before this method returns or throws.
     *
     * @throws io.github.kongweiguang.livekit.rtc.FfiException if the native layer returns
     *                                     {@code INVALID_HANDLE} or an invalid
     *                                     response descriptor
     */
    byte[] request(byte[] requestBytes);

    /**
     * Sends a request while allowing the caller to perform its final
     * ownership transition immediately before the native ABI call. All
     * transport-side Java allocation, buffer copying and JNA argument setup
     * must complete before {@code beforeNativeCall} runs, so a failure there
     * leaves caller-owned handles untouched.
     */
    default byte[] request(byte[] requestBytes, Runnable beforeNativeCall) {
        java.util.Objects.requireNonNull(beforeNativeCall, "beforeNativeCall");
        beforeNativeCall.run();
        return request(requestBytes);
    }

    /**
     * Allocates a native buffer holding a copy of {@code bytes} and keeps it
     * alive until {@link NativeBuffer#close()}. Even an empty payload allocates
     * a non-null, one-byte native block because Rust may construct a slice from
     * the pointer for a zero-length payload.
     */
    default NativeBuffer allocateBuffer(byte[] bytes) {
        throw new UnsupportedOperationException("allocateBuffer is not implemented by this transport");
    }

    /**
     * Copies {@code length} bytes starting at a native address owned by the
     * native runtime (for example an incoming {@code OwnedBuffer}).
     * Length {@code 0} returns an empty array without dereferencing the
     * address.
     */
    default byte[] readMemory(long address, int length) {
        throw new UnsupportedOperationException("readMemory is not implemented by this transport");
    }

    /**
     * Drops a native handle. Returns {@code false} for handle id {@code 0} or
     * when the native runtime reports that the handle was already gone.
     */
    boolean dropHandle(long handleId);

    /** Idempotently disposes the native FFI runtime. */
    void dispose();
}
