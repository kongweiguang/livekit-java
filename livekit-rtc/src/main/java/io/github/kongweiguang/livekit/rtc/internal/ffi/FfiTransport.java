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
     * Drops a native handle. Returns {@code false} for handle id {@code 0} or
     * when the native runtime reports that the handle was already gone.
     */
    boolean dropHandle(long handleId);

    /** Idempotently disposes the native FFI runtime. */
    void dispose();
}
