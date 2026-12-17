/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

/**
 * Owned native memory block used to pass Java byte payloads to native FFI
 * requests (for example {@code PublishDataRequest.data_ptr}).
 *
 * <p>The block must remain open until the matching native callback arrives,
 * because Rust may read the pointer asynchronously after the synchronous
 * request call returns. Closing frees the underlying native allocation and is
 * idempotent. Higher layers never see JNA types; only this opaque bridge
 * crosses the transport seam.
 */
public interface NativeBuffer extends AutoCloseable {

    /** Native address to hand to a protobuf {@code data_ptr} field. */
    long address();

    /** Logical payload length in bytes (0 for an empty payload). */
    int length();

    /** Frees the native allocation; idempotent and safe to call late. */
    @Override
    void close();
}
