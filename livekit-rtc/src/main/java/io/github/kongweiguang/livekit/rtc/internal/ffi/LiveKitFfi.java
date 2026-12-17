/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import com.sun.jna.Callback;
import com.sun.jna.Library;
import com.sun.jna.Pointer;
import com.sun.jna.ptr.PointerByReference;

/**
 * Direct JNA mirror of the four C entry points exported by {@code livekit-ffi}
 * (upstream {@code rust-sdks/livekit-ffi/src/room_apis/cabi.rs} v0.18.0).
 *
 * <p>ABI notes:
 * <ul>
 *   <li>Rust {@code bool} is one byte, so it is intentionally mapped to
 *       {@code byte} ({@code 0}/{@code 1}) rather than JNA {@code boolean}
 *       (which is 4 bytes on Windows).</li>
 *   <li>{@code size_t} uses {@link SizeT}/{@link SizeTByReference}; never
 *       {@code NativeLong}.</li>
 *   <li>{@code uint64_t} handle ids use {@code long}.</li>
 * </ul>
 *
 * <p>This type is package-private so JNA never leaks outside the
 * {@code internal.ffi} package.
 */
interface LiveKitFfi extends Library {

    void livekit_ffi_initialize(FfiEventCallback callback, byte captureLogs, String sdk, String sdkVersion);

    long livekit_ffi_request(Pointer data, SizeT len, PointerByReference resPtr, SizeTByReference resLen);

    byte livekit_ffi_drop_handle(long handleId);

    void livekit_ffi_dispose();

    /**
     * Native callback invoked from Rust Tokio threads with an encoded
     * {@code FfiEvent} buffer valid only for the duration of this call.
     */
    interface FfiEventCallback extends Callback {
        void invoke(Pointer data, SizeT len);
    }
}
