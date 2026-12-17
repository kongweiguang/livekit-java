/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;

/**
 * Process-wide runtime controls for the LiveKit realtime SDK.
 *
 * <p>Most application code interacts with {@code Room} and other high-level
 * types; this class only exposes the panic observer hook and an explicit
 * graceful shutdown entry point for hosts that want deterministic teardown
 * before JVM exit.
 */
public final class LiveKitRtc {

    private LiveKitRtc() {
    }

    /**
     * Installs the process-wide native panic observer.
     *
     * <p>Passing {@code null} resets the handler to the default SLF4J error
     * logger. The handler is dispatched on the application callback executor
     * and its exceptions are isolated from the runtime.
     *
     * @param handler panic handler, or {@code null} to restore default logging
     */
    public static void setPanicHandler(PanicHandler handler) {
        FfiRuntime.setDefaultPanicHandler(handler);
    }

    /**
     * Explicitly shuts down the process-wide FFI runtime.
     *
     * <p>This method is safe and idempotent even if the runtime was never
     * started; it never lazily initializes the native library.
     */
    public static void shutdown() {
        FfiRuntime.shutdownSingleton();
    }

    /** Package-private test seam: live owned native handles without lazy init. */
    static int liveNativeHandleCount() {
        return FfiRuntime.liveHandleCountOfSingleton();
    }

    /** Package-private test seam: pending async operations without lazy init. */
    static int pendingNativeOperationCount() {
        return FfiRuntime.pendingOperationCountOfSingleton();
    }
}
