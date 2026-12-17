/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Optional process-wide observer for native FFI panic events.
 *
 * <p>The handler is invoked on the SDK application callback executor, never on
 * the native Tokio callback thread or the ordered control dispatcher thread.
 * Passing {@code null} to {@link LiveKitRtc#setPanicHandler(PanicHandler)}
 * restores the default SLF4J error logging behavior.
 */
@FunctionalInterface
public interface PanicHandler {

    /**
     * Called once when the process-wide FFI runtime enters the terminal
     * {@code FAILED} state.
     *
     * @param error panic failure carrying the native panic message
     */
    void onPanic(FfiPanicException error);
}
