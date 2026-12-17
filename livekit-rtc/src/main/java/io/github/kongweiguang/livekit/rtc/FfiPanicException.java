/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Signals that the native LiveKit FFI runtime reported an unrecoverable panic
 * event (or that its control event queue overflowed and the runtime was moved
 * to the terminal {@code FAILED} state).
 *
 * <p>The Java process is intentionally not terminated. Callers observe this
 * exception through in-flight futures, terminal stream/room failure callbacks
 * and the optional {@link PanicHandler}.
 */
public class FfiPanicException extends LiveKitException {

    private static final long serialVersionUID = 1L;

    public FfiPanicException(String message) {
        super(message);
    }

    public FfiPanicException(String message, Throwable cause) {
        super(message, cause);
    }
}
