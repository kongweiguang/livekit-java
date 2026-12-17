/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Failure at the native FFI boundary, including native library loading,
 * invalid native requests and malformed native responses.
 *
 * <p>Keeping this separate from higher-level exceptions lets callers identify
 * failures caused by the native bridge while still catching
 * {@link LiveKitException} as the single SDK root.
 */
public class FfiException extends LiveKitException {

    private static final long serialVersionUID = 1L;

    public FfiException(String message) {
        super(message);
    }

    public FfiException(String message, Throwable cause) {
        super(message, cause);
    }
}
