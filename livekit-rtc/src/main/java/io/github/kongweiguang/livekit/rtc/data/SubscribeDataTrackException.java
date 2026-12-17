/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.LiveKitException;

/**
 * Raised when a remote data track subscription fails or ends with an error.
 *
 * <p>{@link #code()} carries the numeric native
 * {@code SubscribeDataTrackErrorCode} value when provided by FFI.
 */
public final class SubscribeDataTrackException extends LiveKitException {

    private static final long serialVersionUID = 1L;

    private final int code;

    public SubscribeDataTrackException(String message) {
        this(0, message, null);
    }

    public SubscribeDataTrackException(int code, String message) {
        this(code, message, null);
    }

    public SubscribeDataTrackException(int code, String message, Throwable cause) {
        super(message == null || message.isEmpty()
                ? "Failed to subscribe to data track"
                : message, cause);
        this.code = code;
    }

    /** Numeric native error code (0 when unknown). */
    public int code() {
        return code;
    }
}
