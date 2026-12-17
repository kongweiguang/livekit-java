/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.LiveKitException;

/**
 * Raised when pushing a frame to a {@link LocalDataTrack} fails.
 *
 * <p>Reasons include an unpublished track, a disconnected room, an invalid
 * handle, or a full native push queue. {@link #code()} carries the numeric
 * native {@code LocalDataTrackTryPushErrorCode}.
 */
public final class PushFrameException extends LiveKitException {

    private static final long serialVersionUID = 1L;

    private final int code;

    public PushFrameException(String message) {
        this(0, message, null);
    }

    public PushFrameException(int code, String message) {
        this(code, message, null);
    }

    public PushFrameException(int code, String message, Throwable cause) {
        super(message == null || message.isEmpty()
                ? "Failed to push data track frame"
                : message, cause);
        this.code = code;
    }

    /** Numeric native error code (0 when unknown). */
    public int code() {
        return code;
    }
}
