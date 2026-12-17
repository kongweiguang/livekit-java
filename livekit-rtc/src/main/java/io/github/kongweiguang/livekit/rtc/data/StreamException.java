/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.LiveKitException;

/**
 * Failure raised by high-level text/byte data stream operations and incoming
 * stream termination (mirrors the Python SDK's {@code StreamError}).
 *
 * <p>The SDK normalizes native {@code StreamError} descriptions into this
 * exception for open/write/close failures, oversized payload rejection,
 * sender-aborted streams and room disconnect while a reader is open.
 */
public class StreamException extends LiveKitException {

    private static final long serialVersionUID = 1L;

    public StreamException(String message) {
        super(message);
    }

    public StreamException(String message, Throwable cause) {
        super(message, cause);
    }
}
