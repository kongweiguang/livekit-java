/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Signals a failure to establish or complete a LiveKit room connection.
 *
 * <p>Native connect error strings are surfaced through this exception so
 * application code never depends on internal FFI or protobuf error types.
 */
public class ConnectException extends LiveKitException {

    private static final long serialVersionUID = 1L;

    public ConnectException(String message) {
        super(message);
    }

    public ConnectException(String message, Throwable cause) {
        super(message, cause);
    }
}
