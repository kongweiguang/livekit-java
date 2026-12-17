/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Root unchecked exception for LiveKit SDK failures.
 *
 * <p>The SDK translates native FFI, transport and protocol failures into this
 * hierarchy so application code never has to depend on internal JNA or
 * protobuf exception types.
 */
public class LiveKitException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public LiveKitException(String message) {
        super(message);
    }

    public LiveKitException(String message, Throwable cause) {
        super(message, cause);
    }
}
