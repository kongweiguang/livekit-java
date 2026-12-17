/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.rpc;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import java.util.Map;

/**
 * Specialized RPC failure carrying the wire error code, message and optional
 * application data payload.
 *
 * <p>Throwing an {@code RpcError} from a registered RPC handler forwards the
 * exact code/message/data to the caller; any other exception is converted to
 * {@link ErrorCode#APPLICATION_ERROR}. Built-in codes 1400-1505 mirror the
 * Python SDK, while applications may use custom codes.
 */
public class RpcError extends LiveKitException {

    private static final long serialVersionUID = 1L;

    /** Built-in RPC error codes defined by the LiveKit protocol. */
    public enum ErrorCode {
        APPLICATION_ERROR(1500, "Application error in method handler"),
        CONNECTION_TIMEOUT(1501, "Connection timeout"),
        RESPONSE_TIMEOUT(1502, "Response timeout"),
        RECIPIENT_DISCONNECTED(1503, "Recipient disconnected"),
        RESPONSE_PAYLOAD_TOO_LARGE(1504, "Response payload too large"),
        SEND_FAILED(1505, "Failed to send"),

        UNSUPPORTED_METHOD(1400, "Method not supported at destination"),
        RECIPIENT_NOT_FOUND(1401, "Recipient not found"),
        REQUEST_PAYLOAD_TOO_LARGE(1402, "Request payload too large"),
        UNSUPPORTED_SERVER(1403, "RPC not supported by server"),
        UNSUPPORTED_VERSION(1404, "Unsupported RPC version");

        private final int code;
        private final String defaultMessage;

        ErrorCode(int code, String defaultMessage) {
            this.code = code;
            this.defaultMessage = defaultMessage;
        }

        public int code() {
            return code;
        }

        public String defaultMessage() {
            return defaultMessage;
        }

        public static ErrorCode fromCode(int code) {
            for (ErrorCode value : values()) {
                if (value.code == code) {
                    return value;
                }
            }
            return null;
        }
    }

    private static final Map<Integer, String> DEFAULT_MESSAGES = Map.ofEntries(
            Map.entry(ErrorCode.APPLICATION_ERROR.code(), ErrorCode.APPLICATION_ERROR.defaultMessage()),
            Map.entry(ErrorCode.CONNECTION_TIMEOUT.code(), ErrorCode.CONNECTION_TIMEOUT.defaultMessage()),
            Map.entry(ErrorCode.RESPONSE_TIMEOUT.code(), ErrorCode.RESPONSE_TIMEOUT.defaultMessage()),
            Map.entry(ErrorCode.RECIPIENT_DISCONNECTED.code(), ErrorCode.RECIPIENT_DISCONNECTED.defaultMessage()),
            Map.entry(ErrorCode.RESPONSE_PAYLOAD_TOO_LARGE.code(), ErrorCode.RESPONSE_PAYLOAD_TOO_LARGE.defaultMessage()),
            Map.entry(ErrorCode.SEND_FAILED.code(), ErrorCode.SEND_FAILED.defaultMessage()),
            Map.entry(ErrorCode.UNSUPPORTED_METHOD.code(), ErrorCode.UNSUPPORTED_METHOD.defaultMessage()),
            Map.entry(ErrorCode.RECIPIENT_NOT_FOUND.code(), ErrorCode.RECIPIENT_NOT_FOUND.defaultMessage()),
            Map.entry(ErrorCode.REQUEST_PAYLOAD_TOO_LARGE.code(), ErrorCode.REQUEST_PAYLOAD_TOO_LARGE.defaultMessage()),
            Map.entry(ErrorCode.UNSUPPORTED_SERVER.code(), ErrorCode.UNSUPPORTED_SERVER.defaultMessage()),
            Map.entry(ErrorCode.UNSUPPORTED_VERSION.code(), ErrorCode.UNSUPPORTED_VERSION.defaultMessage()));

    private final int code;
    private final String errorMessage;
    private final String data;

    public RpcError(int code, String message, String data) {
        super(message == null ? "" : message);
        this.code = code;
        this.errorMessage = message == null ? "" : message;
        this.data = data;
    }

    public RpcError(int code, String message) {
        this(code, message, null);
    }

    /** Numeric wire error code. */
    public int code() {
        return code;
    }

    /** Human-readable error message. */
    public String message() {
        return errorMessage;
    }

    /** Optional application-defined data payload, or {@code null}. */
    public String data() {
        return data;
    }

    /** Creates a built-in error using its canonical message. */
    public static RpcError builtIn(ErrorCode code) {
        return builtIn(code, null);
    }

    /** Creates a built-in error with an optional data payload. */
    public static RpcError builtIn(ErrorCode code, String data) {
        if (code == null) {
            throw new IllegalArgumentException("code must not be null");
        }
        return new RpcError(code.code(), code.defaultMessage(), data);
    }

    /** Creates a built-in error by numeric code when recognized. */
    public static RpcError builtIn(int code, String data) {
        String message = DEFAULT_MESSAGES.get(code);
        if (message == null) {
            throw new IllegalArgumentException("Unknown built-in RPC error code " + code);
        }
        return new RpcError(code, message, data);
    }
}
