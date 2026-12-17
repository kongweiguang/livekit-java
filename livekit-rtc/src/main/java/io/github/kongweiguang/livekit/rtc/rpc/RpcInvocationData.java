/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.rpc;

import java.time.Duration;

/**
 * Data passed to an incoming RPC method handler.
 *
 * @param requestId unique request identifier shared by caller and handler
 * @param callerIdentity identity of the calling participant
 * @param payload request payload string
 * @param responseTimeout maximum time the caller will wait for a response
 */
public record RpcInvocationData(
        String requestId,
        String callerIdentity,
        String payload,
        Duration responseTimeout) {

    public RpcInvocationData {
        requestId = requestId == null ? "" : requestId;
        callerIdentity = callerIdentity == null ? "" : callerIdentity;
        payload = payload == null ? "" : payload;
        responseTimeout = responseTimeout == null ? Duration.ZERO : responseTimeout;
    }
}
