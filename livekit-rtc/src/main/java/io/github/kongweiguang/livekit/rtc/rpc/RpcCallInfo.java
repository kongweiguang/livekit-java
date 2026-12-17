/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.rpc;

import java.time.Duration;

/**
 * An outgoing RPC call passed through {@link RpcInterceptor} chains.
 *
 * @param destinationIdentity identity of the participant being called
 * @param method method name
 * @param payload request payload
 * @param responseTimeout response timeout used for the call
 */
public record RpcCallInfo(
        String destinationIdentity,
        String method,
        String payload,
        Duration responseTimeout) {

    public RpcCallInfo {
        destinationIdentity = destinationIdentity == null ? "" : destinationIdentity;
        method = method == null ? "" : method;
        payload = payload == null ? "" : payload;
    }
}
