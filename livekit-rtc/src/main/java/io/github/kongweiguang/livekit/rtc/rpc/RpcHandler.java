/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.rpc;

import java.util.concurrent.CompletableFuture;

/**
 * Handler for an incoming RPC method invocation.
 *
 * <p>Return a future completing with the response payload string; throw or
 * complete exceptionally with an {@link RpcError} to send that exact error to
 * the caller. Any other failure is converted to
 * {@link RpcError.ErrorCode#APPLICATION_ERROR}.
 */
@FunctionalInterface
public interface RpcHandler {

    CompletableFuture<String> handle(RpcInvocationData data);
}
