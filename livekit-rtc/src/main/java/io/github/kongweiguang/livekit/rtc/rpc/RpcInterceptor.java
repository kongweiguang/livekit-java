/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.rpc;

import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * Observe or wrap outgoing RPC calls performed by a local participant.
 *
 * <p>Interceptors run in registration order with the first added outermost.
 * Each receives the call and a {@code next} continuation; return
 * {@code next.apply(call)} to pass through, a modified call to rewrite it, or
 * a completed future to short-circuit the call.
 */
@FunctionalInterface
public interface RpcInterceptor {

    CompletableFuture<String> intercept(
            RpcCallInfo call, Function<RpcCallInfo, CompletableFuture<String>> next);
}
