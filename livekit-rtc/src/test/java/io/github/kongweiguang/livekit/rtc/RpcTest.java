/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.Phase5TestSupport.FakeFfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PerformRpcCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.RpcMethodInvocationEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RpcMethodInvocationResponseRequest;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.rpc.RpcCallInfo;
import io.github.kongweiguang.livekit.rtc.rpc.RpcError;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInterceptor;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInvocationData;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class RpcTest {

    private static final long ROOM_HANDLE = 1101L;
    private static final long LOCAL_HANDLE = 1102L;
    private static final long REMOTE_HANDLE = 1103L;

    private FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;

    @BeforeEach
    void setUp() throws Exception {
        fake = new FakeFfiTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        Phase5TestSupport.emitRemoteParticipant(fake, ROOM_HANDLE, REMOTE_HANDLE, "bob");
        Phase5TestSupport.awaitCondition("bob connected",
                () -> room.remoteParticipants().containsKey("bob"));
    }

    @AfterEach
    void tearDown() {
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.unexpectedDrops).as("unexpected handle drops").isEmpty();
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
    }

    @Test
    void performRpcSuccessAndTimeoutRequestShape() throws Exception {
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.PERFORM_RPC) {
                var perform = request.getPerformRpc();
                fake.emit(FfiEvent.newBuilder()
                        .setPerformRpc(PerformRpcCallback.newBuilder()
                                .setAsyncId(perform.getRequestAsyncId())
                                .setPayload(perform.getMethod() + ":" + perform.getPayload())
                                .buildPartial())
                        .buildPartial());
            }
        };

        String result = room.localParticipant()
                .performRpc("bob", "echo", "hello")
                .get(5, TimeUnit.SECONDS);
        assertThat(result).isEqualTo("echo:hello");
        FfiRequest defaultRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.PERFORM_RPC);
        assertThat(defaultRequest.getPerformRpc().getDestinationIdentity()).isEqualTo("bob");
        assertThat(defaultRequest.getPerformRpc().getMethod()).isEqualTo("echo");
        assertThat(defaultRequest.getPerformRpc().getPayload()).isEqualTo("hello");
        assertThat(defaultRequest.getPerformRpc().getResponseTimeoutMs()).isEqualTo(15_000);

        String custom = room.localParticipant()
                .performRpc("bob", "echo", "timed", Duration.ofSeconds(3))
                .get(5, TimeUnit.SECONDS);
        assertThat(custom).isEqualTo("echo:timed");
        FfiRequest customRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.PERFORM_RPC);
        assertThat(customRequest.getPerformRpc().getResponseTimeoutMs()).isEqualTo(3_000);
    }

    @Test
    void performRpcMapsCustomAndTimeoutErrors() {
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.PERFORM_RPC) {
                var perform = request.getPerformRpc();
                if ("fail".equals(perform.getMethod())) {
                    fake.emit(FfiEvent.newBuilder()
                            .setPerformRpc(PerformRpcCallback.newBuilder()
                                    .setAsyncId(perform.getRequestAsyncId())
                                    .setError(io.github.kongweiguang.livekit.rtc.internal.proto
                                            .RpcError.newBuilder()
                                            .setCode(1777)
                                            .setMessage("custom boom")
                                            .setData("{\"detail\":true}")
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial());
                } else {
                    fake.emit(FfiEvent.newBuilder()
                            .setPerformRpc(PerformRpcCallback.newBuilder()
                                    .setAsyncId(perform.getRequestAsyncId())
                                    .setError(io.github.kongweiguang.livekit.rtc.internal.proto
                                            .RpcError.newBuilder()
                                            .setCode(RpcError.ErrorCode.RESPONSE_TIMEOUT.code())
                                            .setMessage("Response timeout")
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial());
                }
            }
        };

        assertThatThrownBy(() -> room.localParticipant()
                .performRpc("bob", "fail", "x")
                .get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOfSatisfying(RpcError.class, error -> {
                    assertThat(error.code()).isEqualTo(1777);
                    assertThat(error.message()).isEqualTo("custom boom");
                    assertThat(error.data()).isEqualTo("{\"detail\":true}");
                });

        assertThatThrownBy(() -> room.localParticipant()
                .performRpc("bob", "slow", "x")
                .get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOfSatisfying(RpcError.class, error -> {
                    assertThat(error.code())
                            .isEqualTo(RpcError.ErrorCode.RESPONSE_TIMEOUT.code());
                    assertThat(error.data()).isNull();
                });

        RpcError builtIn = RpcError.builtIn(RpcError.ErrorCode.UNSUPPORTED_METHOD, "extra");
        assertThat(builtIn.code()).isEqualTo(1400);
        assertThat(builtIn.message()).isEqualTo("Method not supported at destination");
        assertThat(builtIn.data()).isEqualTo("extra");
    }

    @Test
    void outgoingInterceptorChainRunsInOrderAndSupportsShortCircuiting() throws Exception {
        List<String> trace = new CopyOnWriteArrayList<>();
        AtomicReference<String> observedPayload = new AtomicReference<>();
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.PERFORM_RPC) {
                var perform = request.getPerformRpc();
                observedPayload.set(perform.getPayload());
                trace.add("ffi:" + perform.getPayload());
                fake.emit(FfiEvent.newBuilder()
                        .setPerformRpc(PerformRpcCallback.newBuilder()
                                .setAsyncId(perform.getRequestAsyncId())
                                .setPayload("ok:" + perform.getPayload())
                                .buildPartial())
                        .buildPartial());
            }
        };

        RpcInterceptor outer = (call, next) -> {
            trace.add("outer:" + call.payload());
            return next.apply(new RpcCallInfo(
                    call.destinationIdentity(),
                    call.method(),
                    "outer(" + call.payload() + ")",
                    call.responseTimeout()));
        };
        RpcInterceptor inner = (call, next) -> {
            trace.add("inner:" + call.payload());
            return next.apply(call).thenApply(result -> {
                trace.add("inner-done");
                return result + "!";
            });
        };
        room.localParticipant().addRpcInterceptor(outer);
        room.localParticipant().addRpcInterceptor(inner);
        // Adding the same instance twice is a no-op.
        room.localParticipant().addRpcInterceptor(outer);

        String result = room.localParticipant()
                .performRpc("bob", "echo", "hello")
                .get(5, TimeUnit.SECONDS);
        assertThat(observedPayload.get()).isEqualTo("outer(hello)");
        assertThat(result).isEqualTo("ok:outer(hello)!");
        assertThat(trace).containsExactly(
                "outer:hello",
                "inner:outer(hello)",
                "ffi:outer(hello)",
                "inner-done");

        // Short-circuit: inner returns immediately and does not reach the FFI.
        AtomicInteger requestCount = new AtomicInteger(fake.requests.size());
        room.localParticipant().setRpcInterceptors(List.of(new RpcInterceptor() {
            @Override
            public CompletableFuture<String> intercept(
                    RpcCallInfo call, java.util.function.Function<RpcCallInfo,
                    CompletableFuture<String>> next) {
                return CompletableFuture.completedFuture("short-circuited");
            }
        }));
        assertThat(room.localParticipant().performRpc("bob", "echo", "ignored")
                .get(5, TimeUnit.SECONDS)).isEqualTo("short-circuited");
        assertThat(fake.requests.size()).isEqualTo(requestCount.get());

        room.localParticipant().setRpcInterceptors(List.of());
        assertThat(room.localParticipant().performRpc("bob", "echo", "again")
                .get(5, TimeUnit.SECONDS)).isEqualTo("ok:again");
    }

    @Test
    void incomingRpcMethodsDispatchHandlersAndMapErrors() throws Exception {
        Map<Long, RpcMethodInvocationResponseRequest> responses = new ConcurrentHashMap<>();
        fake.requestHook = request -> {
            if (request.getMessageCase()
                    == FfiRequest.MessageCase.RPC_METHOD_INVOCATION_RESPONSE) {
                var response = request.getRpcMethodInvocationResponse();
                responses.put(response.getInvocationId(), response);
            }
        };

        room.registerRpcMethodSync("echo",
                data -> data.payload() + "|" + data.callerIdentity() + "|" + data.requestId());
        room.localParticipant().registerRpcMethod("async", data ->
                CompletableFuture.supplyAsync(() -> "async:" + data.payload()));
        room.registerRpcMethodSync("fail", data -> {
            throw new RpcError(1777, "custom failure", "custom-data");
        });
        room.localParticipant().registerRpcMethodSync("boom", data -> {
            throw new IllegalStateException("boom");
        });
        room.localParticipant().registerRpcMethod("async-fail", data ->
                CompletableFuture.failedFuture(
                        RpcError.builtIn(RpcError.ErrorCode.RECIPIENT_NOT_FOUND, "gone")));

        assertThat(fake.requests.stream()
                .filter(r -> r.getMessageCase() == FfiRequest.MessageCase.REGISTER_RPC_METHOD)
                .map(r -> r.getRegisterRpcMethod().getMethod())
                .toList()).containsExactlyInAnyOrder(
                        "echo", "async", "fail", "boom", "async-fail");

        emitInvocation(1L, "echo", "req-echo", "hello");
        emitInvocation(2L, "async", "req-async", "world");
        emitInvocation(3L, "fail", "req-fail", "x");
        emitInvocation(4L, "boom", "req-boom", "x");
        emitInvocation(5L, "async-fail", "req-af", "x");
        emitInvocation(6L, "missing", "req-missing", "x");

        Phase5TestSupport.awaitCondition("all rpc responses", () -> responses.size() == 6);

        RpcMethodInvocationResponseRequest echo = responses.get(1L);
        assertThat(echo.getPayload()).isEqualTo("hello|alice|req-echo");
        assertThat(echo.hasError()).isFalse();

        RpcMethodInvocationResponseRequest async = responses.get(2L);
        assertThat(async.getPayload()).isEqualTo("async:world");

        RpcMethodInvocationResponseRequest fail = responses.get(3L);
        assertThat(fail.hasError()).isTrue();
        assertThat(fail.getError().getCode()).isEqualTo(1777);
        assertThat(fail.getError().getMessage()).isEqualTo("custom failure");
        assertThat(fail.getError().getData()).isEqualTo("custom-data");

        RpcMethodInvocationResponseRequest boom = responses.get(4L);
        assertThat(boom.getError().getCode())
                .isEqualTo(RpcError.ErrorCode.APPLICATION_ERROR.code());
        assertThat(boom.getError().getMessage())
                .isEqualTo(RpcError.ErrorCode.APPLICATION_ERROR.defaultMessage());

        RpcMethodInvocationResponseRequest asyncFail = responses.get(5L);
        assertThat(asyncFail.getError().getCode())
                .isEqualTo(RpcError.ErrorCode.RECIPIENT_NOT_FOUND.code());
        assertThat(asyncFail.getError().getData()).isEqualTo("gone");

        RpcMethodInvocationResponseRequest missing = responses.get(6L);
        assertThat(missing.getError().getCode())
                .isEqualTo(RpcError.ErrorCode.UNSUPPORTED_METHOD.code());
        assertThat(missing.getError().getMessage())
                .isEqualTo(RpcError.ErrorCode.UNSUPPORTED_METHOD.defaultMessage());

        // Unregistering removes the local handler and sends the native request.
        room.unregisterRpcMethod("echo");
        assertThat(fake.requests.stream()
                .filter(r -> r.getMessageCase() == FfiRequest.MessageCase.UNREGISTER_RPC_METHOD)
                .map(r -> r.getUnregisterRpcMethod().getMethod())
                .toList()).containsExactly("echo");
        emitInvocation(7L, "echo", "req-echo-2", "again");
        Phase5TestSupport.awaitCondition("unregistered method response",
                () -> responses.containsKey(7L));
        assertThat(responses.get(7L).getError().getCode()).isEqualTo(1400);
    }

    @Test
    void handlerRunsOffControlThreadAndRoomCloseSkipsLateResponse() throws Exception {
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<String> handlerThread = new AtomicReference<>();
        CompletableFuture<String> pending = new CompletableFuture<>();
        room.localParticipant().registerRpcMethod("slow", data -> {
            handlerThread.set(Thread.currentThread().getName());
            handlerEntered.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return pending;
        });

        emitInvocation(21L, "slow", "req-slow", "x");
        assertThat(handlerEntered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(handlerThread.get()).startsWith("livekit-ffi-app-");
        assertThat(handlerThread.get()).doesNotContain("livekit-ffi-control");

        room.close();
        release.countDown();
        pending.complete("late-response");
        Phase5TestSupport.awaitCondition("no late rpc response",
                () -> fake.requests.stream().noneMatch(
                        r -> r.getMessageCase()
                                == FfiRequest.MessageCase.RPC_METHOD_INVOCATION_RESPONSE));
        assertThat(fake.liveHandles).isEmpty();
    }

    private void emitInvocation(long invocationId, String method, String requestId, String payload) {
        fake.emit(FfiEvent.newBuilder()
                .setRpcMethodInvocation(RpcMethodInvocationEvent.newBuilder()
                        .setLocalParticipantHandle(LOCAL_HANDLE)
                        .setInvocationId(invocationId)
                        .setMethod(method)
                        .setRequestId(requestId)
                        .setCallerIdentity("alice")
                        .setPayload(payload)
                        .setResponseTimeoutMs(5_000)
                        .buildPartial())
                .buildPartial());
    }
}
