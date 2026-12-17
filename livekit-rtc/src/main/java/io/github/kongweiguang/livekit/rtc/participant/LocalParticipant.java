/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.participant;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.data.LocalDataTrack;
import io.github.kongweiguang.livekit.rtc.data.SendFileOptions;
import io.github.kongweiguang.livekit.rtc.data.SendTextOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamBytesOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamTextOptions;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.Transcription;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PerformRpcCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PerformRpcRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RegisterRpcMethodRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.UnregisterRpcMethodRequest;
import io.github.kongweiguang.livekit.rtc.internal.room.RoomInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.rpc.RpcCallInfo;
import io.github.kongweiguang.livekit.rtc.rpc.RpcError;
import io.github.kongweiguang.livekit.rtc.rpc.RpcHandler;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInterceptor;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInvocationData;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.ParticipantTrackPermission;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * The participant representing the local client in a room.
 *
 * <p>Publishing, data, metadata and subscription-permission operations submit
 * native requests through the room session and complete on the room's serial
 * lane, keeping local publication state consistent with inbound room events.
 */
public final class LocalParticipant extends Participant {

    private static final Duration DEFAULT_RPC_RESPONSE_TIMEOUT = Duration.ofSeconds(15);

    private final Room room;
    private final Object publicationLock = new Object();
    private final Map<String, LocalTrackPublication> publications = new LinkedHashMap<>();
    private volatile Map<String, LocalTrackPublication> publicationsView = Map.of();
    private final ConcurrentHashMap<String, RpcHandler> rpcHandlers = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<RpcInterceptor> rpcInterceptors =
            new CopyOnWriteArrayList<>();

    /** Internal SDK constructor used when installing the connect snapshot. */
    public LocalParticipant(Room room, ParticipantSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
        this.room = Objects.requireNonNull(room, "room");
    }

    @Override
    public Map<String, LocalTrackPublication> trackPublications() {
        return publicationsView;
    }

    public CompletableFuture<LocalTrackPublication> publishTrack(LocalTrack track) {
        return publishTrack(track, TrackPublishOptions.defaults());
    }

    public CompletableFuture<LocalTrackPublication> publishTrack(
            LocalTrack track, TrackPublishOptions options) {
        Objects.requireNonNull(track, "track");
        Objects.requireNonNull(options, "options");
        return RoomInternals.domain(room).publishTrack(track, options);
    }

    public CompletableFuture<Void> unpublishTrack(String trackSid) {
        Objects.requireNonNull(trackSid, "trackSid");
        return RoomInternals.domain(room).unpublishTrack(trackSid);
    }

    /** Publishes a new local data track with the given stable name. */
    public CompletableFuture<LocalDataTrack> publishDataTrack(String name) {
        Objects.requireNonNull(name, "name");
        return RoomInternals.domain(room).publishDataTrack(name);
    }

    public CompletableFuture<Void> publishData(byte[] payload) {
        return publishData(payload, DataPublishOptions.defaults());
    }

    public CompletableFuture<Void> publishData(byte[] payload, DataPublishOptions options) {
        Objects.requireNonNull(payload, "payload");
        return RoomInternals.domain(room).publishData(payload, options);
    }

    public CompletableFuture<Void> setMetadata(String metadata) {
        Objects.requireNonNull(metadata, "metadata");
        return RoomInternals.domain(room).setMetadata(metadata);
    }

    public CompletableFuture<Void> setName(String name) {
        Objects.requireNonNull(name, "name");
        return RoomInternals.domain(room).setName(name);
    }

    public CompletableFuture<Void> setAttributes(Map<String, String> attributes) {
        Objects.requireNonNull(attributes, "attributes");
        return RoomInternals.domain(room).setAttributes(attributes);
    }

    public CompletableFuture<Void> setTrackSubscriptionPermissions(
            boolean allowAllParticipants, List<ParticipantTrackPermission> permissions) {
        List<ParticipantTrackPermission> effective =
                permissions == null ? List.of() : List.copyOf(permissions);
        return RoomInternals.domain(room)
                .setTrackSubscriptionPermissions(allowAllParticipants, effective);
    }

    // ------------------------------------------------------------------
    // Data streams, transcription and SIP DTMF
    // ------------------------------------------------------------------

    public CompletableFuture<TextStreamInfo> sendText(String text, String topic) {
        return RoomInternals.domain(room).dataStreams()
                .sendText(text, topic, SendTextOptions.defaults());
    }

    public CompletableFuture<TextStreamInfo> sendText(String text) {
        return sendText(text, "");
    }

    public CompletableFuture<TextStreamInfo> sendText(
            String text, String topic, SendTextOptions options) {
        return RoomInternals.domain(room).dataStreams().sendText(text, topic, options);
    }

    public CompletableFuture<TextStreamWriter> streamText(String topic) {
        return RoomInternals.domain(room).dataStreams()
                .streamText(topic, StreamTextOptions.defaults());
    }

    public CompletableFuture<TextStreamWriter> streamText(
            String topic, StreamTextOptions options) {
        return RoomInternals.domain(room).dataStreams().streamText(topic, options);
    }

    public CompletableFuture<ByteStreamInfo> sendFile(Path filePath, String topic) {
        return RoomInternals.domain(room).dataStreams()
                .sendFile(filePath, topic, SendFileOptions.defaults());
    }

    public CompletableFuture<ByteStreamInfo> sendFile(
            Path filePath, String topic, SendFileOptions options) {
        return RoomInternals.domain(room).dataStreams().sendFile(filePath, topic, options);
    }

    public CompletableFuture<ByteStreamWriter> streamBytes(String name, String topic) {
        return RoomInternals.domain(room).dataStreams()
                .streamBytes(name, topic, StreamBytesOptions.defaults());
    }

    public CompletableFuture<ByteStreamWriter> streamBytes(
            String name, String topic, StreamBytesOptions options) {
        return RoomInternals.domain(room).dataStreams().streamBytes(name, topic, options);
    }

    public CompletableFuture<Void> publishTranscription(Transcription transcription) {
        Objects.requireNonNull(transcription, "transcription");
        return RoomInternals.domain(room).dataStreams().publishTranscription(transcription);
    }

    public CompletableFuture<Void> publishDtmf(int code, String digit) {
        return RoomInternals.domain(room).dataStreams().publishDtmf(code, digit);
    }

    // ------------------------------------------------------------------
    // RPC
    // ------------------------------------------------------------------

    public CompletableFuture<String> performRpc(
            String destinationIdentity, String method, String payload) {
        return performRpc(destinationIdentity, method, payload,
                DEFAULT_RPC_RESPONSE_TIMEOUT);
    }

    public CompletableFuture<String> performRpc(
            String destinationIdentity,
            String method,
            String payload,
            Duration responseTimeout) {
        Objects.requireNonNull(destinationIdentity, "destinationIdentity");
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(payload, "payload");
        Duration timeout = responseTimeout == null
                ? DEFAULT_RPC_RESPONSE_TIMEOUT : responseTimeout;
        if (timeout.isNegative()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("responseTimeout must not be negative"));
        }
        if (!room.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        RpcCallInfo call = new RpcCallInfo(destinationIdentity, method, payload, timeout);
        List<RpcInterceptor> snapshot = List.copyOf(rpcInterceptors);
        Function<RpcCallInfo, CompletableFuture<String>> chain = this::performRpcFfi;
        for (int i = snapshot.size() - 1; i >= 0; i--) {
            RpcInterceptor interceptor = snapshot.get(i);
            Function<RpcCallInfo, CompletableFuture<String>> downstream = chain;
            chain = current -> {
                try {
                    CompletableFuture<String> future = interceptor.intercept(current, downstream);
                    return future != null ? future : CompletableFuture.failedFuture(
                            new LiveKitException("RPC interceptor returned null future"));
                } catch (Throwable t) {
                    return CompletableFuture.failedFuture(t);
                }
            };
        }
        try {
            return chain.apply(call);
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
    }

    private CompletableFuture<String> performRpcFfi(RpcCallInfo call) {
        FfiRuntime runtime = RoomInternals.runtime(room);
        Duration timeout = call.responseTimeout();
        try {
            return withNativeHandle(localHandle -> runtime.sendAsyncRequest(
                    asyncId -> {
                        PerformRpcRequest.Builder builder = PerformRpcRequest.newBuilder()
                                .setLocalParticipantHandle(localHandle)
                                .setDestinationIdentity(call.destinationIdentity())
                                .setMethod(call.method())
                                .setPayload(call.payload())
                                .setRequestAsyncId(asyncId);
                        if (timeout != null) {
                            long millis = Math.max(0L,
                                    Math.min(Integer.MAX_VALUE, timeout.toMillis()));
                            builder.setResponseTimeoutMs((int) millis);
                        }
                        return FfiRequest.newBuilder()
                                .setPerformRpc(builder.buildPartial())
                                .buildPartial();
                    },
                    FfiEvent.MessageCase.PERFORM_RPC,
                    response -> response.getPerformRpc().getAsyncId(),
                    event -> {
                        PerformRpcCallback callback = event.getPerformRpc();
                        if (callback.hasError()) {
                            var protoError = callback.getError();
                            throw new RpcError(
                                    protoError.getCode(),
                                    protoError.getMessage(),
                                    protoError.hasData() ? protoError.getData() : null);
                        }
                        return callback.hasPayload() ? callback.getPayload() : "";
                    },
                    event -> runtime.dropOwnedHandles(event)));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Failed to perform RPC: " + t.getMessage(), t));
        }
    }

    public void registerRpcMethod(String methodName, RpcHandler handler) {
        Objects.requireNonNull(methodName, "methodName");
        Objects.requireNonNull(handler, "handler");
        rpcHandlers.put(methodName, handler);
        try {
            FfiRuntime runtime = RoomInternals.runtime(room);
            withNativeHandle(localHandle -> runtime.sendRequest(FfiRequest.newBuilder()
                    .setRegisterRpcMethod(RegisterRpcMethodRequest.newBuilder()
                            .setLocalParticipantHandle(localHandle)
                            .setMethod(methodName)
                            .buildPartial())
                    .buildPartial()));
        } catch (Throwable t) {
            rpcHandlers.remove(methodName, handler);
            throw new LiveKitException("Failed to register RPC method " + methodName, t);
        }
    }

    public void registerRpcMethodSync(
            String methodName, Function<RpcInvocationData, String> handler) {
        Objects.requireNonNull(handler, "handler");
        registerRpcMethod(methodName, data -> {
            try {
                return CompletableFuture.completedFuture(handler.apply(data));
            } catch (Throwable t) {
                return CompletableFuture.failedFuture(t);
            }
        });
    }

    public void unregisterRpcMethod(String methodName) {
        Objects.requireNonNull(methodName, "methodName");
        rpcHandlers.remove(methodName);
        try {
            FfiRuntime runtime = RoomInternals.runtime(room);
            withNativeHandle(localHandle -> runtime.sendRequest(FfiRequest.newBuilder()
                    .setUnregisterRpcMethod(UnregisterRpcMethodRequest.newBuilder()
                            .setLocalParticipantHandle(localHandle)
                            .setMethod(methodName)
                            .buildPartial())
                    .buildPartial()));
        } catch (Throwable t) {
            throw new LiveKitException("Failed to unregister RPC method " + methodName, t);
        }
    }

    public void addRpcInterceptor(RpcInterceptor interceptor) {
        Objects.requireNonNull(interceptor, "interceptor");
        for (RpcInterceptor existing : rpcInterceptors) {
            if (existing == interceptor) {
                return;
            }
        }
        rpcInterceptors.add(interceptor);
    }

    public void removeRpcInterceptor(RpcInterceptor interceptor) {
        Objects.requireNonNull(interceptor, "interceptor");
        rpcInterceptors.removeIf(existing -> existing == interceptor);
    }

    public void setRpcInterceptors(List<RpcInterceptor> interceptors) {
        List<RpcInterceptor> snapshot =
                interceptors == null ? List.of() : List.copyOf(interceptors);
        rpcInterceptors.clear();
        for (RpcInterceptor interceptor : snapshot) {
            addRpcInterceptor(interceptor);
        }
    }

    /** Internal SDK plumbing: looks up a registered incoming RPC handler. */
    public RpcHandler findRpcHandler(String methodName) {
        return methodName == null ? null : rpcHandlers.get(methodName);
    }

    /** Internal SDK plumbing: adds a publication to the local map. */
    public void putPublication(LocalTrackPublication publication) {
        Objects.requireNonNull(publication, "publication");
        synchronized (publicationLock) {
            publications.put(publication.sid(), publication);
            refreshPublicationsView();
        }
    }

    /** Internal SDK plumbing: removes a publication by SID. */
    public LocalTrackPublication removePublication(String sid) {
        synchronized (publicationLock) {
            LocalTrackPublication removed = publications.remove(sid);
            if (removed != null) {
                refreshPublicationsView();
            }
            return removed;
        }
    }

    /** Internal SDK plumbing: looks up a publication by SID on the room lane. */
    public LocalTrackPublication getPublication(String sid) {
        synchronized (publicationLock) {
            return publications.get(sid);
        }
    }

    private void refreshPublicationsView() {
        publicationsView = Collections.unmodifiableMap(new LinkedHashMap<>(publications));
    }
}
