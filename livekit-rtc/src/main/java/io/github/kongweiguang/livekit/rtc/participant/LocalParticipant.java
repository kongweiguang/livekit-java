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
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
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
 * native requests through the room session and complete off the room state
 * lane. Each local participant is bound to the session generation that
 * installed it; stale instances reject operations after a room reconnect
 * instead of mutating the newer session.
 */
public final class LocalParticipant extends Participant {

    private static final Duration DEFAULT_RPC_RESPONSE_TIMEOUT = Duration.ofSeconds(15);

    static {
        DomainInternals.registerLocalParticipantAccess(new DomainInternals.LocalParticipantAccess() {
            @Override
            public long sessionGeneration(LocalParticipant participant) {
                return participant.sessionGeneration;
            }

            @Override
            public <T> T withNativeHandle(LocalParticipant participant, java.util.function.LongFunction<T> action) {
                return participant.borrowHandle(action);
            }

            @Override
            public RpcHandler findRpcHandler(LocalParticipant participant, String methodName) {
                return participant.findRpcHandlerInternal(methodName);
            }

            @Override
            public void putPublication(
                    LocalParticipant participant, LocalTrackPublication publication) {
                participant.putPublicationInternal(publication);
            }

            @Override
            public LocalTrackPublication removePublication(
                    LocalParticipant participant, String sid) {
                return participant.removePublicationInternal(sid);
            }

            @Override
            public LocalTrackPublication getPublication(
                    LocalParticipant participant, String sid) {
                return participant.getPublicationInternal(sid);
            }
        });
    }

    private final Room room;
    private final long sessionGeneration;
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
        this.sessionGeneration = RoomInternals.stateAccess(room).generation();
    }

    private void requireActiveSession() {
        RoomInternals.stateMachine(room).requireActiveSession(
                sessionGeneration, "Local participant");
    }

    @Override
    public Map<String, LocalTrackPublication> trackPublications() {
        return publicationsView;
    }

    public CompletableFuture<LocalTrackPublication> publishTrack(LocalTrack track) {
        requireActiveSession();
        return publishTrack(track, TrackPublishOptions.defaults());
    }

    public CompletableFuture<LocalTrackPublication> publishTrack(
            LocalTrack track, TrackPublishOptions options) {
        requireActiveSession();
        Objects.requireNonNull(track, "track");
        Objects.requireNonNull(options, "options");
        return RoomInternals.domain(room).publishTrack(this, track, options);
    }

    public CompletableFuture<Void> unpublishTrack(String trackSid) {
        requireActiveSession();
        Objects.requireNonNull(trackSid, "trackSid");
        return RoomInternals.domain(room).unpublishTrack(this, trackSid);
    }

    /** Publishes a new local data track with the given stable name. */
    public CompletableFuture<LocalDataTrack> publishDataTrack(String name) {
        requireActiveSession();
        Objects.requireNonNull(name, "name");
        return RoomInternals.domain(room).publishDataTrack(this, name);
    }

    public CompletableFuture<Void> publishData(byte[] payload) {
        requireActiveSession();
        return publishData(payload, DataPublishOptions.defaults());
    }

    public CompletableFuture<Void> publishData(byte[] payload, DataPublishOptions options) {
        requireActiveSession();
        Objects.requireNonNull(payload, "payload");
        return RoomInternals.domain(room).publishData(this, payload, options);
    }

    public CompletableFuture<Void> setMetadata(String metadata) {
        requireActiveSession();
        Objects.requireNonNull(metadata, "metadata");
        return RoomInternals.domain(room).setMetadata(this, metadata);
    }

    public CompletableFuture<Void> setName(String name) {
        requireActiveSession();
        Objects.requireNonNull(name, "name");
        return RoomInternals.domain(room).setName(this, name);
    }

    public CompletableFuture<Void> setAttributes(Map<String, String> attributes) {
        requireActiveSession();
        Objects.requireNonNull(attributes, "attributes");
        return RoomInternals.domain(room).setAttributes(this, attributes);
    }

    public CompletableFuture<Void> setTrackSubscriptionPermissions(
            boolean allowAllParticipants, List<ParticipantTrackPermission> permissions) {
        requireActiveSession();
        List<ParticipantTrackPermission> effective =
                permissions == null ? List.of() : List.copyOf(permissions);
        return RoomInternals.domain(room)
                .setTrackSubscriptionPermissions(this, allowAllParticipants, effective);
    }

    // ------------------------------------------------------------------
    // Data streams, transcription and SIP DTMF
    // ------------------------------------------------------------------

    public CompletableFuture<TextStreamInfo> sendText(String text, String topic) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams()
                .sendText(this, text, topic, SendTextOptions.defaults());
    }

    public CompletableFuture<TextStreamInfo> sendText(String text) {
        return sendText(text, "");
    }

    public CompletableFuture<TextStreamInfo> sendText(
            String text, String topic, SendTextOptions options) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams().sendText(this, text, topic, options);
    }

    public CompletableFuture<TextStreamWriter> streamText(String topic) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams()
                .streamText(this, topic, StreamTextOptions.defaults());
    }

    public CompletableFuture<TextStreamWriter> streamText(
            String topic, StreamTextOptions options) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams().streamText(this, topic, options);
    }

    public CompletableFuture<ByteStreamInfo> sendFile(Path filePath, String topic) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams()
                .sendFile(this, filePath, topic, SendFileOptions.defaults());
    }

    public CompletableFuture<ByteStreamInfo> sendFile(
            Path filePath, String topic, SendFileOptions options) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams().sendFile(this, filePath, topic, options);
    }

    public CompletableFuture<ByteStreamWriter> streamBytes(String name, String topic) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams()
                .streamBytes(this, name, topic, StreamBytesOptions.defaults());
    }

    public CompletableFuture<ByteStreamWriter> streamBytes(
            String name, String topic, StreamBytesOptions options) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams().streamBytes(this, name, topic, options);
    }

    public CompletableFuture<Void> publishTranscription(Transcription transcription) {
        requireActiveSession();
        Objects.requireNonNull(transcription, "transcription");
        return RoomInternals.domain(room).dataStreams()
                .publishTranscription(this, transcription);
    }

    public CompletableFuture<Void> publishDtmf(int code, String digit) {
        requireActiveSession();
        return RoomInternals.domain(room).dataStreams().publishDtmf(this, code, digit);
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
        requireActiveSession();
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
        requireActiveSession();
        FfiRuntime runtime = RoomInternals.runtime(room);
        Duration timeout = call.responseTimeout();
        try {
            return borrowHandle(localHandle -> runtime.sendAsyncRequest(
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
        requireActiveSession();
        Objects.requireNonNull(methodName, "methodName");
        Objects.requireNonNull(handler, "handler");
        rpcHandlers.put(methodName, handler);
        try {
            FfiRuntime runtime = RoomInternals.runtime(room);
            borrowHandle(localHandle -> runtime.sendRequest(FfiRequest.newBuilder()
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
        requireActiveSession();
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
        requireActiveSession();
        Objects.requireNonNull(methodName, "methodName");
        rpcHandlers.remove(methodName);
        try {
            FfiRuntime runtime = RoomInternals.runtime(room);
            borrowHandle(localHandle -> runtime.sendRequest(FfiRequest.newBuilder()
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

    private RpcHandler findRpcHandlerInternal(String methodName) {
        return methodName == null ? null : rpcHandlers.get(methodName);
    }

    private void putPublicationInternal(LocalTrackPublication publication) {
        Objects.requireNonNull(publication, "publication");
        synchronized (publicationLock) {
            publications.put(publication.sid(), publication);
            refreshPublicationsView();
        }
    }

    private LocalTrackPublication removePublicationInternal(String sid) {
        synchronized (publicationLock) {
            LocalTrackPublication removed = publications.remove(sid);
            if (removed != null) {
                refreshPublicationsView();
            }
            return removed;
        }
    }

    private LocalTrackPublication getPublicationInternal(String sid) {
        synchronized (publicationLock) {
            return publications.get(sid);
        }
    }

    private void refreshPublicationsView() {
        publicationsView = Collections.unmodifiableMap(new LinkedHashMap<>(publications));
    }
}
