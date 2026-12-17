/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.AttributesEntry;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpenResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderReadAllResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderWriteToFileResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamWriterCloseResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamWriterWriteResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiOwnedHandle;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantState;
import io.github.kongweiguang.livekit.rtc.internal.proto.PerformRpcResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetSessionStatsResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetStatsResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PrepareConnectionResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataTrackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishSipDtmfResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTranscriptionResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ReadyForRoomEventResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RoomInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.SendStreamChunkRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SendStreamHeaderRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SendStreamTrailerRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamSendFileResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamSendTextResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpenResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderReadAllResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterCloseResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterWriteResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRoom;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntConsumer;

/** Deterministic Phase 5A test transport and room helpers. */
final class Phase5TestSupport {

    private Phase5TestSupport() {
    }

    static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            Thread.onSpinWait();
        }
    }

    static Room connectRoom(
            FakeFfiTransport fake, FfiRuntime runtime, long roomHandle, long localHandle)
            throws Exception {
        Room room = new Room(runtime);
        fake.trackHandle(roomHandle);
        fake.trackHandle(localHandle);
        var future = room.connect("ws://localhost:7880", "tok");
        ConnectRequest connect = lastRequest(fake, FfiRequest.MessageCase.CONNECT).getConnect();
        fake.emit(FfiEvent.newBuilder()
                .setConnect(ConnectCallback.newBuilder()
                        .setAsyncId(connect.getRequestAsyncId())
                        .setResult(ConnectCallback.Result.newBuilder()
                                .setRoom(OwnedRoom.newBuilder()
                                        .setHandle(handle(roomHandle))
                                        .setInfo(roomInfo("sid-" + roomHandle, "room"))
                                        .buildPartial())
                                .setLocalParticipant(ownedParticipant(localHandle, "local"))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        future.get(5, TimeUnit.SECONDS);
        return room;
    }

    static void emitRemoteParticipant(
            FakeFfiTransport fake, long roomHandle, long participantHandle, String identity) {
        fake.trackHandle(participantHandle);
        fake.emitRoomEvent(roomHandle, RoomEvent.newBuilder()
                .setParticipantConnected(ParticipantConnected.newBuilder()
                        .setInfo(ownedParticipant(participantHandle, identity))
                        .buildPartial())
                .buildPartial());
    }

    static FfiRequest lastRequest(FakeFfiTransport fake, FfiRequest.MessageCase messageCase) {
        for (int i = fake.requests.size() - 1; i >= 0; i--) {
            FfiRequest request = fake.requests.get(i);
            if (request.getMessageCase() == messageCase) {
                return request;
            }
        }
        throw new AssertionError("No request of case " + messageCase);
    }

    static FfiOwnedHandle handle(long id) {
        return FfiOwnedHandle.newBuilder().setId(id).buildPartial();
    }

    static OwnedParticipant ownedParticipant(long handleId, String identity) {
        return OwnedParticipant.newBuilder()
                .setHandle(handle(handleId))
                .setInfo(ParticipantInfo.newBuilder()
                        .setSid("p-sid-" + handleId)
                        .setName(identity)
                        .setIdentity(identity)
                        .setState(ParticipantState.PARTICIPANT_STATE_JOINED)
                        .setMetadata("")
                        .setKind(ParticipantKind.PARTICIPANT_KIND_STANDARD)
                        .setDisconnectReason(DisconnectReason.UNKNOWN_REASON)
                        .setJoinedAt(0L)
                        .setClientProtocol(1)
                        .buildPartial())
                .buildPartial();
    }

    static RoomInfo roomInfo(String sid, String name) {
        return RoomInfo.newBuilder()
                .setSid(sid)
                .setName(name)
                .setMetadata("")
                .setLossyDcBufferedAmountLowThreshold(0L)
                .setReliableDcBufferedAmountLowThreshold(0L)
                .setEmptyTimeout(0)
                .setDepartureTimeout(0)
                .setMaxParticipants(100)
                .setCreationTime(0L)
                .setNumParticipants(1)
                .setNumPublishers(0)
                .setActiveRecording(false)
                .buildPartial();
    }

    static final class FakeFfiTransport implements FfiTransport {

        private volatile Consumer<byte[]> callback;
        final List<FfiRequest> requests = new CopyOnWriteArrayList<>();
        final List<Long> allDrops = new CopyOnWriteArrayList<>();
        final List<Long> unexpectedDrops = new CopyOnWriteArrayList<>();
        final Set<Long> liveHandles = ConcurrentHashMap.newKeySet();
        final Set<Long> rustTakenHandles = ConcurrentHashMap.newKeySet();
        final java.util.concurrent.atomic.AtomicInteger disposeCalls =
                new java.util.concurrent.atomic.AtomicInteger();
        volatile Consumer<FfiRequest> requestHook;
        volatile Function<FfiRequest, FfiResponse> responder;
        volatile boolean disposed;

        void trackHandle(long handleId) {
            liveHandles.add(handleId);
        }

        int requestCount(FfiRequest.MessageCase messageCase) {
            int count = 0;
            for (FfiRequest request : requests) {
                if (request.getMessageCase() == messageCase) {
                    count++;
                }
            }
            return count;
        }

        long dropsFor(long handleId) {
            long count = 0;
            for (Long dropped : allDrops) {
                if (dropped == handleId) {
                    count++;
                }
            }
            return count;
        }

        void emit(FfiEvent event) {
            Consumer<byte[]> current = callback;
            if (current == null) {
                throw new IllegalStateException("transport not initialized");
            }
            current.accept(event.toByteArray());
        }

        void emitRoomEvent(long roomHandle, RoomEvent event) {
            emit(FfiEvent.newBuilder()
                    .setRoomEvent(RoomEvent.newBuilder(event)
                            .setRoomHandle(roomHandle)
                            .buildPartial())
                    .buildPartial());
        }

        private void takeRustHandle(long handleId) {
            if (handleId == 0L) {
                return;
            }
            liveHandles.remove(handleId);
            rustTakenHandles.add(handleId);
        }

        @Override
        public void initialize(
                Consumer<byte[]> eventCallback,
                boolean captureLogs,
                String sdk,
                String sdkVersion) {
            this.callback = eventCallback;
        }

        @Override
        public byte[] request(byte[] requestBytes) {
            FfiRequest request;
            try {
                request = FfiRequest.parseFrom(requestBytes);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("malformed request", e);
            }
            requests.add(request);
            simulateTakeHandle(request);
            Consumer<FfiRequest> hook = requestHook;
            if (hook != null) {
                hook.accept(request);
            }
            Function<FfiRequest, FfiResponse> currentResponder = responder;
            FfiResponse response = currentResponder != null
                    ? currentResponder.apply(request)
                    : defaultResponse(request);
            return (response == null ? FfiResponse.getDefaultInstance() : response)
                    .toByteArray();
        }

        private void simulateTakeHandle(FfiRequest request) {
            switch (request.getMessageCase()) {
                case TEXT_READ_INCREMENTAL ->
                        takeRustHandle(request.getTextReadIncremental().getReaderHandle());
                case BYTE_READ_INCREMENTAL ->
                        takeRustHandle(request.getByteReadIncremental().getReaderHandle());
                case TEXT_READ_ALL ->
                        takeRustHandle(request.getTextReadAll().getReaderHandle());
                case BYTE_READ_ALL ->
                        takeRustHandle(request.getByteReadAll().getReaderHandle());
                case BYTE_WRITE_TO_FILE ->
                        takeRustHandle(request.getByteWriteToFile().getReaderHandle());
                case TEXT_STREAM_CLOSE ->
                        takeRustHandle(request.getTextStreamClose().getWriterHandle());
                case BYTE_STREAM_CLOSE ->
                        takeRustHandle(request.getByteStreamClose().getWriterHandle());
                default -> {
                }
            }
        }

        static FfiResponse defaultResponse(FfiRequest request) {
            return switch (request.getMessageCase()) {
                case CONNECT -> FfiResponse.newBuilder()
                        .setConnect(ConnectResponse.newBuilder()
                                .setAsyncId(request.getConnect().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case DISCONNECT -> {
                    DisconnectRequest disconnect = request.getDisconnect();
                    yield FfiResponse.newBuilder()
                            .setDisconnect(DisconnectResponse.newBuilder()
                                    .setAsyncId(disconnect.hasRequestAsyncId()
                                            ? disconnect.getRequestAsyncId() : 0L)
                                    .buildPartial())
                            .buildPartial();
                }
                case READY_FOR_ROOM_EVENT -> FfiResponse.newBuilder()
                        .setReadyForRoomEvent(ReadyForRoomEventResponse.getDefaultInstance())
                        .buildPartial();
                case TEXT_STREAM_OPEN -> FfiResponse.newBuilder()
                        .setTextStreamOpen(TextStreamOpenResponse.newBuilder()
                                .setAsyncId(request.getTextStreamOpen().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case BYTE_STREAM_OPEN -> FfiResponse.newBuilder()
                        .setByteStreamOpen(ByteStreamOpenResponse.newBuilder()
                                .setAsyncId(request.getByteStreamOpen().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case SEND_TEXT -> FfiResponse.newBuilder()
                        .setSendText(StreamSendTextResponse.newBuilder()
                                .setAsyncId(request.getSendText().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case SEND_FILE -> FfiResponse.newBuilder()
                        .setSendFile(StreamSendFileResponse.newBuilder()
                                .setAsyncId(request.getSendFile().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case TEXT_STREAM_WRITE -> FfiResponse.newBuilder()
                        .setTextStreamWrite(TextStreamWriterWriteResponse.newBuilder()
                                .setAsyncId(request.getTextStreamWrite().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case BYTE_STREAM_WRITE -> FfiResponse.newBuilder()
                        .setByteStreamWrite(ByteStreamWriterWriteResponse.newBuilder()
                                .setAsyncId(request.getByteStreamWrite().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case TEXT_STREAM_CLOSE -> FfiResponse.newBuilder()
                        .setTextStreamClose(TextStreamWriterCloseResponse.newBuilder()
                                .setAsyncId(request.getTextStreamClose().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case BYTE_STREAM_CLOSE -> FfiResponse.newBuilder()
                        .setByteStreamClose(ByteStreamWriterCloseResponse.newBuilder()
                                .setAsyncId(request.getByteStreamClose().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case TEXT_READ_ALL -> FfiResponse.newBuilder()
                        .setTextReadAll(TextStreamReaderReadAllResponse.newBuilder()
                                .setAsyncId(request.getTextReadAll().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case BYTE_READ_ALL -> FfiResponse.newBuilder()
                        .setByteReadAll(ByteStreamReaderReadAllResponse.newBuilder()
                                .setAsyncId(request.getByteReadAll().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case BYTE_WRITE_TO_FILE -> FfiResponse.newBuilder()
                        .setByteWriteToFile(ByteStreamReaderWriteToFileResponse.newBuilder()
                                .setAsyncId(request.getByteWriteToFile().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case PUBLISH_TRANSCRIPTION -> FfiResponse.newBuilder()
                        .setPublishTranscription(PublishTranscriptionResponse.newBuilder()
                                .setAsyncId(request.getPublishTranscription().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case PUBLISH_SIP_DTMF -> FfiResponse.newBuilder()
                        .setPublishSipDtmf(PublishSipDtmfResponse.newBuilder()
                                .setAsyncId(request.getPublishSipDtmf().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case PERFORM_RPC -> FfiResponse.newBuilder()
                        .setPerformRpc(PerformRpcResponse.newBuilder()
                                .setAsyncId(request.getPerformRpc().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case PUBLISH_DATA_TRACK -> FfiResponse.newBuilder()
                        .setPublishDataTrack(PublishDataTrackResponse.newBuilder()
                                .setAsyncId(request.getPublishDataTrack().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case GET_SESSION_STATS -> FfiResponse.newBuilder()
                        .setGetSessionStats(GetSessionStatsResponse.newBuilder()
                                .setAsyncId(request.getGetSessionStats().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case GET_STATS -> FfiResponse.newBuilder()
                        .setGetStats(GetStatsResponse.newBuilder()
                                .setAsyncId(request.getGetStats().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                case PREPARE_CONNECTION -> FfiResponse.newBuilder()
                        .setPrepareConnection(PrepareConnectionResponse.newBuilder()
                                .setAsyncId(request.getPrepareConnection().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial();
                default -> FfiResponse.getDefaultInstance();
            };
        }

        @Override
        public boolean dropHandle(long handleId) {
            if (handleId == 0L) {
                return false;
            }
            if (disposed) {
                unexpectedDrops.add(handleId);
                return false;
            }
            if (liveHandles.remove(handleId)) {
                allDrops.add(handleId);
                return true;
            }
            unexpectedDrops.add(handleId);
            return false;
        }

        @Override
        public void dispose() {
            disposeCalls.incrementAndGet();
            disposed = true;
        }
    }
}
