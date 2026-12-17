/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamHandler;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamReader;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.SendFileOptions;
import io.github.kongweiguang.livekit.rtc.data.SendTextOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamBytesOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamException;
import io.github.kongweiguang.livekit.rtc.data.StreamTextOptions;
import io.github.kongweiguang.livekit.rtc.data.TextStreamHandler;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamReader;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.Transcription;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedByteStreamReader;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTextStreamReader;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishSipDtmfCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishSipDtmfRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTranscriptionCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTranscriptionRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamSendFileRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamSendTextRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.participant.LocalParticipant;
import java.net.URLConnection;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Room-scoped high-level data stream, transcription and SIP DTMF coordinator.
 *
 * <p>Outgoing operations submit native async requests keyed by client-generated
 * async ids and complete on the room serial lane; incoming stream-open events
 * construct readers whose handles are either handed to a registered handler or
 * dropped so unhandled topics can never leak native handles.
 */
public final class RoomDataStreams {

    private static final Logger LOGGER = LoggerFactory.getLogger(RoomDataStreams.class);

    private final Room room;
    private final RoomSessionStateMachine state;
    private final Supplier<LocalParticipant> localSupplier;
    private final ConcurrentHashMap<String, TextStreamHandler> textHandlers =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ByteStreamHandler> byteHandlers =
            new ConcurrentHashMap<>();

    public RoomDataStreams(
            Room room, RoomSessionStateMachine state, Supplier<LocalParticipant> localSupplier) {
        this.room = Objects.requireNonNull(room, "room");
        this.state = Objects.requireNonNull(state, "state");
        this.localSupplier = Objects.requireNonNull(localSupplier, "localSupplier");
    }

    // ------------------------------------------------------------------
    // Handler registration
    // ------------------------------------------------------------------

    public void registerTextStreamHandler(String topic, TextStreamHandler handler) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(handler, "handler");
        if (textHandlers.putIfAbsent(topic, handler) != null) {
            throw new IllegalStateException(
                    "text stream handler for topic '" + topic + "' already set");
        }
    }

    public void unregisterTextStreamHandler(String topic) {
        if (topic != null) {
            textHandlers.remove(topic);
        }
    }

    public void registerByteStreamHandler(String topic, ByteStreamHandler handler) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(handler, "handler");
        if (byteHandlers.putIfAbsent(topic, handler) != null) {
            throw new IllegalStateException(
                    "byte stream handler for topic '" + topic + "' already set");
        }
    }

    public void unregisterByteStreamHandler(String topic) {
        if (topic != null) {
            byteHandlers.remove(topic);
        }
    }

    // ------------------------------------------------------------------
    // Incoming stream opening
    // ------------------------------------------------------------------

    public boolean onTextStreamOpened(RoomStateAccess roomState, TextStreamOpened event) {
        OwnedTextStreamReader owned = event.getReader();
        long handleId = owned.getHandle().getId();
        if (handleId == 0L) {
            return false;
        }
        TextStreamInfo info = DataStreamProtoMapping.textInfo(owned.getInfo());
        TextStreamHandler handler = textHandlers.get(info.topic());
        if (handler == null) {
            LOGGER.debug("Ignoring text stream with topic '{}', no handler registered",
                    info.topic());
            return false;
        }
        TextStreamReader reader;
        try {
            reader = new TextStreamReader(room, info, handleId);
        } catch (Throwable t) {
            LOGGER.warn("Failed to construct text stream reader for topic {}",
                    info.topic(), t);
            return true;
        }
        String identity = event.getParticipantIdentity();
        state.runtime().runOnApplicationExecutor(() -> {
            try {
                handler.handle(reader, identity);
            } catch (Throwable t) {
                LOGGER.warn("Text stream handler threw for topic {}", info.topic(), t);
                reader.close();
            }
        });
        return true;
    }

    public boolean onByteStreamOpened(RoomStateAccess roomState, ByteStreamOpened event) {
        OwnedByteStreamReader owned = event.getReader();
        long handleId = owned.getHandle().getId();
        if (handleId == 0L) {
            return false;
        }
        ByteStreamInfo info = DataStreamProtoMapping.byteInfo(owned.getInfo());
        ByteStreamHandler handler = byteHandlers.get(info.topic());
        if (handler == null) {
            LOGGER.debug("Ignoring byte stream with topic '{}', no handler registered",
                    info.topic());
            return false;
        }
        ByteStreamReader reader;
        try {
            reader = new ByteStreamReader(room, info, handleId);
        } catch (Throwable t) {
            LOGGER.warn("Failed to construct byte stream reader for topic {}",
                    info.topic(), t);
            return true;
        }
        String identity = event.getParticipantIdentity();
        state.runtime().runOnApplicationExecutor(() -> {
            try {
                handler.handle(reader, identity);
            } catch (Throwable t) {
                LOGGER.warn("Byte stream handler threw for topic {}", info.topic(), t);
                reader.close();
            }
        });
        return true;
    }

    // ------------------------------------------------------------------
    // Outgoing one-shot streams
    // ------------------------------------------------------------------

    public CompletableFuture<TextStreamInfo> sendText(
            LocalParticipant origin, String text, String topic, SendTextOptions options) {
        Objects.requireNonNull(text, "text");
        String effectiveTopic = topic == null ? "" : topic;
        SendTextOptions effective = options == null ? SendTextOptions.defaults() : options;
        LocalParticipant local = validateCaller(origin);
        if (local == null) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        String sender = effective.senderIdentity() != null
                ? effective.senderIdentity() : local.identity();
        CompletableFuture<TextStreamInfo> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setSendText(StreamSendTextRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setOptions(DataStreamProtoMapping.sendTextOptions(
                                                effectiveTopic, effective, sender))
                                        .setText(text)
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.SEND_TEXT,
                        response -> response.getSendText().getAsyncId(),
                        (event, error) -> completeSendText(
                                caller, generation, local, event, error));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new StreamException(
                    "Failed to send text stream: " + messageOf(t), t));
        }
        return caller;
    }

    private void completeSendText(
            CompletableFuture<TextStreamInfo> caller,
            long generation,
            LocalParticipant local,
            FfiEvent event,
            Throwable error) {
        if (caller.isCancelled()) {
            return;
        }
        if (error != null) {
            Throwable cause = unwrap(error);
            state.completeOffLaneExceptionally(caller, new StreamException(
                    "Failed to send text stream: " + messageOf(cause), cause));
            return;
        }
        if (!isActive(generation, local)) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Room session closed while sending text stream"));
            return;
        }
        if (event == null) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Failed to send text stream: missing callback"));
            return;
        }
        var callback = event.getSendText();
        if (callback.hasError()) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException(callback.getError().getDescription()));
            return;
        }
        state.completeOffLane(caller, DataStreamProtoMapping.textInfo(callback.getInfo()));
    }

    public CompletableFuture<ByteStreamInfo> sendFile(
            LocalParticipant origin, Path filePath, String topic, SendFileOptions options) {
        Objects.requireNonNull(filePath, "filePath");
        String effectiveTopic = topic == null ? "" : topic;
        SendFileOptions effective = options == null ? SendFileOptions.defaults() : options;
        LocalParticipant local = validateCaller(origin);
        if (local == null) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        String fileName = effective.name() != null && !effective.name().isEmpty()
                ? effective.name()
                : (filePath.getFileName() == null ? "file" : filePath.getFileName().toString());
        String mimeType = effective.mimeType();
        if (mimeType == null || mimeType.isEmpty()) {
            mimeType = guessMimeType(filePath);
        }
        String resolvedMime = mimeType;
        String sender = effective.senderIdentity() != null
                ? effective.senderIdentity() : local.identity();
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        String requestPath = filePath.toAbsolutePath().toString();
        CompletableFuture<ByteStreamInfo> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setSendFile(StreamSendFileRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setOptions(DataStreamProtoMapping.sendFileOptions(
                                                fileName, resolvedMime, effectiveTopic, effective,
                                                sender))
                                        .setFilePath(requestPath)
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.SEND_FILE,
                        response -> response.getSendFile().getAsyncId(),
                        (event, error) -> completeSendFile(
                                caller, generation, local, event, error));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new StreamException(
                    "Failed to send file stream: " + messageOf(t), t));
        }
        return caller;
    }

    private void completeSendFile(
            CompletableFuture<ByteStreamInfo> caller,
            long generation,
            LocalParticipant local,
            FfiEvent event,
            Throwable error) {
        if (caller.isCancelled()) {
            return;
        }
        if (error != null) {
            Throwable cause = unwrap(error);
            state.completeOffLaneExceptionally(caller, new StreamException(
                    "Failed to send file stream: " + messageOf(cause), cause));
            return;
        }
        if (!isActive(generation, local)) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Room session closed while sending file stream"));
            return;
        }
        if (event == null) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Failed to send file stream: missing callback"));
            return;
        }
        var callback = event.getSendFile();
        if (callback.hasError()) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException(callback.getError().getDescription()));
            return;
        }
        state.completeOffLane(caller, DataStreamProtoMapping.byteInfo(callback.getInfo()));
    }

    // ------------------------------------------------------------------
    // Outgoing incremental stream writers
    // ------------------------------------------------------------------

    public CompletableFuture<TextStreamWriter> streamText(
            LocalParticipant origin, String topic, StreamTextOptions options) {
        String effectiveTopic = topic == null ? "" : topic;
        StreamTextOptions effective =
                options == null ? StreamTextOptions.defaults() : options;
        LocalParticipant local = validateCaller(origin);
        if (local == null) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        String sender = effective.senderIdentity() != null
                ? effective.senderIdentity() : local.identity();
        CompletableFuture<TextStreamWriter> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setTextStreamOpen(
                                        io.github.kongweiguang.livekit.rtc.internal.proto
                                                .TextStreamOpenRequest.newBuilder()
                                                .setLocalParticipantHandle(localHandle)
                                                .setOptions(DataStreamProtoMapping.streamTextOptions(
                                                        effectiveTopic, effective, sender))
                                                .setRequestAsyncId(asyncId)
                                                .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.TEXT_STREAM_OPEN,
                        response -> response.getTextStreamOpen().getAsyncId(),
                        (event, error) -> completeStreamText(
                                caller, generation, local, effective, event, error));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new StreamException(
                    "Failed to open text stream: " + messageOf(t), t));
        }
        return caller;
    }

    private void completeStreamText(
            CompletableFuture<TextStreamWriter> caller,
            long generation,
            LocalParticipant local,
            StreamTextOptions options,
            FfiEvent event,
            Throwable error) {
        if (caller.isCancelled()) {
            if (event != null) {
                state.runtime().dropOwnedHandles(event);
            }
            return;
        }
        if (error != null) {
            Throwable cause = unwrap(error);
            state.completeOffLaneExceptionally(caller, new StreamException(
                    "Failed to open text stream: " + messageOf(cause), cause));
            return;
        }
        if (!isActive(generation, local)) {
            state.runtime().dropOwnedHandles(event);
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Room session closed while opening text stream"));
            return;
        }
        if (event == null) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Failed to open text stream: missing callback"));
            return;
        }
        var callback = event.getTextStreamOpen();
        if (callback.hasError()) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException(callback.getError().getDescription()));
            return;
        }
        if (!callback.hasWriter()) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Text stream open callback had no writer"));
            return;
        }
        long handleId = callback.getWriter().getHandle().getId();
        if (handleId == 0L) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Text stream open callback had an invalid handle"));
            return;
        }
        try {
            TextStreamInfo info =
                    DataStreamProtoMapping.textInfo(callback.getWriter().getInfo());
            if (info.totalSize() == null && options.totalSize() != null) {
                info = new TextStreamInfo(info.streamId(), info.mimeType(), info.topic(),
                        info.timestamp(), options.totalSize(), info.attributes(),
                        info.attachments());
            }
            TextStreamWriter writer = new TextStreamWriter(room, info, handleId);
            if (caller.isCancelled()) {
                writer.close();
                return;
            }
            state.runtime().runOnApplicationExecutor(() -> {
                if (caller.isCancelled()) {
                    writer.close();
                } else if (!caller.complete(writer)) {
                    writer.close();
                }
            });
        } catch (Throwable t) {
            LOGGER.warn("Failed to adopt opened text stream writer", t);
            state.completeOffLaneExceptionally(caller, new StreamException(
                    "Failed to adopt opened text stream writer", t));
        }
    }

    public CompletableFuture<ByteStreamWriter> streamBytes(
            LocalParticipant origin, String name, String topic, StreamBytesOptions options) {
        Objects.requireNonNull(name, "name");
        String effectiveTopic = topic == null ? "" : topic;
        StreamBytesOptions effective =
                options == null ? StreamBytesOptions.defaults() : options;
        LocalParticipant local = validateCaller(origin);
        if (local == null) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        String sender = effective.senderIdentity() != null
                ? effective.senderIdentity() : local.identity();
        CompletableFuture<ByteStreamWriter> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setByteStreamOpen(
                                        io.github.kongweiguang.livekit.rtc.internal.proto
                                                .ByteStreamOpenRequest.newBuilder()
                                                .setLocalParticipantHandle(localHandle)
                                                .setOptions(DataStreamProtoMapping.streamBytesOptions(
                                                        name, effectiveTopic, effective, sender))
                                                .setRequestAsyncId(asyncId)
                                                .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.BYTE_STREAM_OPEN,
                        response -> response.getByteStreamOpen().getAsyncId(),
                        (event, error) -> completeStreamBytes(
                                caller, generation, local, event, error));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new StreamException(
                    "Failed to open byte stream: " + messageOf(t), t));
        }
        return caller;
    }

    private void completeStreamBytes(
            CompletableFuture<ByteStreamWriter> caller,
            long generation,
            LocalParticipant local,
            FfiEvent event,
            Throwable error) {
        if (caller.isCancelled()) {
            if (event != null) {
                state.runtime().dropOwnedHandles(event);
            }
            return;
        }
        if (error != null) {
            Throwable cause = unwrap(error);
            state.completeOffLaneExceptionally(caller, new StreamException(
                    "Failed to open byte stream: " + messageOf(cause), cause));
            return;
        }
        if (!isActive(generation, local)) {
            state.runtime().dropOwnedHandles(event);
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Room session closed while opening byte stream"));
            return;
        }
        if (event == null) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Failed to open byte stream: missing callback"));
            return;
        }
        var callback = event.getByteStreamOpen();
        if (callback.hasError()) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException(callback.getError().getDescription()));
            return;
        }
        if (!callback.hasWriter()) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Byte stream open callback had no writer"));
            return;
        }
        long handleId = callback.getWriter().getHandle().getId();
        if (handleId == 0L) {
            state.completeOffLaneExceptionally(caller,
                    new StreamException("Byte stream open callback had an invalid handle"));
            return;
        }
        try {
            ByteStreamInfo info =
                    DataStreamProtoMapping.byteInfo(callback.getWriter().getInfo());
            ByteStreamWriter writer = new ByteStreamWriter(room, info, handleId);
            if (caller.isCancelled()) {
                writer.close();
                return;
            }
            state.runtime().runOnApplicationExecutor(() -> {
                if (caller.isCancelled()) {
                    writer.close();
                } else if (!caller.complete(writer)) {
                    writer.close();
                }
            });
        } catch (Throwable t) {
            LOGGER.warn("Failed to adopt opened byte stream writer", t);
            state.completeOffLaneExceptionally(caller, new StreamException(
                    "Failed to adopt opened byte stream writer", t));
        }
    }

    // ------------------------------------------------------------------
    // Transcription and SIP DTMF publishing
    // ------------------------------------------------------------------

    public CompletableFuture<Void> publishTranscription(
            LocalParticipant origin, Transcription transcription) {
        Objects.requireNonNull(transcription, "transcription");
        LocalParticipant local = validateCaller(origin);
        if (local == null) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        CompletableFuture<Void> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setPublishTranscription(PublishTranscriptionRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setParticipantIdentity(
                                                transcription.participantIdentity())
                                        .setTrackId(transcription.trackSid())
                                        .addAllSegments(DataStreamProtoMapping
                                                .transcriptionSegments(
                                                        transcription.segments()))
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.PUBLISH_TRANSCRIPTION,
                        response -> response.getPublishTranscription().getAsyncId(),
                        (event, error) -> completeVoidRequest(
                                caller, generation, local, "publish transcription", event, error,
                                e -> {
                                    PublishTranscriptionCallback callback =
                                            e.getPublishTranscription();
                                    return callback.hasError() && !callback.getError().isEmpty()
                                            ? callback.getError() : null;
                                }));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Failed to publish transcription: " + messageOf(t), t));
        }
        return caller;
    }

    public CompletableFuture<Void> publishDtmf(LocalParticipant origin, int code, String digit) {
        Objects.requireNonNull(digit, "digit");
        if (code < 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("DTMF code must be non-negative"));
        }
        LocalParticipant local = validateCaller(origin);
        if (local == null) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        CompletableFuture<Void> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setPublishSipDtmf(PublishSipDtmfRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setCode(code)
                                        .setDigit(digit)
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.PUBLISH_SIP_DTMF,
                        response -> response.getPublishSipDtmf().getAsyncId(),
                        (event, error) -> completeVoidRequest(
                                caller, generation, local, "publish DTMF", event, error,
                                e -> {
                                    PublishSipDtmfCallback callback = e.getPublishSipDtmf();
                                    return callback.hasError() && !callback.getError().isEmpty()
                                            ? callback.getError() : null;
                                }));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Failed to publish DTMF: " + messageOf(t), t));
        }
        return caller;
    }

    private void completeVoidRequest(
            CompletableFuture<Void> caller,
            long generation,
            LocalParticipant local,
            String action,
            FfiEvent event,
            Throwable error,
            Function<FfiEvent, String> errorExtractor) {
        if (caller.isCancelled()) {
            return;
        }
        if (error != null) {
            Throwable cause = unwrap(error);
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Failed to " + action + ": " + messageOf(cause), cause));
            return;
        }
        if (!isActive(generation, local)) {
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Room session closed while attempting to " + action));
            return;
        }
        if (event == null) {
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Failed to " + action + ": missing callback"));
            return;
        }
        String remoteError = errorExtractor.apply(event);
        if (remoteError != null) {
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Failed to " + action + ": " + remoteError));
            return;
        }
        state.completeOffLane(caller, null);
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private LocalParticipant validateCaller(LocalParticipant caller) {
        if (caller == null || localSupplier.get() != caller) {
            return null;
        }
        return caller;
    }

    private boolean isActive(long generation, LocalParticipant local) {
        return state.generation() == generation
                && state.isConnected()
                && localSupplier.get() == local;
    }

    private static String guessMimeType(Path filePath) {
        try {
            String probed = Files.probeContentType(filePath);
            if (probed != null && !probed.isEmpty()) {
                return probed;
            }
        } catch (Throwable ignored) {
            // Fall through to filename-based guess.
        }
        String guessed = URLConnection.guessContentTypeFromName(
                filePath.getFileName() == null ? "" : filePath.getFileName().toString());
        return guessed == null || guessed.isEmpty() ? "application/octet-stream" : guessed;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String messageOf(Throwable t) {
        return t == null || t.getMessage() == null || t.getMessage().isEmpty()
                ? String.valueOf(t)
                : t.getMessage();
    }
}
