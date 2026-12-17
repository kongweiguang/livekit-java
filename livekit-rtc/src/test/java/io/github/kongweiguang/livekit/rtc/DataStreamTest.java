/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.github.kongweiguang.livekit.rtc.Phase5TestSupport.FakeFfiTransport;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.SendFileOptions;
import io.github.kongweiguang.livekit.rtc.data.SendTextOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamBytesOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamException;
import io.github.kongweiguang.livekit.rtc.data.StreamTextOptions;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpenCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderChunkReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderReadAllCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamReaderWriteToFileCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamWriterCloseCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamWriterWriteCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.EncryptionType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedByteStreamReader;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTextStreamReader;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTextStreamWriter;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamError;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamSendFileCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamSendTextCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpenCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderChunkReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderEOS;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamReaderReadAllCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterCloseCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterWriteCallback;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.resource.HandleState;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class DataStreamTest {

    private static final long ROOM_HANDLE = 1001L;
    private static final long LOCAL_HANDLE = 1002L;

    private FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;

    @BeforeEach
    void setUp() throws Exception {
        fake = new FakeFfiTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
    }

    @AfterEach
    void tearDown() {
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.unexpectedDrops).as("unexpected/double handle drops").isEmpty();
        assertThat(fake.liveHandles).as("leaked mock handles").isEmpty();
    }

    @Test
    void streamTextWritesChunksSeriallyAndCloseConsumesHandleOnce() throws Exception {
        long writerHandle = 3001L;
        List<String> written = new CopyOnWriteArrayList<>();
        fake.requestHook = request -> {
            switch (request.getMessageCase()) {
                case TEXT_STREAM_OPEN -> {
                    var open = request.getTextStreamOpen();
                    fake.trackHandle(writerHandle);
                    fake.emit(FfiEvent.newBuilder()
                            .setTextStreamOpen(TextStreamOpenCallback.newBuilder()
                                    .setAsyncId(open.getRequestAsyncId())
                                    .setWriter(OwnedTextStreamWriter.newBuilder()
                                            .setHandle(Phase5TestSupport.handle(writerHandle))
                                            .setInfo(protoTextInfo("stream-1", "chat",
                                                    "text/plain", 12L, List.of("att-1")))
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial());
                }
                case TEXT_STREAM_WRITE -> {
                    written.add(request.getTextStreamWrite().getText());
                    fake.emit(FfiEvent.newBuilder()
                            .setTextStreamWriterWrite(TextStreamWriterWriteCallback.newBuilder()
                                    .setAsyncId(request.getTextStreamWrite().getRequestAsyncId())
                                    .buildPartial())
                            .buildPartial());
                }
                case TEXT_STREAM_CLOSE -> fake.emit(FfiEvent.newBuilder()
                        .setTextStreamWriterClose(TextStreamWriterCloseCallback.newBuilder()
                                .setAsyncId(request.getTextStreamClose().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial());
                default -> {
                }
            }
        };

        TextStreamWriter writer = room.localParticipant()
                .streamText("chat", StreamTextOptions.builder()
                        .attributes(Map.of("k", "v"))
                        .destinationIdentities(List.of("bob"))
                        .totalSize(12L)
                        .build())
                .get(5, TimeUnit.SECONDS);
        assertThat(writer.info().streamId()).isEqualTo("stream-1");
        assertThat(writer.info().topic()).isEqualTo("chat");
        assertThat(writer.info().totalSize()).isEqualTo(12L);
        assertThat(writer.info().attachments()).containsExactly("att-1");
        assertThat(writer.info().size()).isEqualTo(12L);

        FfiRequest openRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.TEXT_STREAM_OPEN);
        assertThat(openRequest.getTextStreamOpen().getOptions().getTopic()).isEqualTo("chat");
        assertThat(openRequest.getTextStreamOpen().getOptions().getAttributesMap())
                .containsEntry("k", "v");
        assertThat(openRequest.getTextStreamOpen().getOptions().getDestinationIdentitiesList())
                .containsExactly("bob");
        assertThat(openRequest.getTextStreamOpen().getOptions().getSenderIdentity())
                .isEqualTo("local");

        CompletableFuture<Void> first = writer.write("hello ");
        CompletableFuture<Void> second = writer.write("world");
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);
        assertThat(written).containsExactly("hello ", "world");

        CompletableFuture<Void> close = writer.closeAsync("done");
        close.get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> repeatClose = writer.closeAsync();
        assertThat(repeatClose).isNotSameAs(close);
        repeatClose.get(5, TimeUnit.SECONDS);
        FfiRequest closeRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.TEXT_STREAM_CLOSE);
        assertThat(closeRequest.getTextStreamClose().getReason()).isEqualTo("done");

        assertThat(fake.rustTakenHandles).contains(writerHandle);
        assertThat(fake.allDrops).doesNotContain(writerHandle);
        assertThatThrownBy(() -> writer.write("late").get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(StreamException.class);
        // Idempotent close never double-drops.
        writer.close();
        assertThat(fake.allDrops).doesNotContain(writerHandle);
    }

    @Test
    void cancelledStreamOpenDropsLateWriterHandle() throws Exception {
        long writerHandle = 3002L;
        CompletableFuture<TextStreamWriter> future =
                room.localParticipant().streamText("cancelled");
        Phase5TestSupport.awaitCondition("open request submitted",
                () -> fake.requests.stream().anyMatch(
                        r -> r.getMessageCase() == FfiRequest.MessageCase.TEXT_STREAM_OPEN));
        assertThat(future.cancel(true)).isTrue();
        fake.trackHandle(writerHandle);
        fake.emit(FfiEvent.newBuilder()
                .setTextStreamOpen(TextStreamOpenCallback.newBuilder()
                        .setAsyncId(Phase5TestSupport.lastRequest(
                                fake, FfiRequest.MessageCase.TEXT_STREAM_OPEN)
                                .getTextStreamOpen().getRequestAsyncId())
                        .setWriter(OwnedTextStreamWriter.newBuilder()
                                .setHandle(Phase5TestSupport.handle(writerHandle))
                                .setInfo(protoTextInfo("late", "cancelled", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("late writer handle dropped",
                () -> !fake.liveHandles.contains(writerHandle));
        assertThat(fake.allDrops).contains(writerHandle);
    }

    @Test
    void sendTextAndSendFileBuildOptionsAndMapErrors() throws Exception {
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.SEND_TEXT) {
                var send = request.getSendText();
                if ("bad".equals(send.getText())) {
                    fake.emit(FfiEvent.newBuilder()
                            .setSendText(StreamSendTextCallback.newBuilder()
                                    .setAsyncId(send.getRequestAsyncId())
                                    .setError(StreamError.newBuilder()
                                            .setDescription("send text rejected"))
                                    .buildPartial())
                            .buildPartial());
                } else {
                    fake.emit(FfiEvent.newBuilder()
                            .setSendText(StreamSendTextCallback.newBuilder()
                                    .setAsyncId(send.getRequestAsyncId())
                                    .setInfo(protoTextInfo("text-stream-1", "chat",
                                            "text/plain", 5L, List.of()))
                                    .buildPartial())
                            .buildPartial());
                }
            } else if (request.getMessageCase() == FfiRequest.MessageCase.SEND_FILE) {
                var send = request.getSendFile();
                fake.emit(FfiEvent.newBuilder()
                        .setSendFile(StreamSendFileCallback.newBuilder()
                                .setAsyncId(send.getRequestAsyncId())
                                .setInfo(protoByteInfo("byte-stream-1", "files",
                                        "application/x-test", 4L, "payload.bin"))
                                .buildPartial())
                        .buildPartial());
            }
        };

        TextStreamInfo info = room.localParticipant()
                .sendText("hello", "chat", SendTextOptions.builder()
                        .destinationIdentities(List.of("bob"))
                        .attributes(Map.of("a", "b"))
                        .attachments(List.of("file-1"))
                        .replyToStreamId("reply-1")
                        .streamId("id-1")
                        .compress(false)
                        .senderIdentity("alias")
                        .build())
                .get(5, TimeUnit.SECONDS);
        assertThat(info.streamId()).isEqualTo("text-stream-1");
        assertThat(info.totalSize()).isEqualTo(5L);

        FfiRequest textRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.SEND_TEXT);
        var textOptions = textRequest.getSendText().getOptions();
        assertThat(textRequest.getSendText().getText()).isEqualTo("hello");
        assertThat(textOptions.getTopic()).isEqualTo("chat");
        assertThat(textOptions.getDestinationIdentitiesList()).containsExactly("bob");
        assertThat(textOptions.getAttributesMap()).containsEntry("a", "b");
        assertThat(textOptions.getAttachedStreamIdsList()).containsExactly("file-1");
        assertThat(textOptions.getReplyToStreamId()).isEqualTo("reply-1");
        assertThat(textOptions.getId()).isEqualTo("id-1");
        assertThat(textOptions.getCompress()).isFalse();
        assertThat(textOptions.getSenderIdentity()).isEqualTo("alias");

        assertThatThrownBy(() -> room.localParticipant().sendText("bad", "chat")
                .get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(StreamException.class)
                .hasMessageContaining("send text rejected");

        Path file = Path.of("payload.bin");
        ByteStreamInfo byteInfo = room.localParticipant()
                .sendFile(file, "files", SendFileOptions.builder()
                        .mimeType("application/x-test")
                        .name("override.bin")
                        .destinationIdentities(List.of("bob"))
                        .attributes(Map.of("kind", "file"))
                        .streamId("file-stream-1")
                        .compress(false)
                        .build())
                .get(5, TimeUnit.SECONDS);
        assertThat(byteInfo.streamId()).isEqualTo("byte-stream-1");
        assertThat(byteInfo.name()).isEqualTo("payload.bin");
        assertThat(byteInfo.totalSize()).isEqualTo(4L);

        FfiRequest fileRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.SEND_FILE);
        var fileOptions = fileRequest.getSendFile().getOptions();
        assertThat(fileRequest.getSendFile().getFilePath())
                .isEqualTo(file.toAbsolutePath().toString());
        assertThat(fileOptions.getName()).isEqualTo("override.bin");
        assertThat(fileOptions.getMimeType()).isEqualTo("application/x-test");
        assertThat(fileOptions.getDestinationIdentitiesList()).containsExactly("bob");
        assertThat(fileOptions.getAttributesMap()).containsEntry("kind", "file");
        assertThat(fileOptions.getId()).isEqualTo("file-stream-1");
        assertThat(fileOptions.getCompress()).isFalse();
    }

    @Test
    void streamBytesWritesBinaryChunksAndCloseConsumesHandle() throws Exception {
        long writerHandle = 3003L;
        List<byte[]> written = new CopyOnWriteArrayList<>();
        fake.requestHook = request -> {
            switch (request.getMessageCase()) {
                case BYTE_STREAM_OPEN -> {
                    var open = request.getByteStreamOpen();
                    fake.trackHandle(writerHandle);
                    fake.emit(FfiEvent.newBuilder()
                            .setByteStreamOpen(ByteStreamOpenCallback.newBuilder()
                                    .setAsyncId(open.getRequestAsyncId())
                                    .setWriter(OwnedByteStreamWriter.newBuilder()
                                            .setHandle(Phase5TestSupport.handle(writerHandle))
                                            .setInfo(protoByteInfo("bytes-1", "blob",
                                                    "application/octet-stream", 6L, "a.bin"))
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial());
                }
                case BYTE_STREAM_WRITE -> {
                    written.add(request.getByteStreamWrite().getBytes().toByteArray());
                    fake.emit(FfiEvent.newBuilder()
                            .setByteStreamWriterWrite(ByteStreamWriterWriteCallback.newBuilder()
                                    .setAsyncId(request.getByteStreamWrite().getRequestAsyncId())
                                    .buildPartial())
                            .buildPartial());
                }
                case BYTE_STREAM_CLOSE -> fake.emit(FfiEvent.newBuilder()
                        .setByteStreamWriterClose(ByteStreamWriterCloseCallback.newBuilder()
                                .setAsyncId(request.getByteStreamClose().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial());
                default -> {
                }
            }
        };

        ByteStreamWriter writer = room.localParticipant()
                .streamBytes("a.bin", "blob", StreamBytesOptions.builder()
                        .mimeType("application/octet-stream")
                        .totalSize(6L)
                        .attributes(Map.of("x", "y"))
                        .build())
                .get(5, TimeUnit.SECONDS);
        assertThat(writer.info().streamId()).isEqualTo("bytes-1");
        assertThat(writer.info().totalSize()).isEqualTo(6L);

        byte[] first = new byte[] {1, 2, 3};
        byte[] second = new byte[] {4, 5, 6};
        CompletableFuture<Void> w1 = writer.write(first);
        CompletableFuture<Void> w2 = writer.write(second);
        first[0] = 99; // caller mutation must not affect queued payload
        w1.get(5, TimeUnit.SECONDS);
        w2.get(5, TimeUnit.SECONDS);
        assertThat(written).hasSize(2);
        assertThat(written.get(0)).containsExactly(1, 2, 3);
        assertThat(written.get(1)).containsExactly(4, 5, 6);

        writer.closeAsync().get(5, TimeUnit.SECONDS);
        assertThat(fake.rustTakenHandles).contains(writerHandle);
        assertThat(fake.allDrops).doesNotContain(writerHandle);
        assertThatThrownBy(() -> writer.write(new byte[] {7}).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(StreamException.class);
    }

    @Test
    void incomingTextStreamsSupportIncrementalAndReadAll() throws Exception {
        long incrementalHandle = 4001L;
        long readAllHandle = 4002L;
        List<String> chunks = new CopyOnWriteArrayList<>();
        CountDownLatch incrementalDone = new CountDownLatch(1);
        AtomicReference<Throwable> incrementalError = new AtomicReference<>();
        CountDownLatch readAllDone = new CountDownLatch(1);
        AtomicReference<String> readAllResult = new AtomicReference<>();
        AtomicReference<String> handlerIdentity = new AtomicReference<>();
        AtomicReference<TextStreamInfo> eosInfo = new AtomicReference<>();

        room.registerTextStreamHandler("inc", (reader, identity) -> {
            handlerIdentity.set(identity);
            try {
                for (String chunk : reader) {
                    chunks.add(chunk);
                }
                eosInfo.set(reader.info());
            } catch (Throwable t) {
                incrementalError.set(t);
            } finally {
                incrementalDone.countDown();
            }
        });
        room.registerTextStreamHandler("all", (reader, identity) -> {
            reader.readAll().whenComplete((value, error) -> {
                if (error != null) {
                    incrementalError.set(error);
                } else {
                    readAllResult.set(value);
                }
                readAllDone.countDown();
            });
        });

        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.TEXT_READ_INCREMENTAL) {
                long handle = request.getTextReadIncremental().getReaderHandle();
                fake.emit(textChunkEvent(handle, "hel"));
                fake.emit(textChunkEvent(handle, "lo"));
                fake.emit(FfiEvent.newBuilder()
                        .setTextStreamReaderEvent(TextStreamReaderEvent.newBuilder()
                                .setReaderHandle(handle)
                                .setEos(TextStreamReaderEOS.newBuilder()
                                        .putAttributes("final", "yes")
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial());
            } else if (request.getMessageCase() == FfiRequest.MessageCase.TEXT_READ_ALL) {
                long handle = request.getTextReadAll().getReaderHandle();
                fake.emit(FfiEvent.newBuilder()
                        .setTextStreamReaderReadAll(TextStreamReaderReadAllCallback.newBuilder()
                                .setAsyncId(request.getTextReadAll().getRequestAsyncId())
                                .setContent("whole-text")
                                .buildPartial())
                        .buildPartial());
                assertThat(handle).isEqualTo(readAllHandle);
            }
        };

        fake.trackHandle(incrementalHandle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("alice")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(incrementalHandle))
                                .setInfo(protoTextInfo("s-inc", "inc", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(incrementalDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(incrementalError.get()).isNull();
        assertThat(handlerIdentity.get()).isEqualTo("alice");
        assertThat(chunks).containsExactly("hel", "lo");
        assertThat(eosInfo.get().attributes()).containsEntry("final", "yes");

        fake.trackHandle(readAllHandle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("bob")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(readAllHandle))
                                .setInfo(protoTextInfo("s-all", "all", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(readAllDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(readAllResult.get()).isEqualTo("whole-text");
        assertThat(fake.rustTakenHandles).contains(incrementalHandle, readAllHandle);
        assertThat(fake.allDrops).doesNotContain(incrementalHandle, readAllHandle);
    }

    @Test
    void incomingByteStreamsSupportIncrementalReadAllAndWriteToFile() throws Exception {
        long incrementalHandle = 4101L;
        long readAllHandle = 4102L;
        long fileHandle = 4103L;
        List<byte[]> chunks = new CopyOnWriteArrayList<>();
        CountDownLatch incrementalDone = new CountDownLatch(1);
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        CountDownLatch readAllDone = new CountDownLatch(1);
        AtomicReference<byte[]> readAllResult = new AtomicReference<>();
        CountDownLatch fileDone = new CountDownLatch(1);
        AtomicReference<Path> fileResult = new AtomicReference<>();
        AtomicReference<String> fileDirectory = new AtomicReference<>();
        AtomicReference<String> fileName = new AtomicReference<>();

        room.registerByteStreamHandler("b-inc", (reader, identity) -> {
            try {
                for (byte[] chunk : reader) {
                    chunks.add(chunk);
                }
            } catch (Throwable t) {
                errorRef.set(t);
            } finally {
                incrementalDone.countDown();
            }
        });
        room.registerByteStreamHandler("b-all", (reader, identity) ->
                reader.readAll().whenComplete((value, error) -> {
                    if (error != null) {
                        errorRef.set(error);
                    } else {
                        readAllResult.set(value);
                    }
                    readAllDone.countDown();
                }));
        room.registerByteStreamHandler("b-file", (reader, identity) -> {
            CompletableFuture<Path> future = reader.writeToFile(Path.of("out-dir"), "override.bin");
            future.whenComplete((value, error) -> {
                if (error != null) {
                    errorRef.set(error);
                } else {
                    fileResult.set(value);
                }
                fileDone.countDown();
            });
        });

        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.BYTE_READ_INCREMENTAL) {
                long handle = request.getByteReadIncremental().getReaderHandle();
                fake.emit(byteChunkEvent(handle, new byte[] {1, 2}));
                fake.emit(byteChunkEvent(handle, new byte[] {3, 4}));
                fake.emit(FfiEvent.newBuilder()
                        .setByteStreamReaderEvent(ByteStreamReaderEvent.newBuilder()
                                .setReaderHandle(handle)
                                .setEos(ByteStreamReaderEOS.getDefaultInstance())
                                .buildPartial())
                        .buildPartial());
            } else if (request.getMessageCase() == FfiRequest.MessageCase.BYTE_READ_ALL) {
                fake.emit(FfiEvent.newBuilder()
                        .setByteStreamReaderReadAll(ByteStreamReaderReadAllCallback.newBuilder()
                                .setAsyncId(request.getByteReadAll().getRequestAsyncId())
                                .setContent(ByteString.copyFrom(new byte[] {9, 8, 7}))
                                .buildPartial())
                        .buildPartial());
            } else if (request.getMessageCase() == FfiRequest.MessageCase.BYTE_WRITE_TO_FILE) {
                var writeToFile = request.getByteWriteToFile();
                fileDirectory.set(writeToFile.hasDirectory()
                        ? writeToFile.getDirectory() : null);
                fileName.set(writeToFile.hasNameOverride()
                        ? writeToFile.getNameOverride() : null);
                fake.emit(FfiEvent.newBuilder()
                        .setByteStreamReaderWriteToFile(
                                ByteStreamReaderWriteToFileCallback.newBuilder()
                                        .setAsyncId(writeToFile.getRequestAsyncId())
                                        .setFilePath("out-dir/override.bin")
                                        .buildPartial())
                        .buildPartial());
            }
        };

        emitByteOpened(incrementalHandle, "b-inc", "data.bin");
        assertThat(incrementalDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(errorRef.get()).isNull();
        assertThat(chunks).hasSize(2);
        assertThat(chunks.get(0)).containsExactly(1, 2);
        assertThat(chunks.get(1)).containsExactly(3, 4);

        emitByteOpened(readAllHandle, "b-all", "data.bin");
        assertThat(readAllDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(errorRef.get()).isNull();
        assertThat(readAllResult.get()).containsExactly(9, 8, 7);

        emitByteOpened(fileHandle, "b-file", "data.bin");
        assertThat(fileDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(errorRef.get()).isNull();
        assertThat(fileResult.get()).isEqualTo(Path.of("out-dir/override.bin"));
        assertThat(fileDirectory.get()).isEqualTo("out-dir");
        assertThat(fileName.get()).isEqualTo("override.bin");
        assertThat(fake.rustTakenHandles)
                .contains(incrementalHandle, readAllHandle, fileHandle);
        assertThat(fake.allDrops).doesNotContain(incrementalHandle, readAllHandle, fileHandle);
    }

    @Test
    void abnormalEosUnhandledTopicAndThrowingHandlerReleaseHandles() throws Exception {
        long failHandle = 4201L;
        long unhandledTextHandle = 4202L;
        long throwingHandle = 4203L;
        long unhandledByteHandle = 4204L;
        CountDownLatch failLatch = new CountDownLatch(1);
        AtomicReference<Throwable> failError = new AtomicReference<>();

        room.registerTextStreamHandler("abort", (reader, identity) -> {
            try {
                while (reader.nextChunk() != null) {
                    // drain until the injected EOS error surfaces
                }
            } catch (Throwable t) {
                failError.set(t);
            } finally {
                failLatch.countDown();
            }
        });
        room.registerByteStreamHandler("throw", (reader, identity) -> {
            throw new IllegalStateException("handler boom");
        });

        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.TEXT_READ_INCREMENTAL) {
                long handle = request.getTextReadIncremental().getReaderHandle();
                fake.emit(textChunkEvent(handle, "partial"));
                fake.emit(FfiEvent.newBuilder()
                        .setTextStreamReaderEvent(TextStreamReaderEvent.newBuilder()
                                .setReaderHandle(handle)
                                .setEos(TextStreamReaderEOS.newBuilder()
                                        .setError(StreamError.newBuilder()
                                                .setDescription("sender aborted"))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial());
            }
        };

        // Abnormal EOS raises StreamException and does not drop the consumed handle.
        fake.trackHandle(failHandle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("alice")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(failHandle))
                                .setInfo(protoTextInfo("s-fail", "abort", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(failLatch.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(failError.get()).isInstanceOf(StreamException.class)
                .hasMessageContaining("sender aborted");
        assertThat(fake.allDrops).doesNotContain(failHandle);

        // No handler registered: room drops the opened reader handle.
        fake.trackHandle(unhandledTextHandle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("alice")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(unhandledTextHandle))
                                .setInfo(protoTextInfo("s-unhandled", "missing", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("unhandled text stream handle dropped",
                () -> !fake.liveHandles.contains(unhandledTextHandle));
        assertThat(fake.allDrops).contains(unhandledTextHandle);

        // Handler throwing synchronously closes the reader and drops its handle.
        fake.trackHandle(throwingHandle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setByteStreamOpened(ByteStreamOpened.newBuilder()
                        .setParticipantIdentity("alice")
                        .setReader(OwnedByteStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(throwingHandle))
                                .setInfo(protoByteInfo("b-throw", "throw",
                                        "application/octet-stream", null, "x.bin"))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("throwing handler reader handle dropped",
                () -> !fake.liveHandles.contains(throwingHandle));
        assertThat(fake.allDrops).contains(throwingHandle);

        // Unhandled byte topic drops its reader handle too.
        fake.trackHandle(unhandledByteHandle);
        emitByteOpened(unhandledByteHandle, "unhandled-byte", "x.bin");
        Phase5TestSupport.awaitCondition("unhandled byte stream handle dropped",
                () -> !fake.liveHandles.contains(unhandledByteHandle));
        assertThat(fake.allDrops).contains(unhandledByteHandle);
    }

    @Test
    void roomCloseDropsOpenWritersAndSignalsDisconnectToBlockedReaders() throws Exception {
        long writerHandle = 4301L;
        long readerHandle = 4302L;
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.TEXT_STREAM_OPEN) {
                fake.trackHandle(writerHandle);
                fake.emit(FfiEvent.newBuilder()
                        .setTextStreamOpen(TextStreamOpenCallback.newBuilder()
                                .setAsyncId(request.getTextStreamOpen().getRequestAsyncId())
                                .setWriter(OwnedTextStreamWriter.newBuilder()
                                        .setHandle(Phase5TestSupport.handle(writerHandle))
                                        .setInfo(protoTextInfo("open-writer", "t",
                                                "text/plain", null, List.of()))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial());
            } else if (request.getMessageCase()
                    == FfiRequest.MessageCase.TEXT_READ_INCREMENTAL) {
                long handle = request.getTextReadIncremental().getReaderHandle();
                fake.emit(textChunkEvent(handle, "first"));
            }
        };

        TextStreamWriter writer = room.localParticipant().streamText("t")
                .get(5, TimeUnit.SECONDS);
        assertThat(writer).isNotNull();
        CountDownLatch handlerGotFirst = new CountDownLatch(1);
        CountDownLatch readerFailed = new CountDownLatch(1);
        AtomicReference<Throwable> disconnectError = new AtomicReference<>();
        room.registerTextStreamHandler("blocked", (reader, identity) -> {
            if (!"first".equals(reader.nextChunk())) {
                throw new IllegalStateException("expected first chunk");
            }
            handlerGotFirst.countDown();
            try {
                reader.nextChunk();
            } catch (Throwable t) {
                disconnectError.set(t);
            } finally {
                readerFailed.countDown();
            }
        });

        // Trigger the incoming stream from the application lane.
        fake.trackHandle(readerHandle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("alice")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(readerHandle))
                                .setInfo(protoTextInfo("r-blocked", "blocked", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(handlerGotFirst.await(5, TimeUnit.SECONDS)).isTrue();

        room.close();

        assertThat(readerFailed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(disconnectError.get()).isInstanceOf(StreamException.class)
                .hasMessageContaining("Disconnected while receiving");
        assertThat(fake.allDrops).contains(writerHandle);
        assertThat(fake.allDrops).doesNotContain(readerHandle);
        assertThat(fake.liveHandles).isEmpty();
    }

    @Test
    void concurrentIncomingReadersStayIndependent() throws Exception {
        long firstHandle = 4401L;
        long secondHandle = 4402L;
        CountDownLatch done = new CountDownLatch(2);
        AtomicReference<String> firstResult = new AtomicReference<>();
        AtomicReference<String> secondResult = new AtomicReference<>();
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        room.registerTextStreamHandler("concurrent-1", (reader, identity) ->
                reader.readAll().whenComplete((value, error) -> {
                    if (error != null) {
                        errorRef.set(error);
                    } else {
                        firstResult.set(value);
                    }
                    done.countDown();
                }));
        room.registerTextStreamHandler("concurrent-2", (reader, identity) ->
                reader.readAll().whenComplete((value, error) -> {
                    if (error != null) {
                        errorRef.set(error);
                    } else {
                        secondResult.set(value);
                    }
                    done.countDown();
                }));
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.TEXT_READ_ALL) {
                long handle = request.getTextReadAll().getReaderHandle();
                String content = handle == firstHandle ? "first-stream" : "second-stream";
                fake.emit(FfiEvent.newBuilder()
                        .setTextStreamReaderReadAll(TextStreamReaderReadAllCallback.newBuilder()
                                .setAsyncId(request.getTextReadAll().getRequestAsyncId())
                                .setContent(content)
                                .buildPartial())
                        .buildPartial());
            }
        };

        fake.trackHandle(firstHandle);
        fake.trackHandle(secondHandle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("alice")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(firstHandle))
                                .setInfo(protoTextInfo("c1", "concurrent-1", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setTextStreamOpened(TextStreamOpened.newBuilder()
                        .setParticipantIdentity("bob")
                        .setReader(OwnedTextStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(secondHandle))
                                .setInfo(protoTextInfo("c2", "concurrent-2", "text/plain",
                                        null, List.of()))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(errorRef.get()).isNull();
        assertThat(firstResult.get()).isEqualTo("first-stream");
        assertThat(secondResult.get()).isEqualTo("second-stream");
        assertThat(fake.allDrops).doesNotContain(firstHandle, secondHandle);
    }

    @Test
    void textWriterSerializationSurvivesCancelledWriteAndQueuedClose() throws Exception {
        long writerHandle = 3101L;
        TextStreamWriter writer = openTextWriter(writerHandle, "serial-text");

        CompletableFuture<Void> first = writer.write("one");
        Phase5TestSupport.awaitCondition("first text write submitted",
                () -> fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_WRITE) == 1);
        CompletableFuture<Void> second = writer.write("two");
        assertThat(fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_WRITE)).isEqualTo(1);
        assertThat(first.cancel(true)).isTrue();
        CompletableFuture<Void> close = writer.closeAsync("bye");
        assertThat(close.cancel(true)).isTrue();
        assertThat(fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_CLOSE)).isZero();

        long firstAsyncId = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.TEXT_STREAM_WRITE)
                .getTextStreamWrite().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setTextStreamWriterWrite(TextStreamWriterWriteCallback.newBuilder()
                        .setAsyncId(firstAsyncId)
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("second text write submitted",
                () -> fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_WRITE) == 2);
        long secondAsyncId = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.TEXT_STREAM_WRITE)
                .getTextStreamWrite().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setTextStreamWriterWrite(TextStreamWriterWriteCallback.newBuilder()
                        .setAsyncId(secondAsyncId)
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("queued text close submitted after cancelled close copy",
                () -> fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_CLOSE) == 1);
        assertThat(second.isCancelled()).isFalse();
        second.get(5, TimeUnit.SECONDS);
        assertThat(fake.requests.stream()
                .filter(r -> r.getMessageCase() == FfiRequest.MessageCase.TEXT_STREAM_WRITE)
                .map(r -> r.getTextStreamWrite().getText())
                .toList()).containsExactly("one", "two");
        FfiRequest closeRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.TEXT_STREAM_CLOSE);
        assertThat(closeRequest.getTextStreamClose().getReason()).isEqualTo("bye");
        assertThat(fake.rustTakenHandles).contains(writerHandle);
        assertThat(fake.allDrops).doesNotContain(writerHandle);

        CompletableFuture<Void> repeat = writer.closeAsync();
        fake.emit(FfiEvent.newBuilder()
                .setTextStreamWriterClose(TextStreamWriterCloseCallback.newBuilder()
                        .setAsyncId(closeRequest.getTextStreamClose().getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
        assertThat(repeat.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(writer.write("late")).isCompletedExceptionally();
        writer.close();
        assertThat(fake.allDrops).doesNotContain(writerHandle);
    }

    @Test
    void byteWriterSerializationSurvivesCancelledWriteAndQueuedClose() throws Exception {
        long writerHandle = 3102L;
        ByteStreamWriter writer = openByteWriter(writerHandle, "serial-bytes", "blob.bin");

        CompletableFuture<Void> first = writer.write(new byte[] {1});
        Phase5TestSupport.awaitCondition("first byte write submitted",
                () -> fake.requestCount(FfiRequest.MessageCase.BYTE_STREAM_WRITE) == 1);
        CompletableFuture<Void> second = writer.write(new byte[] {2});
        assertThat(fake.requestCount(FfiRequest.MessageCase.BYTE_STREAM_WRITE)).isEqualTo(1);
        assertThat(first.cancel(true)).isTrue();
        CompletableFuture<Void> close = writer.closeAsync("done");
        assertThat(close.cancel(true)).isTrue();
        assertThat(fake.requestCount(FfiRequest.MessageCase.BYTE_STREAM_CLOSE)).isZero();

        long firstAsyncId = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.BYTE_STREAM_WRITE)
                .getByteStreamWrite().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setByteStreamWriterWrite(ByteStreamWriterWriteCallback.newBuilder()
                        .setAsyncId(firstAsyncId)
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("second byte write submitted",
                () -> fake.requestCount(FfiRequest.MessageCase.BYTE_STREAM_WRITE) == 2);
        long secondAsyncId = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.BYTE_STREAM_WRITE)
                .getByteStreamWrite().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setByteStreamWriterWrite(ByteStreamWriterWriteCallback.newBuilder()
                        .setAsyncId(secondAsyncId)
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("queued byte close submitted after cancelled close copy",
                () -> fake.requestCount(FfiRequest.MessageCase.BYTE_STREAM_CLOSE) == 1);
        second.get(5, TimeUnit.SECONDS);
        List<byte[]> chunks = fake.requests.stream()
                .filter(r -> r.getMessageCase() == FfiRequest.MessageCase.BYTE_STREAM_WRITE)
                .map(r -> r.getByteStreamWrite().getBytes().toByteArray())
                .toList();
        assertThat(chunks).hasSize(2);
        assertThat(chunks.get(0)).containsExactly(1);
        assertThat(chunks.get(1)).containsExactly(2);
        FfiRequest closeRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.BYTE_STREAM_CLOSE);
        assertThat(closeRequest.getByteStreamClose().getReason()).isEqualTo("done");
        assertThat(fake.rustTakenHandles).contains(writerHandle);
        assertThat(fake.allDrops).doesNotContain(writerHandle);

        CompletableFuture<Void> repeat = writer.closeAsync();
        fake.emit(FfiEvent.newBuilder()
                .setByteStreamWriterClose(ByteStreamWriterCloseCallback.newBuilder()
                        .setAsyncId(closeRequest.getByteStreamClose().getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
        assertThat(repeat.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(writer.write(new byte[] {3})).isCompletedExceptionally();
        writer.close();
        assertThat(fake.allDrops).doesNotContain(writerHandle);
    }

    @Test
    void writersHoldHandleBorrowAcrossNativeSubmission() throws Exception {
        long textHandle = 3105L;
        TextStreamWriter textWriter = openTextWriter(textHandle, "borrow-text");
        verifyBorrowHeldAcrossSubmission(
                textWriter,
                textHandle,
                FfiRequest.MessageCase.TEXT_STREAM_WRITE,
                () -> textWriter.write("chunk"),
                request -> fake.emit(FfiEvent.newBuilder()
                        .setTextStreamWriterWrite(TextStreamWriterWriteCallback.newBuilder()
                                .setAsyncId(request.getTextStreamWrite().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial()));

        long byteHandle = 3106L;
        ByteStreamWriter byteWriter = openByteWriter(byteHandle, "borrow-bytes", "borrow.bin");
        verifyBorrowHeldAcrossSubmission(
                byteWriter,
                byteHandle,
                FfiRequest.MessageCase.BYTE_STREAM_WRITE,
                () -> byteWriter.write(new byte[] {7}),
                request -> fake.emit(FfiEvent.newBuilder()
                        .setByteStreamWriterWrite(ByteStreamWriterWriteCallback.newBuilder()
                                .setAsyncId(request.getByteStreamWrite().getRequestAsyncId())
                                .buildPartial())
                        .buildPartial()));
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private void verifyBorrowHeldAcrossSubmission(
            Object writer,
            long writerHandle,
            FfiRequest.MessageCase writeCase,
            Supplier<CompletableFuture<Void>> writeAction,
            java.util.function.Consumer<FfiRequest> callbackEmitter) throws Exception {
        Field handleField = writer.getClass().getDeclaredField("handle");
        handleField.setAccessible(true);
        FfiHandle handle = (FfiHandle) handleField.get(writer);
        CountDownLatch hookDone = new CountDownLatch(1);
        AtomicBoolean stateClosedInHook = new AtomicBoolean();
        AtomicBoolean closerFinishedInHook = new AtomicBoolean(true);
        AtomicBoolean closerFinished = new AtomicBoolean();
        fake.requestHook = request -> {
            if (request.getMessageCase() != writeCase) {
                return;
            }
            Thread closer = new Thread(() -> {
                handle.close();
                closerFinished.set(true);
            }, "writer-handle-closer");
            closer.setDaemon(true);
            closer.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handle.state() != HandleState.CLOSED && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            long settle = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
            while (!closerFinished.get() && System.nanoTime() < settle) {
                try {
                    Thread.sleep(1);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            stateClosedInHook.set(handle.state() == HandleState.CLOSED);
            closerFinishedInHook.set(closerFinished.get());
            hookDone.countDown();
        };
        CompletableFuture<Void> writeFuture = writeAction.get();
        assertThat(hookDone.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(stateClosedInHook).isTrue();
        assertThat(closerFinishedInHook)
                .as("handle must not be dropped while native submission borrow is held")
                .isFalse();
        Phase5TestSupport.awaitCondition("handle closer completes after borrow release",
                closerFinished::get);
        assertThat(fake.dropsFor(writerHandle)).isEqualTo(1);
        fake.requestHook = null;
        callbackEmitter.accept(Phase5TestSupport.lastRequest(fake, writeCase));
        assertThat(writeFuture.get(5, TimeUnit.SECONDS)).isNull();
    }

    private TextStreamWriter openTextWriter(long writerHandle, String topic) throws Exception {
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.TEXT_STREAM_OPEN) {
                var open = request.getTextStreamOpen();
                fake.trackHandle(writerHandle);
                fake.emit(FfiEvent.newBuilder()
                        .setTextStreamOpen(TextStreamOpenCallback.newBuilder()
                                .setAsyncId(open.getRequestAsyncId())
                                .setWriter(OwnedTextStreamWriter.newBuilder()
                                        .setHandle(Phase5TestSupport.handle(writerHandle))
                                        .setInfo(protoTextInfo("text-" + writerHandle, topic,
                                                "text/plain", null, List.of()))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial());
            }
        };
        TextStreamWriter writer = room.localParticipant().streamText(topic)
                .get(5, TimeUnit.SECONDS);
        fake.requestHook = null;
        return writer;
    }

    private ByteStreamWriter openByteWriter(long writerHandle, String topic, String name)
            throws Exception {
        fake.requestHook = request -> {
            if (request.getMessageCase() == FfiRequest.MessageCase.BYTE_STREAM_OPEN) {
                var open = request.getByteStreamOpen();
                fake.trackHandle(writerHandle);
                fake.emit(FfiEvent.newBuilder()
                        .setByteStreamOpen(ByteStreamOpenCallback.newBuilder()
                                .setAsyncId(open.getRequestAsyncId())
                                .setWriter(OwnedByteStreamWriter.newBuilder()
                                        .setHandle(Phase5TestSupport.handle(writerHandle))
                                        .setInfo(protoByteInfo("bytes-" + writerHandle, topic,
                                                "application/octet-stream", null, name))
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial());
            }
        };
        ByteStreamWriter writer = room.localParticipant().streamBytes(name, topic)
                .get(5, TimeUnit.SECONDS);
        fake.requestHook = null;
        return writer;
    }

    private void emitByteOpened(long handle, String topic, String name) {
        fake.trackHandle(handle);
        fake.emitRoomEvent(ROOM_HANDLE, io.github.kongweiguang.livekit.rtc.internal.proto.RoomEvent
                .newBuilder()
                .setByteStreamOpened(ByteStreamOpened.newBuilder()
                        .setParticipantIdentity("alice")
                        .setReader(OwnedByteStreamReader.newBuilder()
                                .setHandle(Phase5TestSupport.handle(handle))
                                .setInfo(protoByteInfo("b-" + handle, topic,
                                        "application/octet-stream", null, name))
                                .buildPartial())
                        .buildPartial())
                .buildPartial());
    }

    private static FfiEvent textChunkEvent(long handle, String content) {
        return FfiEvent.newBuilder()
                .setTextStreamReaderEvent(TextStreamReaderEvent.newBuilder()
                        .setReaderHandle(handle)
                        .setChunkReceived(TextStreamReaderChunkReceived.newBuilder()
                                .setContent(content)
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static FfiEvent byteChunkEvent(long handle, byte[] content) {
        return FfiEvent.newBuilder()
                .setByteStreamReaderEvent(ByteStreamReaderEvent.newBuilder()
                        .setReaderHandle(handle)
                        .setChunkReceived(ByteStreamReaderChunkReceived.newBuilder()
                                .setContent(ByteString.copyFrom(content))
                                .buildPartial())
                        .buildPartial())
                .buildPartial();
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamInfo protoTextInfo(
            String streamId, String topic, String mime, Long totalLength, List<String> attachments) {
        var builder = io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamInfo.newBuilder()
                .setStreamId(streamId)
                .setTimestamp(1_700_000_000_000L)
                .setMimeType(mime)
                .setTopic(topic)
                .setOperationType(
                        io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamInfo
                                .OperationType.CREATE)
                .setEncryptionType(EncryptionType.NONE)
                .addAllAttachedStreamIds(attachments);
        if (totalLength != null) {
            builder.setTotalLength(totalLength);
        }
        return builder.buildPartial();
    }

    private static io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamInfo protoByteInfo(
            String streamId, String topic, String mime, Long totalLength, String name) {
        var builder = io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamInfo.newBuilder()
                .setStreamId(streamId)
                .setTimestamp(1_700_000_000_000L)
                .setMimeType(mime)
                .setTopic(topic)
                .setName(name)
                .setEncryptionType(EncryptionType.NONE);
        if (totalLength != null) {
            builder.setTotalLength(totalLength);
        }
        return builder.buildPartial();
    }
}
