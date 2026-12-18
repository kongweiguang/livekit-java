/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.Phase5TestSupport.FakeFfiTransport;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamWriterCloseCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterCloseCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamWriterWriteCallback;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Deterministic contract tests for native stream trailer attributes. */
@Timeout(25)
class StreamWriterTrailerAttributesTest {

    private static final long ROOM_HANDLE = 6001L;
    private static final long LOCAL_HANDLE = 6002L;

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
    void textWriterCloseSendsTrailerAttributeSnapshotOnlyOnce() throws Exception {
        long writerHandle = 3201L;
        TextStreamWriter writer = newTextWriter(writerHandle, "trailer-text");
        fake.requestHook = this::emitTextClose;

        CompletableFuture<Void> pendingWrite = writer.write("pending");
        Phase5TestSupport.awaitCondition("pending text write",
                () -> fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_WRITE) == 1);

        Map<String, String> attributes = new LinkedHashMap<>();
        attributes.put("lk.transcription_final", "true");
        attributes.put("language", "en");
        CompletableFuture<Void> close = writer.closeAsync("done", attributes);
        attributes.put("language", "fr");
        attributes.put("late", "ignored");
        CompletableFuture<Void> repeat = writer.closeAsync(
                "replacement", Map.of("late", "ignored"));
        assertThat(fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_CLOSE)).isZero();

        long writeAsyncId = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.TEXT_STREAM_WRITE)
                .getTextStreamWrite().getRequestAsyncId();
        fake.emit(FfiEvent.newBuilder()
                .setTextStreamWriterWrite(TextStreamWriterWriteCallback.newBuilder()
                        .setAsyncId(writeAsyncId)
                        .buildPartial())
                .buildPartial());
        Phase5TestSupport.awaitCondition("serialized text close",
                () -> fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_CLOSE) == 1);

        FfiRequest closeRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.TEXT_STREAM_CLOSE);
        assertThat(closeRequest.getTextStreamClose().getReason()).isEqualTo("done");
        assertThat(closeRequest.getTextStreamClose().getAttributesMap())
                .isEqualTo(Map.of("lk.transcription_final", "true", "language", "en"));
        pendingWrite.get(5, TimeUnit.SECONDS);
        close.get(5, TimeUnit.SECONDS);
        repeat.get(5, TimeUnit.SECONDS);
        writer.closeAsync().get(5, TimeUnit.SECONDS);
        writer.close();
        assertThat(fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_CLOSE)).isEqualTo(1);
        assertThat(fake.allDrops).doesNotContain(writerHandle);
    }

    @Test
    void textWriterCloseAcceptsAttributesOnlyNullAndEmptyMaps() throws Exception {
        TextStreamWriter attributesOnly = newTextWriter(3202L, "trailer-attributes-only");
        TextStreamWriter nullAttributes = newTextWriter(3203L, "trailer-null");
        TextStreamWriter emptyAttributes = newTextWriter(3204L, "trailer-empty");
        fake.requestHook = this::emitTextClose;

        attributesOnly.closeAsync(Map.of("lk.transcription_final", "true"))
                .get(5, TimeUnit.SECONDS);
        nullAttributes.closeAsync("null-map", null).get(5, TimeUnit.SECONDS);
        emptyAttributes.closeAsync(Map.of()).get(5, TimeUnit.SECONDS);

        List<FfiRequest> closes = fake.requests.stream()
                .filter(request -> request.getMessageCase()
                        == FfiRequest.MessageCase.TEXT_STREAM_CLOSE)
                .toList();
        assertThat(closes).hasSize(3);
        assertThat(closes.get(0).getTextStreamClose().hasReason()).isFalse();
        assertThat(closes.get(0).getTextStreamClose().getReason()).isEmpty();
        assertThat(closes.get(0).getTextStreamClose().getAttributesMap())
                .isEqualTo(Map.of("lk.transcription_final", "true"));
        assertThat(closes.get(1).getTextStreamClose().getReason()).isEqualTo("null-map");
        assertThat(closes.get(1).getTextStreamClose().getAttributesMap()).isEmpty();
        assertThat(closes.get(2).getTextStreamClose().getReason()).isEmpty();
        assertThat(closes.get(2).getTextStreamClose().getAttributesMap()).isEmpty();
    }

    @Test
    void textWriterCloseRejectsNullTrailerKeysAndValuesBeforeCloseStarts() throws Exception {
        long writerHandle = 3205L;
        TextStreamWriter writer = newTextWriter(writerHandle, "trailer-validation");
        fake.requestHook = this::emitTextClose;
        Map<String, String> nullKey = new HashMap<>();
        nullKey.put(null, "value");
        Map<String, String> nullValue = new HashMap<>();
        nullValue.put("key", null);

        assertThatThrownBy(() -> writer.closeAsync(nullKey))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("null keys");
        assertThatThrownBy(() -> writer.closeAsync("bad", nullValue))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("null values");
        assertThat(fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_CLOSE)).isZero();

        writer.closeAsync("valid", Map.of("key", "value")).get(5, TimeUnit.SECONDS);
        assertThat(fake.requestCount(FfiRequest.MessageCase.TEXT_STREAM_CLOSE)).isEqualTo(1);
        assertThat(fake.allDrops).doesNotContain(writerHandle);
    }

    @Test
    void byteWriterCloseSendsTrailerAttributesOnlyOnce() throws Exception {
        long writerHandle = 3206L;
        ByteStreamWriter writer = newByteWriter(writerHandle, "trailer-bytes", "trailer.bin");
        fake.requestHook = this::emitByteClose;

        CompletableFuture<Void> close = writer.closeAsync(
                "done", Map.of("final", "yes"));
        CompletableFuture<Void> repeat = writer.closeAsync(Map.of("ignored", "yes"));
        close.get(5, TimeUnit.SECONDS);
        repeat.get(5, TimeUnit.SECONDS);

        FfiRequest closeRequest = Phase5TestSupport.lastRequest(
                fake, FfiRequest.MessageCase.BYTE_STREAM_CLOSE);
        assertThat(closeRequest.getByteStreamClose().getReason()).isEqualTo("done");
        assertThat(closeRequest.getByteStreamClose().getAttributesMap())
                .isEqualTo(Map.of("final", "yes"));
        assertThat(fake.requestCount(FfiRequest.MessageCase.BYTE_STREAM_CLOSE)).isEqualTo(1);
        assertThat(fake.allDrops).doesNotContain(writerHandle);
    }

    /** Creates a writer around an isolated fake native handle. */
    private TextStreamWriter newTextWriter(long handleId, String topic) {
        fake.trackHandle(handleId);
        return new TextStreamWriter(room, new TextStreamInfo(
                "text-" + handleId, "text/plain", topic, 1_700_000_000_000L,
                null, Map.of(), List.of()), handleId);
    }

    /** Creates a byte writer around an isolated fake native handle. */
    private ByteStreamWriter newByteWriter(long handleId, String topic, String name) {
        fake.trackHandle(handleId);
        return new ByteStreamWriter(room, new ByteStreamInfo(
                "bytes-" + handleId, "application/octet-stream", topic, 1_700_000_000_000L,
                null, Map.of(), name), handleId);
    }

    /** Completes text close requests while leaving writes under test control. */
    private void emitTextClose(FfiRequest request) {
        if (request.getMessageCase() != FfiRequest.MessageCase.TEXT_STREAM_CLOSE) {
            return;
        }
        fake.emit(FfiEvent.newBuilder()
                .setTextStreamWriterClose(TextStreamWriterCloseCallback.newBuilder()
                        .setAsyncId(request.getTextStreamClose().getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
    }

    /** Completes byte close requests with the fake transport's async id. */
    private void emitByteClose(FfiRequest request) {
        if (request.getMessageCase() != FfiRequest.MessageCase.BYTE_STREAM_CLOSE) {
            return;
        }
        fake.emit(FfiEvent.newBuilder()
                .setByteStreamWriterClose(ByteStreamWriterCloseCallback.newBuilder()
                        .setAsyncId(request.getByteStreamClose().getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
    }
}
