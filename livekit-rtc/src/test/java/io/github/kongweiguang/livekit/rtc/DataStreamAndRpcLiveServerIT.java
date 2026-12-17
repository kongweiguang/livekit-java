/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.rpc.RpcCallInfo;
import io.github.kongweiguang.livekit.rtc.rpc.RpcError;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Live two-client WSL {@code livekit-server --dev} end-to-end verification for
 * Text/Byte data streams, bidirectional RPC with interceptors, and clean room
 * teardown.
 */
@Timeout(120)
class DataStreamAndRpcLiveServerIT {

    @Test
    void twoClientsExchangeDataStreamsAndRpcOverLiveKitServer() throws Exception {
        String url = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(url != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        String roomName = "livekit-java-phase5a-" + UUID.randomUUID();
        String aliceToken = token(apiKey, apiSecret, roomName, "alice", "Alice");
        String bobToken = token(apiKey, apiSecret, roomName, "bob", "Bob");

        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        Thread.UncaughtExceptionHandler previousHandler =
                Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((thread, error) ->
                uncaught.compareAndSet(null, error));

        Path tempDir = Files.createTempDirectory("livekit-ds-rpc-e2e-");
        Room alice = new Room();
        Room bob = new Room();
        try {
            CountDownLatch aliceConnected = new CountDownLatch(1);
            CountDownLatch bobConnected = new CountDownLatch(1);
            alice.addListener(new RoomListener() {
                @Override
                public void onConnected(Room room) {
                    aliceConnected.countDown();
                }
            });
            bob.addListener(new RoomListener() {
                @Override
                public void onConnected(Room room) {
                    bobConnected.countDown();
                }
            });

            alice.connect(url, aliceToken).get(20, TimeUnit.SECONDS);
            assertThat(aliceConnected.await(20, TimeUnit.SECONDS)).isTrue();
            bob.connect(url, bobToken).get(20, TimeUnit.SECONDS);
            assertThat(bobConnected.await(20, TimeUnit.SECONDS)).isTrue();
            awaitCondition("alice sees bob",
                    () -> alice.remoteParticipants().containsKey("bob"));
            awaitCondition("bob sees alice",
                    () -> bob.remoteParticipants().containsKey("alice"));

            // ----------------------------------------------------------
            // 1. Text streams: sendText (readAll) + streamText (incremental)
            // ----------------------------------------------------------
            CountDownLatch sendTextReceived = new CountDownLatch(1);
            AtomicReference<String> sendTextValue = new AtomicReference<>();
            AtomicReference<String> sendTextSender = new AtomicReference<>();
            bob.registerTextStreamHandler("e2e-text-all", (reader, identity) -> {
                sendTextSender.set(identity);
                reader.readAll().whenComplete((value, error) -> {
                    if (error == null) {
                        sendTextValue.set(value);
                    }
                    sendTextReceived.countDown();
                });
            });

            CountDownLatch streamTextReceived = new CountDownLatch(1);
            AtomicReference<String> streamTextValue = new AtomicReference<>();
            AtomicReference<TextStreamInfo> streamTextInfo = new AtomicReference<>();
            bob.registerTextStreamHandler("e2e-text-stream", (reader, identity) -> {
                streamTextInfo.set(reader.info());
                StringBuilder builder = new StringBuilder();
                try {
                    for (String chunk : reader) {
                        builder.append(chunk);
                    }
                    streamTextValue.set(builder.toString());
                } finally {
                    streamTextReceived.countDown();
                }
            });

            String oneShotText = "hello from alice one-shot ✓";
            TextStreamInfo sentTextInfo = alice.localParticipant()
                    .sendText(oneShotText, "e2e-text-all")
                    .get(15, TimeUnit.SECONDS);
            assertThat(sentTextInfo.streamId()).isNotBlank();
            assertThat(sentTextInfo.mimeType()).isEqualTo("text/plain");
            assertThat(sentTextInfo.topic()).isEqualTo("e2e-text-all");
            assertThat(sentTextInfo.totalSize())
                    .isEqualTo((long) oneShotText.getBytes(StandardCharsets.UTF_8).length);
            assertThat(sendTextReceived.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(sendTextValue.get()).isEqualTo(oneShotText);
            assertThat(sendTextSender.get()).isEqualTo("alice");

            TextStreamWriter textWriter = alice.localParticipant()
                    .streamText("e2e-text-stream")
                    .get(15, TimeUnit.SECONDS);
            assertThat(textWriter.info().streamId()).isNotBlank();
            List<String> textChunks = List.of("chunk-one-", "chunk-two-", "chunk-three-✓");
            for (String chunk : textChunks) {
                textWriter.write(chunk).get(15, TimeUnit.SECONDS);
            }
            textWriter.closeAsync().get(15, TimeUnit.SECONDS);
            assertThat(streamTextReceived.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(streamTextValue.get()).isEqualTo(String.join("", textChunks));
            assertThat(streamTextInfo.get().topic()).isEqualTo("e2e-text-stream");

            // ----------------------------------------------------------
            // 2. Byte streams: streamBytes (readAll) + sendFile (writeToFile)
            // ----------------------------------------------------------
            byte[] streamPayload = new byte[12_000];
            for (int i = 0; i < streamPayload.length; i++) {
                streamPayload[i] = (byte) (i * 31 + 7);
            }
            CountDownLatch streamBytesReceived = new CountDownLatch(1);
            AtomicReference<byte[]> streamBytesValue = new AtomicReference<>();
            bob.registerByteStreamHandler("e2e-byte-stream", (reader, identity) ->
                    reader.readAll().whenComplete((value, error) -> {
                        if (error == null) {
                            streamBytesValue.set(value);
                        }
                        streamBytesReceived.countDown();
                    }));

            ByteStreamWriter byteWriter = alice.localParticipant()
                    .streamBytes("stream.bin", "e2e-byte-stream")
                    .get(15, TimeUnit.SECONDS);
            for (int offset = 0; offset < streamPayload.length; offset += 3_000) {
                int end = Math.min(streamPayload.length, offset + 3_000);
                byteWriter.write(Arrays.copyOfRange(streamPayload, offset, end))
                        .get(15, TimeUnit.SECONDS);
            }
            byteWriter.closeAsync().get(15, TimeUnit.SECONDS);
            assertThat(streamBytesReceived.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(streamBytesValue.get()).isEqualTo(streamPayload);

            byte[] filePayload = new byte[8_000];
            for (int i = 0; i < filePayload.length; i++) {
                filePayload[i] = (byte) (255 - (i % 251));
            }
            Path sourceFile = tempDir.resolve("upload-source.bin");
            Files.write(sourceFile, filePayload);

            CountDownLatch fileReceived = new CountDownLatch(1);
            AtomicReference<Path> receivedFilePath = new AtomicReference<>();
            AtomicReference<Throwable> handlerError = new AtomicReference<>();
            bob.registerByteStreamHandler("e2e-byte-file", (reader, identity) ->
                    reader.writeToFile(tempDir, null).whenComplete((path, error) -> {
                        if (error != null) {
                            handlerError.set(error);
                        } else {
                            receivedFilePath.set(path);
                        }
                        fileReceived.countDown();
                    }));

            ByteStreamInfo sentFileInfo = alice.localParticipant()
                    .sendFile(sourceFile, "e2e-byte-file")
                    .get(15, TimeUnit.SECONDS);
            assertThat(sentFileInfo.streamId()).isNotBlank();
            assertThat(sentFileInfo.name()).isEqualTo("upload-source.bin");
            assertThat(sentFileInfo.totalSize()).isEqualTo((long) filePayload.length);
            assertThat(fileReceived.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(handlerError.get()).isNull();
            assertThat(receivedFilePath.get()).isNotNull();
            assertThat(Files.readAllBytes(receivedFilePath.get())).isEqualTo(filePayload);

            // ----------------------------------------------------------
            // 3. Bidirectional RPC: success, custom error, 1400, interceptor
            // ----------------------------------------------------------
            bob.localParticipant().registerRpcMethodSync("echo",
                    data -> "echo:" + data.payload());
            bob.localParticipant().registerRpcMethodSync("fail", data -> {
                throw new RpcError(1888, "custom-error-message", "custom-error-data");
            });
            alice.localParticipant().registerRpcMethodSync("pong",
                    data -> "pong:" + data.payload());

            List<RpcCallInfo> observedCalls = new CopyOnWriteArrayList<>();
            alice.localParticipant().addRpcInterceptor((call, next) -> {
                observedCalls.add(call);
                if ("echo".equals(call.method())) {
                    return next.apply(new RpcCallInfo(
                            call.destinationIdentity(),
                            call.method(),
                            "intercepted:" + call.payload(),
                            call.responseTimeout()));
                }
                return next.apply(call);
            });

            String echoResult = alice.localParticipant()
                    .performRpc("bob", "echo", "hello", Duration.ofSeconds(15))
                    .get(15, TimeUnit.SECONDS);
            assertThat(echoResult).isEqualTo("echo:intercepted:hello");
            assertThat(observedCalls).anyMatch(call ->
                    "bob".equals(call.destinationIdentity())
                            && "echo".equals(call.method())
                            && "hello".equals(call.payload()));

            assertThatThrownBy(() -> alice.localParticipant()
                    .performRpc("bob", "fail", "input", Duration.ofSeconds(15))
                    .get(15, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOfSatisfying(RpcError.class, error -> {
                        assertThat(error.code()).isEqualTo(1888);
                        assertThat(error.message()).isEqualTo("custom-error-message");
                        assertThat(error.data()).isEqualTo("custom-error-data");
                    });

            assertThatThrownBy(() -> alice.localParticipant()
                    .performRpc("bob", "missing-method", "input", Duration.ofSeconds(15))
                    .get(15, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOfSatisfying(RpcError.class, error -> {
                        assertThat(error.code())
                                .isEqualTo(RpcError.ErrorCode.UNSUPPORTED_METHOD.code());
                    });

            String pongResult = bob.localParticipant()
                    .performRpc("alice", "pong", "ping", Duration.ofSeconds(15))
                    .get(15, TimeUnit.SECONDS);
            assertThat(pongResult).isEqualTo("pong:ping");

            // ----------------------------------------------------------
            // 4. Clean teardown
            // ----------------------------------------------------------
            alice.disconnect().get(20, TimeUnit.SECONDS);
            bob.disconnect().get(20, TimeUnit.SECONDS);
            awaitCondition("alice disconnected", () -> !alice.isConnected());
            awaitCondition("bob disconnected", () -> !bob.isConnected());
        } finally {
            closeQuietly(alice);
            closeQuietly(bob);
            deleteRecursively(tempDir);
            LiveKitRtc.shutdown();
            Thread.setDefaultUncaughtExceptionHandler(previousHandler);
        }
        assertThat(uncaught.get()).as("uncaught exceptions in live E2E").isNull();
    }

    private static void closeQuietly(Room room) {
        try {
            room.close();
        } catch (Throwable ignored) {
            // Best-effort cleanup.
        }
    }

    private static void deleteRecursively(Path dir) {
        if (dir == null) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            walk.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Throwable ignored) {
                    // Best-effort temp cleanup.
                }
            });
        } catch (Throwable ignored) {
            // Best-effort temp cleanup.
        }
    }

    private static void awaitCondition(String description, java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
    }

    private static boolean nativeLibraryAvailable() {
        String configured = System.getProperty("livekit.ffi.path");
        if (configured != null && !configured.isBlank()) {
            return true;
        }
        String env = System.getenv("LIVEKIT_LIB_PATH");
        if (env != null && !env.isBlank()) {
            return true;
        }
        String os = System.getProperty("os.name", "").toLowerCase();
        String arch = System.getProperty("os.arch", "").toLowerCase();
        String classifier;
        String library;
        if (os.contains("win")) {
            classifier = arch.contains("aarch64") ? "windows-aarch64" : "windows-x86_64";
            library = "livekit_ffi.dll";
        } else if (os.contains("mac") || os.contains("darwin")) {
            classifier = arch.contains("aarch64") || arch.contains("arm64")
                    ? "macos-arm64" : "macos-x86_64";
            library = "liblivekit_ffi.dylib";
        } else {
            classifier = arch.contains("aarch64") || arch.contains("arm64")
                    ? "linux-aarch64" : "linux-x86_64";
            library = "liblivekit_ffi.so";
        }
        String resource = "META-INF/livekit-ffi/" + classifier + "/" + library;
        return DataStreamAndRpcLiveServerIT.class.getClassLoader().getResource(resource) != null;
    }

    private static String propertyOrDefault(String key, String fallback) {
        String value = System.getProperty(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return null;
    }

    private static String token(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name) {
        Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
        String header = encoder.encodeToString(
                "{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        long now = Instant.now().getEpochSecond();
        String payloadJson = "{"
                + "\"iss\":\"" + jsonEscape(apiKey) + "\","
                + "\"sub\":\"" + jsonEscape(identity) + "\","
                + "\"name\":\"" + jsonEscape(name) + "\","
                + "\"nbf\":" + (now - 5) + ","
                + "\"exp\":" + (now + 3600) + ","
                + "\"video\":{"
                + "\"room\":\"" + jsonEscape(roomName) + "\","
                + "\"roomJoin\":true,"
                + "\"canPublish\":true,"
                + "\"canSubscribe\":true,"
                + "\"canPublishData\":true,"
                + "\"canUpdateOwnMetadata\":true"
                + "}}";
        String payload = encoder.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        String signingInput = header + "." + payload;
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(
                    apiSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] signature = mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
            return signingInput + "." + encoder.encodeToString(signature);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to sign LiveKit test token", e);
        }
    }

    private static String jsonEscape(String value) {
        return Objects.requireNonNull(value, "value")
                .replace("\\", "\\\\")
                .replace("\"", "\\\"");
    }
}
