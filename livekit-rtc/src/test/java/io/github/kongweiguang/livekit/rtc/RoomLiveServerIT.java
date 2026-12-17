/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * First live two-client WSL {@code livekit-server --dev} end-to-end test.
 *
 * <p>Runs under Failsafe only when both a native FFI library and
 * {@code -Dlivekit.url} (or {@code LIVEKIT_URL}) are available; otherwise the
 * test is skipped cleanly so offline {@code mvnw verify} stays green.
 */
@Timeout(90)
class RoomLiveServerIT {

    @Test
    void twoClientsExchangeDataAndMetadataOverLiveKitServer() throws Exception {
        String url = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(url != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        String roomName = "livekit-java-e2e-" + UUID.randomUUID();
        String aliceToken = token(apiKey, apiSecret, roomName, "alice", "Alice");
        String bobToken = token(apiKey, apiSecret, roomName, "bob", "Bob");

        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        Thread.UncaughtExceptionHandler previousHandler =
                Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((thread, error) ->
                uncaught.compareAndSet(null, error));

        Room[] rooms = new Room[2];
        try {
            final Room alice = new Room();
            rooms[0] = alice;
            final Room bob = new Room();
            rooms[1] = bob;

            CountDownLatch aliceConnected = new CountDownLatch(1);
            CountDownLatch bobConnected = new CountDownLatch(1);
            CountDownLatch aliceSeesBob = new CountDownLatch(1);
            List<String> aliceConnectedEvents = new CopyOnWriteArrayList<>();
            BlockingQueue<DataPacket> alicePackets = new LinkedBlockingQueue<>();
            BlockingQueue<DataPacket> bobPackets = new LinkedBlockingQueue<>();
            AtomicReference<String> bobMetadataOld = new AtomicReference<>();
            AtomicReference<String> bobMetadataNew = new AtomicReference<>();
            AtomicReference<String> bobNameOld = new AtomicReference<>();
            AtomicReference<String> bobNameNew = new AtomicReference<>();
            AtomicReference<Map<String, String>> bobChangedAttributes = new AtomicReference<>();
            CountDownLatch bobMetadataLatch = new CountDownLatch(1);
            CountDownLatch bobNameLatch = new CountDownLatch(1);
            CountDownLatch bobAttributesLatch = new CountDownLatch(1);

            alice.addListener(new RoomListener() {
                @Override
                public void onConnected(Room room) {
                    aliceConnected.countDown();
                }

                @Override
                public void onParticipantConnected(Room room, RemoteParticipant participant) {
                    aliceConnectedEvents.add(participant.identity());
                    if ("bob".equals(participant.identity())) {
                        aliceSeesBob.countDown();
                    }
                }

                @Override
                public void onDataReceived(Room room, DataPacket packet) {
                    alicePackets.add(packet);
                }
            });
            bob.addListener(new RoomListener() {
                @Override
                public void onConnected(Room room) {
                    bobConnected.countDown();
                }

                @Override
                public void onDataReceived(Room room, DataPacket packet) {
                    bobPackets.add(packet);
                }

                @Override
                public void onParticipantMetadataChanged(
                        Room room, Participant participant, String oldMetadata, String newMetadata) {
                    if ("alice".equals(participant.identity())
                            && "alice-bio".equals(newMetadata)) {
                        bobMetadataOld.set(oldMetadata);
                        bobMetadataNew.set(newMetadata);
                        bobMetadataLatch.countDown();
                    }
                }

                @Override
                public void onParticipantNameChanged(
                        Room room, Participant participant, String oldName, String newName) {
                    if ("alice".equals(participant.identity())
                            && "Alice Cooper".equals(newName)) {
                        bobNameOld.set(oldName);
                        bobNameNew.set(newName);
                        bobNameLatch.countDown();
                    }
                }

                @Override
                public void onParticipantAttributesChanged(
                        Room room, Participant participant, Map<String, String> changedAttributes) {
                    if ("alice".equals(participant.identity())
                            && changedAttributes.containsKey("role")) {
                        bobChangedAttributes.set(Map.copyOf(changedAttributes));
                        bobAttributesLatch.countDown();
                    }
                }
            });

            // Alice joins first.
            alice.connect(url, aliceToken).get(15, TimeUnit.SECONDS);
            assertThat(aliceConnected.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(alice.isConnected()).isTrue();
            String aliceRoomSid = alice.sid().get(10, TimeUnit.SECONDS);
            assertThat(aliceRoomSid).isNotBlank();

            // Bob joins second; both sides observe each other.
            bob.connect(url, bobToken).get(15, TimeUnit.SECONDS);
            assertThat(bobConnected.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(bob.isConnected()).isTrue();
            String bobRoomSid = bob.sid().get(10, TimeUnit.SECONDS);
            assertThat(bobRoomSid).isNotBlank().isEqualTo(aliceRoomSid);

            assertThat(aliceSeesBob.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(aliceConnectedEvents).contains("bob");
            awaitCondition("alice sees bob in remoteParticipants",
                    () -> alice.remoteParticipants().containsKey("bob"));
            awaitCondition("bob sees alice in remoteParticipants",
                    () -> bob.remoteParticipants().containsKey("alice"));
            assertThat(alice.name()).isEqualTo(roomName);
            assertThat(bob.name()).isEqualTo(roomName);

            // Bidirectional data: RELIABLE alice -> bob, LOSSY bob -> alice.
            byte[] alicePayload = "hello from alice".getBytes(StandardCharsets.UTF_8);
            alice.localParticipant().publishData(
                    alicePayload,
                    DataPublishOptions.builder()
                            .kind(DataPacketKind.RELIABLE)
                            .destinationIdentities(List.of("bob"))
                            .topic("chat")
                            .build()).get(15, TimeUnit.SECONDS);
            DataPacket receivedByBob = bobPackets.poll(15, TimeUnit.SECONDS);
            assertThat(receivedByBob).isNotNull();
            assertThat(receivedByBob.data()).isEqualTo(alicePayload);
            assertThat(receivedByBob.kind()).isEqualTo(DataPacketKind.RELIABLE);
            assertThat(receivedByBob.topic()).isEqualTo("chat");
            assertThat(receivedByBob.participant()).isNotNull();
            assertThat(receivedByBob.participant().identity()).isEqualTo("alice");

            byte[] bobPayload = "reply from bob".getBytes(StandardCharsets.UTF_8);
            bob.localParticipant().publishData(
                    bobPayload,
                    DataPublishOptions.builder()
                            .kind(DataPacketKind.LOSSY)
                            .destinationIdentities(List.of("alice"))
                            .topic("reply")
                            .build()).get(15, TimeUnit.SECONDS);
            DataPacket receivedByAlice = alicePackets.poll(15, TimeUnit.SECONDS);
            assertThat(receivedByAlice).isNotNull();
            assertThat(receivedByAlice.data()).isEqualTo(bobPayload);
            assertThat(receivedByAlice.kind()).isEqualTo(DataPacketKind.LOSSY);
            assertThat(receivedByAlice.topic()).isEqualTo("reply");
            assertThat(receivedByAlice.participant()).isNotNull();
            assertThat(receivedByAlice.participant().identity()).isEqualTo("bob");

            // Metadata, display name and attributes propagate alice -> bob.
            alice.localParticipant().setMetadata("alice-bio").get(15, TimeUnit.SECONDS);
            assertThat(bobMetadataLatch.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(bobMetadataNew.get()).isEqualTo("alice-bio");
            assertThat(bobMetadataOld.get()).isNotNull();

            alice.localParticipant().setName("Alice Cooper").get(15, TimeUnit.SECONDS);
            assertThat(bobNameLatch.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(bobNameNew.get()).isEqualTo("Alice Cooper");
            assertThat(bobNameOld.get()).isNotNull();

            alice.localParticipant()
                    .setAttributes(Map.of("role", "tester", "team", "e2e"))
                    .get(15, TimeUnit.SECONDS);
            assertThat(bobAttributesLatch.await(15, TimeUnit.SECONDS)).isTrue();
            assertThat(bobChangedAttributes.get()).containsEntry("role", "tester");
            awaitCondition("bob participant metadata updated",
                    () -> "alice-bio".equals(
                            bob.remoteParticipants().get("alice").metadata()));
            awaitCondition("bob participant name updated",
                    () -> "Alice Cooper".equals(
                            bob.remoteParticipants().get("alice").name()));
            awaitCondition("bob participant attributes updated",
                    () -> "tester".equals(
                            bob.remoteParticipants().get("alice").attributes().get("role")));

            // Graceful disconnect and close.
            alice.disconnect().get(15, TimeUnit.SECONDS);
            bob.disconnect().get(15, TimeUnit.SECONDS);
            awaitCondition("alice disconnected", () -> !alice.isConnected());
            awaitCondition("bob disconnected", () -> !bob.isConnected());
            alice.close();
            bob.close();
            assertThat(alice.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
            assertThat(bob.connectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        } finally {
            closeQuietly(rooms[0]);
            closeQuietly(rooms[1]);
            LiveKitRtc.shutdown();
            Thread.setDefaultUncaughtExceptionHandler(previousHandler);
        }
        assertThat(uncaught.get()).as("uncaught exceptions in live E2E").isNull();
    }

    private static void closeQuietly(Room room) {
        if (room == null) {
            return;
        }
        try {
            room.close();
        } catch (Throwable ignored) {
            // Best-effort cleanup in finally.
        }
    }

    private static void awaitCondition(String description, BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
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
        return RoomLiveServerIT.class.getClassLoader().getResource(resource) != null;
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
