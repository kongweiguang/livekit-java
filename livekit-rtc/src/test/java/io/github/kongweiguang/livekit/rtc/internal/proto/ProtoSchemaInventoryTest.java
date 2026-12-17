/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.proto;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Guards the Phase 0 protocol baseline: manifest pins, vendored proto inventory,
 * localization options and generated Java message availability/round-tripping.
 *
 * <p>The generated package is intentionally checked at runtime so a protoc or
 * option drift cannot silently move classes out of the internal SDK package.
 */
class ProtoSchemaInventoryTest {

    private static final Set<String> EXPECTED_PROTOS = Set.of(
            "audio_frame.proto",
            "capture.proto",
            "data_stream.proto",
            "data_track.proto",
            "e2ee.proto",
            "ffi.proto",
            "handle.proto",
            "participant.proto",
            "room.proto",
            "rpc.proto",
            "stats.proto",
            "track.proto",
            "track_publication.proto",
            "video_frame.proto");

    @Test
    void manifestMatchesVendoredProtoInventory() throws IOException {
        Path manifestPath = locateManifest();
        Properties manifest = loadManifest(manifestPath);

        assertThat(manifest.getProperty("rust.sdks.commit"))
                .isEqualTo("505e01afc625ccc18dd49ed6542d7afb8e74c772");
        assertThat(manifest.getProperty("livekit.ffi.version")).isEqualTo("0.18.0");
        assertThat(manifest.getProperty("python.sdk.version")).isEqualTo("1.3.0");
        assertThat(manifest.getProperty("proto.java.package"))
                .isEqualTo("io.github.kongweiguang.livekit.rtc.internal.proto");

        String[] manifestFiles = manifest.getProperty("proto.files", "").split(",");
        Set<String> listed = Arrays.stream(manifestFiles)
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .collect(Collectors.toCollection(TreeSet::new));
        assertThat(listed).hasSize(14).isEqualTo(new TreeSet<>(EXPECTED_PROTOS));

        Path protoDir = manifestPath.getParent().resolve("livekit-rtc/src/main/proto");
        Set<String> actual;
        try (Stream<Path> files = Files.list(protoDir)) {
            actual = files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".proto"))
                    .map(path -> path.getFileName().toString())
                    .collect(Collectors.toCollection(TreeSet::new));
        }
        assertThat(actual).isEqualTo(listed);

        for (String protoName : listed) {
            Path protoFile = protoDir.resolve(protoName);
            assertThat(protoFile).isRegularFile().isNotEmptyFile();
            String content = Files.readString(protoFile, StandardCharsets.UTF_8);
            assertThat(content).as("protobuf wire package in %s", protoName).contains("package livekit.proto;");
            assertThat(content).as("internal Java package in %s", protoName)
                    .contains("option java_package = \"io.github.kongweiguang.livekit.rtc.internal.proto\";");
            assertThat(content).as("multiple Java files option in %s", protoName)
                    .contains("option java_multiple_files = true;");
            assertThat(content).as("outer classname option in %s", protoName)
                    .containsPattern("option java_outer_classname = \"[A-Za-z0-9]+Proto\";");
        }
    }

    @Test
    void generatedCoreMessagesLiveInInternalPackageAndRoundTrip() throws InvalidProtocolBufferException {
        assertThat(FfiRequest.class.getPackageName()).isEqualTo("io.github.kongweiguang.livekit.rtc.internal.proto");
        assertThat(FfiResponse.class.getPackageName()).isEqualTo("io.github.kongweiguang.livekit.rtc.internal.proto");
        assertThat(FfiEvent.class.getPackageName()).isEqualTo("io.github.kongweiguang.livekit.rtc.internal.proto");
        assertThat(ConnectRequest.class.getPackageName()).isEqualTo("io.github.kongweiguang.livekit.rtc.internal.proto");
        assertThat(CaptureAudioFrameRequest.class.getPackageName()).isEqualTo("io.github.kongweiguang.livekit.rtc.internal.proto");

        // Wire-level proto package must remain upstream-compatible.
        assertThat(FfiRequest.getDescriptor().getFile().getPackage()).isEqualTo("livekit.proto");
        assertThat(ConnectRequest.getDescriptor().getFile().getPackage()).isEqualTo("livekit.proto");

        FieldDescriptor connectAsyncId = ConnectRequest.getDescriptor().findFieldByName("request_async_id");
        assertThat(connectAsyncId).isNotNull();
        assertThat(connectAsyncId.getJavaType()).isEqualTo(FieldDescriptor.JavaType.LONG);
        FieldDescriptor captureAsyncId = CaptureAudioFrameRequest.getDescriptor().findFieldByName("request_async_id");
        assertThat(captureAsyncId).isNotNull();
        assertThat(captureAsyncId.getJavaType()).isEqualTo(FieldDescriptor.JavaType.LONG);

        ConnectRequest connect = ConnectRequest.newBuilder()
                .setUrl("ws://127.0.0.1:7880")
                .setToken("dev-token")
                .setOptions(RoomOptions.getDefaultInstance())
                .setRequestAsyncId(42L)
                .build();
        assertThat(connect.hasRequestAsyncId()).isTrue();
        assertThat(connect.getRequestAsyncId()).isEqualTo(42L);

        FfiRequest request = FfiRequest.newBuilder().setConnect(connect).build();
        FfiRequest parsedRequest = FfiRequest.parseFrom(request.toByteArray());
        assertThat(parsedRequest).isEqualTo(request);
        assertThat(parsedRequest.getConnect().getRequestAsyncId()).isEqualTo(42L);

        AudioFrameBufferInfo buffer = AudioFrameBufferInfo.newBuilder()
                .setDataPtr(0x1000L)
                .setNumChannels(1)
                .setSampleRate(48_000)
                .setSamplesPerChannel(480)
                .build();
        CaptureAudioFrameRequest capture = CaptureAudioFrameRequest.newBuilder()
                .setSourceHandle(7L)
                .setBuffer(buffer)
                .setRequestAsyncId(99L)
                .build();
        assertThat(capture.hasRequestAsyncId()).isTrue();
        assertThat(capture.getRequestAsyncId()).isEqualTo(99L);

        FfiRequest captureRequest = FfiRequest.newBuilder().setCaptureAudioFrame(capture).build();
        assertThat(FfiRequest.parseFrom(captureRequest.toByteArray())).isEqualTo(captureRequest);

        FfiResponse response = FfiResponse.newBuilder()
                .setConnect(ConnectResponse.newBuilder().setAsyncId(42L).build())
                .build();
        assertThat(FfiResponse.parseFrom(response.toByteArray())).isEqualTo(response);

        CaptureAudioFrameCallback callback = CaptureAudioFrameCallback.newBuilder()
                .setAsyncId(99L)
                .build();
        FfiEvent event = FfiEvent.newBuilder().setCaptureAudioFrame(callback).build();
        FfiEvent parsedEvent = FfiEvent.parseFrom(event.toByteArray());
        assertThat(parsedEvent).isEqualTo(event);
        assertThat(parsedEvent.getCaptureAudioFrame().getAsyncId()).isEqualTo(99L);
    }

    private static Path locateManifest() {
        Path current = Path.of("").toAbsolutePath();
        while (current != null) {
            Path candidate = current.resolve("ffi-manifest.properties");
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("ffi-manifest.properties not found from " + Path.of("").toAbsolutePath());
    }

    private static Properties loadManifest(Path path) throws IOException {
        Properties properties = new Properties();
        try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            properties.load(reader);
        }
        return properties;
    }
}
