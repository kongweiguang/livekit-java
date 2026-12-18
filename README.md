<!-- @author kongweiguang -->

# livekit-java

[![CI](https://github.com/kongweiguang/livekit-java/actions/workflows/ci.yml/badge.svg)](https://github.com/kongweiguang/livekit-java/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.kongweiguang/livekit-rtc.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/io.github.kongweiguang/livekit-rtc)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![JDK](https://img.shields.io/badge/JDK-21%2B-blue.svg)](#requirements)
[![livekit-ffi](https://img.shields.io/badge/livekit--ffi-v0.18.0-blue.svg)](https://github.com/livekit/rust-sdks/releases/tag/livekit-ffi%2Fv0.18.0)

**Build LiveKit voice agents, realtime media pipelines, and interactive bots directly in Java.**

`livekit-java` is a **community-maintained** Java 21 realtime SDK built directly on LiveKit's official Rust `livekit-ffi` v0.18.0 via JNA — zero Python sidecar, no `--enable-preview`, minimal core deps (`jna`, `protobuf-java`, `slf4j-api`).

[Quickstart](#quickstart) · [Run the Voice Bot](#run-the-voice-bot) · [Feature Matrix](#feature-matrix) · [Recipes](#recipes) · [Architecture](#architecture) · [Building & Testing](#building--testing)

---

## Why livekit-java?

| Option | Best for |
| --- | --- |
| `server-sdk-kotlin` | Server APIs, room administration, token generation |
| `client-sdk-android` | Android mobile applications and device integration |
| Python/Node sidecar | Extra runtime process + IPC boundary when your backend is JVM |
| **`livekit-java`** | **Headless JVM participants publishing/consuming realtime audio, video, data streams, and RPC directly in-process** |

## Architecture

```mermaid
flowchart LR
    A["Java Application<br/>(Spring Boot · Bots · Agents)"] <--> B["livekit-rtc<br/>(Room · Audio · Video · Data · RPC)"]
    B <--> C["JNA + Protobuf"]
    C <--> D["Official Rust livekit-ffi<br/>(WebRTC)"]
    D <--> E["LiveKit Server"]
```

Public API lives under `io.github.kongweiguang.livekit.rtc` (`participant`, `track`, `audio`, `video`, `data`, `rpc`, `e2ee`, `stats`). All generated protobuf types, JNA bindings, the runtime state machine and handle ownership code live under `io.github.kongweiguang.livekit.rtc.internal.*` and never appear in public signatures.

<details>
<summary><strong>Runtime notes & native library resolution</strong></summary>

- **Isolated native bridge** — only `internal.ffi` imports `com.sun.jna`; the exact C ABI (`livekit_ffi_initialize`, `livekit_ffi_request`, `livekit_ffi_drop_handle`, `livekit_ffi_dispose`) is exposed behind `FfiTransport`.
- **Process-wide runtime** — `FfiRuntime` is a `NEW → RUNNING → CLOSING → CLOSED` state machine with a terminal `FAILED` state for native panics. Panics fail in-flight operations and invoke an optional handler; they never call `System.exit()`.
- **Deterministic callback lanes** — Rust callbacks only copy bytes and classify events. Control/room events run on one ordered dispatcher, media frames use bounded per-stream queues, and user listeners/continuations run on a separate application executor.
- **Safe ownership** — every `FfiOwnedHandle` is wrapped in a 4-state handle (`OWNED → CLOSED | CONSUMED | INVALIDATED`) with Cleaner fallback and borrow coordination. Closing a `Room` never disposes the process-wide runtime.

Native library resolution precedence:

1. JVM property `-Dlivekit.ffi.path=/absolute/path/to/livekit_ffi.dll` (or `.so` / `.dylib`)
2. Environment variable `LIVEKIT_LIB_PATH=/absolute/path/to/library`
3. Classpath resource from the `livekit-rtc-natives:<classifier>` JAR, extracted atomically to `${java.io.tmpdir}/livekit-ffi-cache/0.18.0/<classifier>/<sha256>/` with cross-JVM file locking

</details>

## Installation

### Maven

```xml
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-rtc</artifactId>
  <version>0.1.0</version>
</dependency>

<!-- Add exactly one platform classifier for your target OS/architecture. -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-rtc-natives</artifactId>
  <version>0.1.0</version>
  <scope>runtime</scope>
  <classifier>windows-x86_64</classifier>
</dependency>
```

### Gradle (Kotlin DSL)

```kotlin
dependencies {
    implementation("io.github.kongweiguang:livekit-rtc:0.1.0")
    runtimeOnly("io.github.kongweiguang:livekit-rtc-natives:0.1.0:windows-x86_64")
}
```

### Gradle (Groovy DSL)

```groovy
dependencies {
    implementation 'io.github.kongweiguang:livekit-rtc:0.1.0'
    runtimeOnly 'io.github.kongweiguang:livekit-rtc-natives:0.1.0:windows-x86_64'
}
```

Supported native classifiers:

| Platform | Classifier | Library resource |
| --- | --- | --- |
| Windows x64 | `windows-x86_64` | `META-INF/livekit-ffi/windows-x86_64/livekit_ffi.dll` |
| Linux x64 | `linux-x86_64` | `META-INF/livekit-ffi/linux-x86_64/liblivekit_ffi.so` |
| Linux arm64 | `linux-aarch64` | `META-INF/livekit-ffi/linux-aarch64/liblivekit_ffi.so` |
| macOS Apple Silicon | `macos-arm64` | `META-INF/livekit-ffi/macos-arm64/liblivekit_ffi.dylib` |
| macOS Intel | `macos-x86_64` | `META-INF/livekit-ffi/macos-x86_64/liblivekit_ffi.dylib` |

## Requirements

- **JDK 21+** — compiled with `--release 21`; no `--enable-preview` flags are required.
- **No Python sidecar** — the SDK talks to `livekit-ffi` directly through a small JNA bridge.
- **Runtime dependencies** — `net.java.dev.jna:jna`, `com.google.protobuf:protobuf-java` and `org.slf4j:slf4j-api`. Add your own SLF4J binding (for example `logback-classic`).

## Quickstart

Connect to a room, listen for participants, register an `echo` RPC handler, send a chat message, and wait for Enter. Set `url` to your LiveKit server WebSocket URL (e.g. `ws://localhost:7880`) and `token` to a LiveKit access JWT for your identity.

```java
import io.github.kongweiguang.livekit.rtc.Room;
import java.util.concurrent.TimeUnit;

try (Room room = new Room()) {
    room.onParticipantConnected(p ->
            System.out.println("Joined: " + p.identity()));
    room.connect(url, token).get(15, TimeUnit.SECONDS);
    room.localParticipant().registerRpcMethodSync("echo",
            data -> "echo:" + data.payload());
    room.localParticipant().sendText("hello from Java", "chat")
            .get(5, TimeUnit.SECONDS);
    System.out.println("Connected — press Enter to exit.");
    System.in.read();
}
```

> **Warning:** `LiveKitRtc.shutdown()` is **terminal for the process-wide singleton**. Call it only on application exit — never after an individual request or room session. Closing a `Room` does not shut down the runtime.

## Run the Voice Bot

`VoiceBotDemo` is a half-duplex, turn-based voice bot with echo as the default processor. It listens for remote speech, detects turns, and plays back a response.

```powershell
# Local dev server (mints a devkey/secret token automatically)
.\mvnw.cmd -pl livekit-rtc-examples exec:java -Dexec.args="--dev --room voice-demo"

# Against an existing deployment
$env:LIVEKIT_URL = "wss://example.livekit.cloud"
$env:LIVEKIT_TOKEN = "..."
.\mvnw.cmd -pl livekit-rtc-examples exec:java
```

```bash
# Local dev server
./mvnw -pl livekit-rtc-examples exec:java -Dexec.args="--dev --room voice-demo"

# Against an existing deployment
LIVEKIT_URL=wss://example.livekit.cloud LIVEKIT_TOKEN=... \
  ./mvnw -pl livekit-rtc-examples exec:java
```

**Flags & configuration:**

| Flag / Env | Description |
| --- | --- |
| `--dev` | Mint a `devkey`/`secret` token locally (default URL `ws://localhost:7880`) |
| `--room <name>` | Room name (default: `voice-demo`) |
| `--identity <id>` | Participant identity (default: `java-bot`) |
| `--verbose` | Show diagnostic failures and dropped-frame notices |
| `LIVEKIT_URL` + `LIVEKIT_TOKEN` | Use an existing LiveKit deployment (takes precedence over `--dev`) |
| `-Dlivekit.natives.classifier` | Override the native platform classifier (default: auto-detected) |
| `-Dlivekit.natives.jar` | Override the path to the classified natives JAR |

**Data flow:**

```
Remote mic → AudioStream → SpeechTurnDetector → TurnProcessor (echo default / pluggable STT→LLM→TTS) → AudioSource + bot.events + bot.status RPC
```

- **Topic `bot.events`** — text stream publishing turn events (e.g. `"Received 1.23s of speech from alice"`).
- **RPC `bot.status`** — sync RPC returning compact JSON: `{"state":"IDLE","activeSpeaker":"","completedTurns":0}`.
- **`TurnProcessor`** — a `@FunctionalInterface` receiving one bounded `Turn` (speaker identity, 48 kHz mono PCM audio with pre-roll and trailing silence, speech duration) and returning a `TurnResponse`. The default echoes the input; plug in your own STT→LLM→TTS pipeline via `VoiceBotDemo.run(url, token, room, identity, processor)`.

## Feature Matrix

| Capability | Highlights |
| --- | --- |
| **Room, Participants & Tracks** | `Room` public connection states (`DISCONNECTED`, `CONNECTED`, `RECONNECTING`, `UNKNOWN`), `LocalParticipant` / `RemoteParticipant`, track publications and subscriptions, metadata/name updates and lifecycle listeners. |
| **Realtime Audio** | 48 kHz PCM capture/playout with `AudioSource` and `AudioStream`, `LocalAudioTrack` / `RemoteAudioTrack`, `AudioFrame` WAV export, `AudioResampler`, `AudioMixer`, `AudioFilter`, `FrameProcessor` and native APM. |
| **Realtime Video** | RGBA/BGRA/I420 `VideoFrame` capture with `VideoSource`, `LocalVideoTrack` / `RemoteVideoTrack`, `VideoStream`, `EncodedVideoSource`, pixel-layout conversion and `AVSynchronizer`. |
| **Data Packets & Data Streams** | Reliable/lossy `DataPacket` messaging, one-shot and incremental `TextStreamWriter` / `ByteStreamWriter`, topic handlers and file streaming. |
| **Bidirectional RPC** | Sync and async RPC method handlers, outgoing interceptors, `RpcError` propagation and per-call timeouts. |
| **E2EE** | `E2EEOptions`, `KeyProvider` shared-key management, ratcheting and key export/import. |
| **DataTrack** | `LocalDataTrack` / `RemoteDataTrack` publishing, subscriptions and `DataTrackStream` frame consumption. |
| **APM & RTC Stats** | Native echo cancellation, noise suppression and gain control; session-wide and per-track `RtcStats` reports. |
| **Native Packaging** | Five independently classified `livekit-rtc-natives` JARs (Windows, Linux x64/arm64, macOS x64/arm64) with atomic classpath extraction. |

> **Note:** `Room` public connection states are `DISCONNECTED`, `CONNECTED`, `RECONNECTING`, `UNKNOWN`. The internal `FfiRuntime` lifecycle is separate: `NEW → RUNNING → CLOSING → CLOSED` with a terminal `FAILED` state.

## Recipes

Every `java` snippet below is mirrored in the compiled [`ReadmeQuickstartExamples.java`](livekit-rtc-examples/src/main/java/io/github/kongweiguang/livekit/rtc/examples/ReadmeQuickstartExamples.java) and compile-verified by `ReadmeSnippetsCompileTest`.

<details>
<summary><strong>Realtime Audio</strong></summary>

Push 48 kHz mono PCM from `AudioSource` + `LocalAudioTrack` and pull remote PCM through `AudioStream` concurrently (the publisher must stay connected while the subscriber listens), then combine and export a WAV.

```java
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

int sampleRate = 48_000;
int channels = 1;
CompletableFuture<Void> subscriberReady = new CompletableFuture<>();

CompletableFuture<Void> audioPublisher = CompletableFuture.runAsync(() -> {
    AudioSource source = new AudioSource(sampleRate, channels, 2_000);
    try (Room room = new Room()) {
        try {
            room.connect(url, publisherToken).get(15, TimeUnit.SECONDS);
            LocalAudioTrack track = LocalAudioTrack.createAudioTrack("mic", source);
            room.localParticipant().publishTrack(track).get(15, TimeUnit.SECONDS);
            subscriberReady.get(15, TimeUnit.SECONDS);

            short[] pcm = new short[960]; // 20 ms @ 48 kHz mono
            for (int tick = 0; tick < 100; tick++) {
                for (int i = 0; i < pcm.length; i++) {
                    int sampleIndex = tick * pcm.length + i;
                    pcm[i] = (short) Math.round(0.3 * Short.MAX_VALUE
                            * Math.sin(2.0 * Math.PI * 440.0 * sampleIndex / sampleRate));
                }
                source.captureFrame(AudioFrame.fromPcm16(pcm, sampleRate, channels))
                        .get(5, TimeUnit.SECONDS);
            }
            source.waitForPlayout().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    } finally {
        source.close();
    }
});

CompletableFuture<Void> audioSubscriber = CompletableFuture.runAsync(() -> {
    CompletableFuture<RemoteAudioTrack> subscribedTrack = new CompletableFuture<>();
    try (Room room = new Room()) {
        room.addListener(new RoomListener() {
            @Override
            public void onTrackSubscribed(
                    Room r, RemoteTrack remoteTrack,
                    RemoteTrackPublication publication, RemoteParticipant participant) {
                if (remoteTrack instanceof RemoteAudioTrack audioTrack) {
                    subscribedTrack.complete(audioTrack);
                }
            }
        });
        room.connect(url, subscriberToken).get(15, TimeUnit.SECONDS);
        RemoteAudioTrack audioTrack = subscribedTrack.get(15, TimeUnit.SECONDS);
        try (AudioStream stream = AudioStream.fromTrack(audioTrack,
                AudioStream.Options.builder()
                        .sampleRate(sampleRate)
                        .numChannels(channels)
                        .build())) {
            subscriberReady.complete(null);
            List<AudioFrame> frames = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (frames.size() < 100 && System.nanoTime() < deadline) {
                Optional<AudioFrameEvent> event = stream.pollFrame(Duration.ofMillis(100));
                if (event.isPresent()) {
                    frames.add(event.get().frame());
                    continue;
                }
                if (stream.isEnded()) {
                    break; // queue empty + terminal = fully drained
                }
            }
            if (frames.isEmpty()) {
                throw new IllegalStateException("Timed out waiting for audio frames");
            }
            AudioFrame combined = AudioFrame.combine(frames);
            try {
                combined.writeWav(Path.of("received.wav"));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    } catch (Exception e) {
        subscribedTrack.completeExceptionally(e);
        subscriberReady.completeExceptionally(e);
        throw new RuntimeException(e);
    }
});
CompletableFuture.allOf(audioPublisher, audioSubscriber).get(20, TimeUnit.SECONDS);
```

</details>

<details>
<summary><strong>Realtime Video</strong></summary>

Capture packed RGBA frames with `VideoSource` + `LocalVideoTrack` while the subscriber concurrently decodes remote frames with `VideoStream` and converts pixel layouts with `VideoFrame.convert(...)`:

```java
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import io.github.kongweiguang.livekit.rtc.track.VideoCodec;
import io.github.kongweiguang.livekit.rtc.video.VideoBufferType;
import io.github.kongweiguang.livekit.rtc.video.VideoFrame;
import io.github.kongweiguang.livekit.rtc.video.VideoFrameEvent;
import io.github.kongweiguang.livekit.rtc.video.VideoRotation;
import io.github.kongweiguang.livekit.rtc.video.VideoSource;
import io.github.kongweiguang.livekit.rtc.video.VideoStream;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

int width = 320;
int height = 240;
byte[] rgba = new byte[width * height * 4];
for (int i = 0; i < rgba.length; i += 4) {
    rgba[i + 1] = (byte) 255;
    rgba[i + 3] = (byte) 255;
}
VideoFrame frame = new VideoFrame(width, height, VideoBufferType.RGBA, rgba);

CompletableFuture<Void> videoReady = new CompletableFuture<>();

CompletableFuture<Void> videoPublisher = CompletableFuture.runAsync(() -> {
    try (VideoSource source = new VideoSource(width, height);
         Room room = new Room()) {
        try {
            room.connect(url, publisherToken).get(15, TimeUnit.SECONDS);
            LocalVideoTrack track = LocalVideoTrack.createVideoTrack("camera", source);
            room.localParticipant().publishTrack(track, TrackPublishOptions.builder()
                    .source(TrackSource.CAMERA)
                    .videoCodec(VideoCodec.VP8)
                    .simulcast(false)
                    .build()).get(15, TimeUnit.SECONDS);
            videoReady.get(15, TimeUnit.SECONDS);

            for (int i = 0; i < 20; i++) {
                source.captureFrame(frame, i * 100_000L, VideoRotation.ROTATION_0);
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
});

CompletableFuture<Void> videoSubscriber = CompletableFuture.runAsync(() -> {
    CompletableFuture<RemoteVideoTrack> subscribedTrack = new CompletableFuture<>();
    try (Room room = new Room()) {
        room.addListener(new RoomListener() {
            @Override
            public void onTrackSubscribed(
                    Room r, RemoteTrack remoteTrack,
                    RemoteTrackPublication publication, RemoteParticipant participant) {
                if (remoteTrack instanceof RemoteVideoTrack videoTrack) {
                    subscribedTrack.complete(videoTrack);
                }
            }
        });
        room.connect(url, subscriberToken).get(15, TimeUnit.SECONDS);
        RemoteVideoTrack videoTrack = subscribedTrack.get(15, TimeUnit.SECONDS);
        try (VideoStream stream = VideoStream.fromTrack(videoTrack,
                VideoStream.Options.builder()
                        .format(VideoBufferType.RGBA)
                        .build())) {
            videoReady.complete(null);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            int received = 0;
            while (received < 5 && System.nanoTime() < deadline) {
                Optional<VideoFrameEvent> event = stream.pollFrame(Duration.ofMillis(200));
                if (event.isPresent()) {
                    VideoFrame converted = event.get().frame()
                            .convert(VideoBufferType.BGRA, true);
                    System.out.println("Frame " + converted.width()
                            + "x" + converted.height() + " " + converted.type());
                    received++;
                    continue;
                }
                if (stream.isEnded()) {
                    break; // queue empty + terminal = fully drained
                }
            }
            if (received == 0) {
                throw new IllegalStateException("Timed out waiting for video frames");
            }
        }
    } catch (Exception e) {
        subscribedTrack.completeExceptionally(e);
        videoReady.completeExceptionally(e);
        throw new RuntimeException(e);
    }
});
CompletableFuture.allOf(videoPublisher, videoSubscriber).get(25, TimeUnit.SECONDS);
```

</details>

<details>
<summary><strong>Data Packets</strong></summary>

```java
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

room.onDataReceived(packet -> {
    System.out.println("Data on " + packet.topic() + ": "
            + new String(packet.data(), StandardCharsets.UTF_8));
});

room.localParticipant().publishData(
        "hello".getBytes(StandardCharsets.UTF_8),
        DataPublishOptions.builder()
                .kind(DataPacketKind.RELIABLE)
                .destinationIdentities(List.of("bob"))
                .topic("chat")
                .build())
        .get(5, TimeUnit.SECONDS);
```

</details>

<details>
<summary><strong>Text & Byte Streams</strong></summary>

```java
import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

room.registerTextStreamHandler("chat", (reader, identity) ->
        reader.readAll().thenAccept(text ->
                System.out.println(identity + " sent: " + text)));

room.registerByteStreamHandler("files", (reader, identity) ->
        reader.writeToFile(Path.of("/tmp/downloads"), null)
                .thenAccept(path -> System.out.println("Saved " + path)));

TextStreamInfo textInfo = room.localParticipant()
        .sendText("hello everyone", "chat").get(5, TimeUnit.SECONDS);
ByteStreamInfo fileInfo = room.localParticipant()
        .sendFile(Path.of("report.bin"), "files").get(5, TimeUnit.SECONDS);

TextStreamWriter textWriter = room.localParticipant()
        .streamText("chat").get(5, TimeUnit.SECONDS);
textWriter.write("chunk-1").get(5, TimeUnit.SECONDS);
textWriter.write("chunk-2").get(5, TimeUnit.SECONDS);
textWriter.closeAsync().get(5, TimeUnit.SECONDS);

ByteStreamWriter byteWriter = room.localParticipant()
        .streamBytes("report.bin", "files").get(5, TimeUnit.SECONDS);
byteWriter.write(new byte[] {1, 2, 3, 4}).get(5, TimeUnit.SECONDS);
byteWriter.closeAsync().get(5, TimeUnit.SECONDS);
```

</details>

<details>
<summary><strong>Bidirectional RPC</strong></summary>

```java
import io.github.kongweiguang.livekit.rtc.rpc.RpcError;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

room.localParticipant().registerRpcMethodSync("echo",
        data -> "echo:" + data.payload());
room.localParticipant().registerRpcMethodSync("fail", data -> {
    throw new RpcError(1888, "custom-error-message", "custom-error-data");
});

room.localParticipant().addRpcInterceptor((call, next) -> next.apply(call));

String reply = room.localParticipant()
        .performRpc("bob", "echo", "hello", Duration.ofSeconds(10))
        .get(10, TimeUnit.SECONDS);
```

</details>

<details>
<summary><strong>E2EE & RTC Stats</strong></summary>

```java
import io.github.kongweiguang.livekit.rtc.RoomOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProvider;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProviderOptions;
import io.github.kongweiguang.livekit.rtc.stats.RtcStats;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;

byte[] sharedKey = "0123456789abcdef0123456789abcdef"
        .getBytes(StandardCharsets.US_ASCII);
RoomOptions encrypted = RoomOptions.builder()
        .encryption(new E2EEOptions(
                EncryptionType.GCM,
                KeyProviderOptions.builder().sharedKey(sharedKey).build()))
        .build();

room.connect(url, token, encrypted).get(15, TimeUnit.SECONDS);

KeyProvider keys = room.e2eeManager().keyProvider();
keys.setSharedKey(sharedKey, 0);
byte[] exported = keys.exportSharedKey(0);
byte[] ratcheted = keys.ratchetSharedKey(0);

RtcStatsReport report = room.getRtcStats().get(5, TimeUnit.SECONDS);
List<RtcStats> publishers = report.publisherStats();
List<RtcStats> subscribers = report.subscriberStats();
```

</details>

## Runtime Lifecycle & Production Notes

- **Use try-with-resources** for `Room`, `AudioSource`, `VideoSource`, `AudioStream`, `VideoStream`, `LocalDataTrack`, `RemoteDataTrack`, `DataTrackStream`, stream readers and stream writers. `Room.close()` is idempotent, disconnects if needed, and releases every room/participant/publication/track handle without touching the process-wide runtime.
- **Process-wide shutdown** — `LiveKitRtc.shutdown()` is **terminal for the process-wide singleton**. Call it only on application exit, never after an individual request or room session. It is idempotent, safe if the runtime was never started, safe from any thread (teardown always runs on a dedicated lifecycle thread, never on a native callback thread), and also runs from a JVM shutdown hook.
- **Panic handling** — install `LiveKitRtc.setPanicHandler(error -> ...)` to observe native FFI panics. Panics enter terminal `FAILED`, fail pending operations, stop active streams, and isolate exceptions thrown by the handler. The default handler logs via SLF4J at `ERROR`. Passing `null` restores the default.
- **EOS draining** — `AudioStream.isEnded()` and `VideoStream.isEnded()` report terminal *signaling*, not drain completion. Buffered frames offered before EOS/failure remain queued. A correct drain loop **polls first**, and only breaks when the poll returns empty **and** `isEnded()` is true (see the Realtime Audio/Video recipes above for complete examples):

  ```
  while (true) {
      event = stream.pollFrame(timeout);
      if (event.isPresent()) { process(event.get()); continue; }
      if (stream.isEnded()) break; // queue empty + terminal = fully drained
      // otherwise: timeout, keep polling
  }
  ```
- **Threading** — room state transitions and listener callbacks are serialized per room on an application callback executor, never on the native Tokio callback thread or control dispatcher. Listener exceptions are isolated. Media frame callbacks are delivered in order; default stream capacities are finite (`AudioStream` 100 frames, `VideoStream` 30 frames, `DataTrackStream` 64 frames), native Rust sinks are bounded, per-stream pre-processing lanes evict old frames while never dropping EOS/terminal failures, and push-only `onFrame(...)` consumers do not accumulate frames in the pull queue.
- **Logging** — the core depends only on `slf4j-api`; add your preferred binding (for example `logback-classic` or `slf4j-simple`) in the application.

## Building & Testing

JDK 21 and the Maven Wrapper are all that is needed for offline unit tests:

```powershell
.\mvnw.cmd clean verify
```

```bash
./mvnw clean verify
```

Offline `verify` runs all unit tests and native single-process ITs that can load the native library; WSL `livekit-server --dev` E2E tests are gated on `-Dlivekit.url` (or `LIVEKIT_URL`) and skip cleanly when it is absent.

### FFI Native Library Download

```powershell
# Download, SHA-256 verify and cache the native library
.\scripts\download-ffi.ps1

# Also stage it into livekit-rtc-natives and build a platform-classified JAR
.\scripts\download-ffi.ps1 -Stage
.\mvnw.cmd package -DskipTests -Pnatives-windows-x86_64
```

```bash
./scripts/download-ffi.sh --platform linux-x86_64
./scripts/download-ffi.sh --platform linux-x86_64 --stage
./mvnw package -DskipTests -Pnatives-linux-x86_64
```

### WSL LiveKit E2E Tests

Start the dev server in WSL (`Ubuntu-22.04`), run the full verification with the FFI path and connection properties, and stop the server:

```powershell
.\scripts\start-wsl-livekit.ps1 -Action start

.\mvnw.cmd clean verify `
  "-Dlivekit.ffi.path=$PWD\.ffi-cache\0.18.0\windows-x86_64\livekit_ffi.dll" `
  "-Dlivekit.url=ws://localhost:7880" `
  "-Dlivekit.apiKey=devkey" `
  "-Dlivekit.apiSecret=secret"

.\scripts\start-wsl-livekit.ps1 -Action stop
```

Live ITs cover two-client room/data/E2EE flows, 440 Hz audio streaming, RGBA video streaming, data streams/RPC, plus the Phase 6 soak/reconnect stress test with `System.gc()` mid-stream and final live-handle/pending-operation zero auditing.

### Packaged Consumer Verification

Verify the packaged JARs in a fresh stock JDK 21 JVM with no `--enable-preview`, no `-Dlivekit.ffi.path` and no `LIVEKIT_LIB_PATH`:

```powershell
.\scripts\verify-packaged-consumer.ps1
```

The script stages the verified cached DLL into `livekit-rtc-natives/staging/windows-x86_64/`, packages the full reactor with `-Pnatives-windows-x86_64`, compiles the smoke consumer against the packaged JARs, launches a child JVM whose classpath contains only `livekit-rtc`, `livekit-rtc-natives-...-windows-x86_64.jar` and the runtime dependencies, and asserts that the native library was extracted from the classified JAR. It also verifies that the unclassified/sources/javadoc natives JARs contain zero native binaries and runs a multi-profile native packaging check covering all five classifiers. It always removes the staged `livekit-rtc-natives/staging` directory afterwards.

### Download All Targets

```bash
# Linux/macOS: download, SHA-256 verify and stage all five official targets in one command
./scripts/download-ffi.sh --all --stage
```

```powershell
# Windows PowerShell: download, SHA-256 verify and stage all five official targets
.\scripts\download-ffi.ps1 -All -Stage
```

## Continuous Integration & Release

- **CI** (`.github/workflows/ci.yml`) runs `mvn verify` with the pinned native `livekit-ffi` v0.18.0 library on Linux, Windows and macOS, including the native integration tests, plus the packaged-consumer smoke check on Linux and Windows.
- **Release** (`v*` tag push or manual `workflow_dispatch` dry-run) verifies that the tag matches the POM version, downloads and SHA-256-verifies all five native binaries, runs the Linux native tests, deploys signed artifacts to Maven Central with `-Possrh` and creates a GitHub Release after publishing succeeds.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution of the vendored LiveKit FFI protocol schemas and prebuilt `livekit-ffi` v0.18.0 native libraries from `livekit/rust-sdks` (Copyright LiveKit, Inc., Apache License 2.0).
