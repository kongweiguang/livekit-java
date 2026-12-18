/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.RoomOptions;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.ByteStreamWriter;
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEOptions;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionType;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProvider;
import io.github.kongweiguang.livekit.rtc.e2ee.KeyProviderOptions;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.rpc.RpcError;
import io.github.kongweiguang.livekit.rtc.stats.RtcStats;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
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
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Compiled mirror of the README quickstart snippets. {@code ReadmeSnippetsCompileTest}
 * additionally compiles the fenced java blocks extracted from {@code README.md}.
 */
public final class ReadmeQuickstartExamples {

    private ReadmeQuickstartExamples() {
    }

    /**
     * Hero quickstart: connect, listen for participants, register an echo RPC
     * handler, send a chat message, and wait for Enter. Mirrors the README
     * Quickstart snippet; {@code url} and {@code token} are supplied by the
     * caller (LiveKit server WebSocket URL and access JWT).
     */
    public static void quickstart(String url, String token) throws Exception {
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
    }

    /**
     * Realtime audio recipe with a continuous sample counter across ticks and
     * a poll-first EOS drain loop. Mirrors the README Realtime Audio recipe.
     */
    public static void realtimeAudio(
            String url, String publisherToken, String subscriberToken) throws Exception {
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
                        Optional<AudioFrameEvent> event =
                                stream.pollFrame(Duration.ofMillis(100));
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
    }

    /**
     * Realtime video recipe with a poll-first EOS drain loop. Mirrors the
     * README Realtime Video recipe.
     */
    public static void realtimeVideo(
            String url, String publisherToken, String subscriberToken) throws Exception {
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
                        Optional<VideoFrameEvent> event =
                                stream.pollFrame(Duration.ofMillis(200));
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
    }

    /** Data packets recipe. Mirrors the README Data Packets snippet. */
    public static void dataPackets(Room room) throws Exception {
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
    }

    /** Text and byte streams recipe. Mirrors the README Text &amp; Byte Streams snippet. */
    public static void textAndByteStreams(Room room) throws Exception {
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
    }

    /** Bidirectional RPC recipe. Mirrors the README Bidirectional RPC snippet. */
    public static void rpc(Room room) throws Exception {
        room.localParticipant().registerRpcMethodSync("echo",
                data -> "echo:" + data.payload());
        room.localParticipant().registerRpcMethodSync("fail", data -> {
            throw new RpcError(1888, "custom-error-message", "custom-error-data");
        });

        room.localParticipant().addRpcInterceptor((call, next) -> next.apply(call));

        String reply = room.localParticipant()
                .performRpc("bob", "echo", "hello", Duration.ofSeconds(10))
                .get(10, TimeUnit.SECONDS);
    }

    /** E2EE and RTC stats recipe. Mirrors the README E2EE &amp; RTC Stats snippet. */
    public static void e2eeAndStats(Room room, String url, String token) throws Exception {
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
    }
}
