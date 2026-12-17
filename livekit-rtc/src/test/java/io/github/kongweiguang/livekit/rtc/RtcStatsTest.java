/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.internal.proto.AudioPlayoutStats;
import io.github.kongweiguang.livekit.rtc.internal.proto.CertificateStats;
import io.github.kongweiguang.livekit.rtc.internal.proto.CodecStats;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetSessionStatsCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetSessionStatsRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetStatsCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetStatsRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.IceCandidateStats;
import io.github.kongweiguang.livekit.rtc.internal.proto.IceCandidateType;
import io.github.kongweiguang.livekit.rtc.internal.proto.PeerConnectionStats;
import io.github.kongweiguang.livekit.rtc.internal.proto.PrepareConnectionCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PrepareConnectionRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RtcStatsData;
import io.github.kongweiguang.livekit.rtc.internal.proto.StreamStats;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.stats.RtcStats;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsType;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.StreamState;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(25)
class RtcStatsTest {

    private static final long ROOM_HANDLE = 5500L;
    private static final long LOCAL_HANDLE = 5501L;

    private Phase5TestSupport.FakeFfiTransport fake;
    private FfiRuntime runtime;
    private Room room;

    @BeforeEach
    void setUp() {
        fake = new Phase5TestSupport.FakeFfiTransport();
        runtime = FfiRuntime.create(fake, FfiRuntime.Config.defaults());
        room = new Room(runtime);
    }

    @AfterEach
    void tearDown() {
        if (room != null) {
            room.close();
        }
        if (runtime != null) {
            runtime.shutdown();
        }
        assertThat(fake.unexpectedDrops).isEmpty();
    }

    @Test
    void roomGetRtcStatsMapsAllVariantsIntoImmutableValues() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        CompletableFuture<RtcStatsReport> future = room.getRtcStats();
        GetSessionStatsRequest request = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.GET_SESSION_STATS)
                .getGetSessionStats();
        assertThat(request.getRoomHandle()).isEqualTo(ROOM_HANDLE);
        assertThat(request.getRequestAsyncId()).isPositive();

        io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats codec =
                io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats.newBuilder()
                        .setCodec(io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats.Codec
                                .newBuilder()
                                .setRtc(rtcData("codec-1", 111L))
                                .setCodec(CodecStats.newBuilder()
                                        .setPayloadType(111)
                                        .setTransportId("t-1")
                                        .setMimeType("audio/opus")
                                        .setClockRate(48_000)
                                        .setChannels(2)
                                        .setSdpFmtpLine("minptime=10")
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial();
        io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats localCandidate =
                io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats.newBuilder()
                        .setLocalCandidate(io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats
                                .LocalCandidate.newBuilder()
                                .setRtc(rtcData("cand-1", 222L))
                                .setCandidate(IceCandidateStats.newBuilder()
                                        .setTransportId("t-1")
                                        .setAddress("192.168.1.10")
                                        .setPort(50000)
                                        .setProtocol("udp")
                                        .setCandidateType(IceCandidateType.HOST)
                                        .setPriority(2122260223)
                                        .setUrl("")
                                        .setFoundation("123")
                                        .setRelatedAddress("")
                                        .setRelatedPort(0)
                                        .setUsernameFragment("ufrag")
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial();
        io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats peerConnection =
                io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats.newBuilder()
                        .setPeerConnection(
                                io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats
                                        .PeerConnection.newBuilder()
                                        .setRtc(rtcData("pc-1", 333L))
                                        .setPc(PeerConnectionStats.newBuilder()
                                                .setDataChannelsOpened(2)
                                                .setDataChannelsClosed(1)
                                                .buildPartial())
                                        .buildPartial())
                        .buildPartial();
        io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats mediaPlayout =
                io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats.newBuilder()
                        .setMediaPlayout(io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats
                                .MediaPlayout.newBuilder()
                                .setRtc(rtcData("playout-1", 444L))
                                .setAudioPlayout(AudioPlayoutStats.newBuilder()
                                        .setKind("audio")
                                        .setSynthesizedSamplesDuration(1.5)
                                        .setSynthesizedSamplesEvents(2)
                                        .setTotalSamplesDuration(3.5)
                                        .setTotalPlayoutDelay(4.5)
                                        .setTotalSamplesCount(5L)
                                        .buildPartial())
                                .buildPartial())
                        .buildPartial();

        GetSessionStatsCallback.Result result = GetSessionStatsCallback.Result.newBuilder()
                .addPublisherStats(codec)
                .addSubscriberStats(localCandidate)
                .addSubscriberStats(peerConnection)
                .addSubscriberStats(mediaPlayout)
                .buildPartial();
        fake.emit(FfiEvent.newBuilder()
                .setGetSessionStats(GetSessionStatsCallback.newBuilder()
                        .setAsyncId(request.getRequestAsyncId())
                        .setResult(result)
                        .buildPartial())
                .buildPartial());

        RtcStatsReport report = future.get(5, TimeUnit.SECONDS);
        assertThat(report.publisherStats()).hasSize(1);
        assertThat(report.subscriberStats()).hasSize(3);

        RtcStats codecStats = report.publisherStats().get(0);
        assertThat(codecStats.id()).isEqualTo("codec-1");
        assertThat(codecStats.timestampUs()).isEqualTo(111L);
        assertThat(codecStats.type()).isEqualTo(RtcStatsType.CODEC);
        assertThat(codecStats.values()).containsKey("rtc").containsKey("codec");
        @SuppressWarnings("unchecked")
        Map<String, Object> rtcValues =
                (Map<String, Object>) codecStats.values().get("rtc");
        assertThat(rtcValues).containsEntry("id", "codec-1").containsEntry("timestamp", 111L);
        @SuppressWarnings("unchecked")
        Map<String, Object> codecValues =
                (Map<String, Object>) codecStats.values().get("codec");
        assertThat(codecValues)
                .containsEntry("payload_type", 111)
                .containsEntry("mime_type", "audio/opus")
                .containsEntry("clock_rate", 48_000)
                .containsEntry("channels", 2)
                .containsEntry("sdp_fmtp_line", "minptime=10");
        assertThat(codecValues.get("clock_rate")).isInstanceOf(Integer.class);

        RtcStats candidateStats = report.subscriberStats().get(0);
        assertThat(candidateStats.type()).isEqualTo(RtcStatsType.LOCAL_CANDIDATE);
        assertThat(candidateStats.id()).isEqualTo("cand-1");
        assertThat(candidateStats.timestampUs()).isEqualTo(222L);
        @SuppressWarnings("unchecked")
        Map<String, Object> candidateValues =
                (Map<String, Object>) candidateStats.values().get("candidate");
        assertThat(candidateValues)
                .containsEntry("address", "192.168.1.10")
                .containsEntry("port", 50000)
                .containsEntry("candidate_type", "HOST")
                .containsEntry("priority", 2122260223);

        RtcStats pcStats = report.subscriberStats().get(1);
        assertThat(pcStats.type()).isEqualTo(RtcStatsType.PEER_CONNECTION);
        @SuppressWarnings("unchecked")
        Map<String, Object> pcValues = (Map<String, Object>) pcStats.values().get("pc");
        assertThat(pcValues)
                .containsEntry("data_channels_opened", 2)
                .containsEntry("data_channels_closed", 1);

        RtcStats playoutStats = report.subscriberStats().get(2);
        assertThat(playoutStats.type()).isEqualTo(RtcStatsType.MEDIA_PLAYOUT);
        @SuppressWarnings("unchecked")
        Map<String, Object> playoutValues =
                (Map<String, Object>) playoutStats.values().get("audio_playout");
        assertThat(playoutValues)
                .containsEntry("kind", "audio")
                .containsEntry("synthesized_samples_duration", 1.5)
                .containsEntry("total_samples_count", 5L);

        // Defensive immutability of top-level and nested maps and report lists.
        assertThatThrownBy(() -> report.publisherStats().get(0).values().put("x", 1))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> codecValues.put("x", 1))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> report.publisherStats().add(codecStats))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void trackGetStatsMapsVariantsAndPropagatesErrors() throws Exception {
        room = Phase5TestSupport.connectRoom(fake, runtime, ROOM_HANDLE, LOCAL_HANDLE);
        long trackHandle = 5510L;
        fake.trackHandle(trackHandle);
        LocalAudioTrack track = new LocalAudioTrack(
                room,
                new TrackSnapshot("track-sid", "mic", TrackKind.AUDIO, StreamState.ACTIVE, false),
                trackHandle);
        try {
            CompletableFuture<List<RtcStats>> future = track.getStats();
            GetStatsRequest request = Phase5TestSupport
                    .lastRequest(fake, FfiRequest.MessageCase.GET_STATS)
                    .getGetStats();
            assertThat(request.getTrackHandle()).isEqualTo(trackHandle);
            assertThat(request.getRequestAsyncId()).isPositive();

            io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats certificate =
                    io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats.newBuilder()
                            .setCertificate(
                                    io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats
                                            .Certificate.newBuilder()
                                            .setRtc(rtcData("cert-1", 999L))
                                            .setCertificate(CertificateStats.newBuilder()
                                                    .setFingerprint("AB:CD")
                                                    .setFingerprintAlgorithm("sha-256")
                                                    .setBase64Certificate("ZGF0YQ==")
                                                    .setIssuerCertificateId("issuer-1")
                                                    .buildPartial())
                                            .buildPartial())
                            .buildPartial();
            io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats stream =
                    io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats.newBuilder()
                            .setStream(io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats
                                    .Stream.newBuilder()
                                    .setRtc(rtcData("stream-1", 1000L))
                                    .setStream(StreamStats.newBuilder()
                                            .setId("stream-1")
                                            .setStreamIdentifier("ident-1")
                                            .buildPartial())
                                    .buildPartial())
                            .buildPartial();
            fake.emit(FfiEvent.newBuilder()
                    .setGetStats(GetStatsCallback.newBuilder()
                            .setAsyncId(request.getRequestAsyncId())
                            .addStats(certificate)
                            .addStats(stream)
                            .buildPartial())
                    .buildPartial());
            List<RtcStats> stats = future.get(5, TimeUnit.SECONDS);
            assertThat(stats).hasSize(2);
            RtcStats mapped = stats.get(0);
            assertThat(mapped.type()).isEqualTo(RtcStatsType.CERTIFICATE);
            assertThat(mapped.id()).isEqualTo("cert-1");
            assertThat(mapped.timestampUs()).isEqualTo(999L);
            @SuppressWarnings("unchecked")
            Map<String, Object> certValues =
                    (Map<String, Object>) mapped.values().get("certificate");
            assertThat(certValues)
                    .containsEntry("fingerprint", "AB:CD")
                    .containsEntry("fingerprint_algorithm", "sha-256")
                    .containsEntry("issuer_certificate_id", "issuer-1");
            assertThat(stats.get(1).type()).isEqualTo(RtcStatsType.UNKNOWN);
            assertThat(stats.get(1).values()).containsKey("stream");

            CompletableFuture<List<RtcStats>> failedFuture = track.getStats();
            GetStatsRequest failedRequest = Phase5TestSupport
                    .lastRequest(fake, FfiRequest.MessageCase.GET_STATS)
                    .getGetStats();
            fake.emit(FfiEvent.newBuilder()
                    .setGetStats(GetStatsCallback.newBuilder()
                            .setAsyncId(failedRequest.getRequestAsyncId())
                            .setError("stats-failed")
                            .buildPartial())
                    .buildPartial());
            assertThatThrownBy(() -> failedFuture.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(LiveKitException.class)
                    .cause()
                    .hasMessageContaining("stats-failed");
        } finally {
            track.closeNativeHandle();
        }
    }

    @Test
    void prepareConnectionSendsRequestAndCompletesOnCallback() throws Exception {
        CompletableFuture<Void> future =
                room.prepareConnection("ws://localhost:7880", "token-abc");
        PrepareConnectionRequest request = Phase5TestSupport
                .lastRequest(fake, FfiRequest.MessageCase.PREPARE_CONNECTION)
                .getPrepareConnection();
        assertThat(request.getUrl()).isEqualTo("ws://localhost:7880");
        assertThat(request.getToken()).isEqualTo("token-abc");
        assertThat(request.getRequestAsyncId()).isPositive();
        fake.emit(FfiEvent.newBuilder()
                .setPrepareConnection(PrepareConnectionCallback.newBuilder()
                        .setAsyncId(request.getRequestAsyncId())
                        .buildPartial())
                .buildPartial());
        future.get(5, TimeUnit.SECONDS);
    }

    private static RtcStatsData rtcData(String id, long timestamp) {
        return RtcStatsData.newBuilder()
                .setId(id)
                .setTimestamp(timestamp)
                .buildPartial();
    }
}
