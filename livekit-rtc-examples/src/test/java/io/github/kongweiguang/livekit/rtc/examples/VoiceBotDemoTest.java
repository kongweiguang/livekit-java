/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class VoiceBotDemoTest {

    @Test
    void devModeUsesLocalDefaultsAndMintsToken() {
        VoiceBotDemo.DemoOptions options = VoiceBotDemo.DemoOptions.parse(
                new String[] {"--dev"}, Map.of());

        assertThat(options.url()).isEqualTo("ws://localhost:7880");
        assertThat(options.room()).isEqualTo("voice-demo");
        assertThat(options.identity()).isEqualTo("java-bot");
        assertThat(options.devMode()).isTrue();
        assertThat(options.token()).isNotBlank();
        assertThat(options.verbose()).isFalse();
        assertThat(options.help()).isFalse();
    }

    @Test
    void explicitRoomIdentityAndVerboseAreParsed() {
        VoiceBotDemo.DemoOptions options = VoiceBotDemo.DemoOptions.parse(
                new String[] {"--dev", "--room", "support", "--identity", "bot-7", "--verbose"},
                Map.of());

        assertThat(options.room()).isEqualTo("support");
        assertThat(options.identity()).isEqualTo("bot-7");
        assertThat(options.verbose()).isTrue();
    }

    @Test
    void realEnvironmentTokenTakesPrecedenceOverDevFlag() {
        VoiceBotDemo.DemoOptions options = VoiceBotDemo.DemoOptions.parse(
                new String[] {"--dev"},
                Map.of("LIVEKIT_URL", "wss://real.example", "LIVEKIT_TOKEN", "real-token"));

        assertThat(options.url()).isEqualTo("wss://real.example");
        assertThat(options.token()).isEqualTo("real-token");
        assertThat(options.devMode()).isFalse();
    }

    @Test
    void environmentUrlCanOverrideLocalDevUrl() {
        VoiceBotDemo.DemoOptions options = VoiceBotDemo.DemoOptions.parse(
                new String[] {"--dev"}, Map.of("LIVEKIT_URL", "ws://dev.example:7880"));

        assertThat(options.url()).isEqualTo("ws://dev.example:7880");
        assertThat(options.devMode()).isTrue();
    }

    @Test
    void missingOrPartialConnectionConfigurationIsRejected() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(new String[0], Map.of()))
                .withMessageContaining("LIVEKIT_URL and LIVEKIT_TOKEN");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(
                        new String[0], Map.of("LIVEKIT_URL", "ws://localhost:7880")))
                .withMessageContaining("--dev");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(
                        new String[] {"--dev"}, Map.of("LIVEKIT_TOKEN", "token")))
                .withMessageContaining("LIVEKIT_URL");
    }

    @Test
    void helpDoesNotRequireConnectionConfiguration() {
        VoiceBotDemo.DemoOptions options = VoiceBotDemo.DemoOptions.parse(
                new String[] {"--help"}, Map.of());

        assertThat(options.help()).isTrue();
        assertThat(options.token()).isNull();
    }

    @Test
    void invalidArgumentsAndBlankValuesAreRejected() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(
                        new String[] {"--unknown"}, Map.of()))
                .withMessageContaining("Unknown argument");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(
                        new String[] {"--dev", "--room"}, Map.of()))
                .withMessageContaining("Missing value");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(
                        new String[] {"--dev", "--room", " "}, Map.of()))
                .withMessageContaining("room must not be blank");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(
                        new String[] {"--dev", "--identity", ""}, Map.of()))
                .withMessageContaining("identity must not be blank");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.DemoOptions.parse(
                        new String[] {"--token", "secret"}, Map.of()))
                .withMessageContaining("Unknown argument");
    }

    @Test
    void optionsToStringNeverLeaksToken() {
        VoiceBotDemo.DemoOptions options = VoiceBotDemo.DemoOptions.parse(
                new String[0],
                Map.of("LIVEKIT_URL", "wss://real.example", "LIVEKIT_TOKEN", "super-secret"));

        assertThat(options.toString()).doesNotContain("super-secret").contains("<redacted>");
    }

    @Test
    void defaultProcessorEchoesTheCompleteTurn() throws Exception {
        AudioFrame audio = audio(48_000, 1, 960, 2_000);
        VoiceBotDemo.Turn turn = new VoiceBotDemo.Turn("alice", audio, Duration.ofMillis(20));

        VoiceBotDemo.TurnResponse response = VoiceBotDemo.echoProcessor().process(turn);

        assertThat(response.audio()).isSameAs(audio);
        assertThat(response.audio().pcm16()).isEqualTo(audio.pcm16());
    }

    @Test
    void processorMayReturnAnEmptyNoPlaybackResponse() throws Exception {
        VoiceBotDemo.TurnProcessor processor = turn -> new VoiceBotDemo.TurnResponse(
                AudioFrame.create(48_000, 1, 0));
        VoiceBotDemo.Turn turn = new VoiceBotDemo.Turn(
                "alice", audio(48_000, 1, 960, 2_000), Duration.ofMillis(20));

        assertThat(processor.process(turn).audio().samplesPerChannel()).isZero();
    }

    @Test
    void eventAndStatusFormattingAreCompactAndDeterministic() {
        VoiceBotDemo.Turn turn = new VoiceBotDemo.Turn(
                "alice", audio(48_000, 1, 960, 2_000), Duration.ofMillis(1_420));

        assertThat(VoiceBotDemo.eventText(turn)).isEqualTo("Received 1.42s of speech from alice");
        assertThat(VoiceBotDemo.statusJson(VoiceBotDemo.BotState.LISTENING, "ali\"ce\n", 2))
                .isEqualTo("{\"state\":\"LISTENING\",\"activeSpeaker\":\"ali\\\"ce\\n\","
                        + "\"completedTurns\":2}");
        assertThat(VoiceBotDemo.statusJson(VoiceBotDemo.BotState.CLOSED, "", 0))
                .isEqualTo("{\"state\":\"CLOSED\",\"activeSpeaker\":\"\",\"completedTurns\":0}");
    }

    @Test
    void embeddingEntryValidatesArgumentsBeforeNativeStartup() {
        VoiceBotDemo.TurnProcessor processor = turn -> new VoiceBotDemo.TurnResponse(turn.audio());
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.run(" ", "token", "room", "identity", processor))
                .withMessage("url must not be blank");
        assertThatNullPointerException()
                .isThrownBy(() -> VoiceBotDemo.run(
                        "ws://localhost:7880", "token", "room", "identity", null))
                .withMessage("processor");
    }

    @Test
    void processorInputAndStatusValidationFailEarly() {
        AudioFrame valid = audio(48_000, 1, 960, 1_000);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new VoiceBotDemo.Turn(" ", valid, Duration.ZERO))
                .withMessageContaining("speakerIdentity");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new VoiceBotDemo.Turn(
                        "alice", audio(44_100, 1, 960, 1_000), Duration.ZERO))
                .withMessageContaining("48 kHz mono");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new VoiceBotDemo.Turn(
                        "alice", valid, Duration.ofMillis(-1)))
                .withMessageContaining("speechDuration");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new VoiceBotDemo.TurnResponse(audio(48_000, 2, 960, 1_000)))
                .withMessageContaining("48 kHz mono");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VoiceBotDemo.statusJson(VoiceBotDemo.BotState.IDLE, "", -1))
                .withMessageContaining("completedTurns");
    }

    private static AudioFrame audio(int rate, int channels, int samplesPerChannel, int sample) {
        short[] pcm = new short[samplesPerChannel * channels];
        java.util.Arrays.fill(pcm, (short) sample);
        return AudioFrame.fromPcm16(pcm, rate, channels);
    }
}
