/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class SpeechTurnDetectorTest {

    private static final double THRESHOLD = 1_000.0;
    private static final int SPEECH = 2_000;

    @Test
    void silenceOnlyNeverStartsOrEmitsATurn() {
        SpeechTurnDetector detector = new SpeechTurnDetector(THRESHOLD);

        for (int i = 0; i < 200; i++) {
            SpeechTurnDetector.Detection detection = detector.accept(frame(0));
            assertThat(detection.speechStarted()).isFalse();
            assertThat(detection.completedTurn()).isEmpty();
        }
    }

    @Test
    void speechPlusTrailingSilenceEmitsExactlyOneTurn() {
        SpeechTurnDetector detector = new SpeechTurnDetector(
                THRESHOLD, Duration.ZERO, Duration.ofMillis(100), Duration.ofSeconds(10));

        SpeechTurnDetector.Detection started = detector.accept(frame(SPEECH));
        assertThat(started.speechStarted()).isTrue();
        assertThat(started.completedTurn()).isEmpty();
        for (int i = 0; i < 4; i++) {
            assertThat(detector.accept(frame(0)).completedTurn()).isEmpty();
        }

        SpeechTurnDetector.Detection completed = detector.accept(frame(0));
        assertThat(completed.speechStarted()).isFalse();
        assertThat(completed.completedTurn()).isPresent();
        SpeechTurnDetector.SpeechTurn turn = completed.completedTurn().orElseThrow();
        assertThat(turn.audio().duration()).isEqualTo(Duration.ofMillis(120));
        assertThat(turn.speechDuration()).isEqualTo(Duration.ofMillis(20));
        assertThat(detector.accept(frame(0)).completedTurn()).isEmpty();
    }

    @Test
    void preRollIsBoundedAndIncludedBeforeSpeech() {
        SpeechTurnDetector detector = new SpeechTurnDetector(THRESHOLD);
        for (int i = 0; i < 20; i++) {
            detector.accept(frame(0));
        }
        detector.accept(frame(SPEECH));
        SpeechTurnDetector.Detection completed = null;
        for (int i = 0; i < 25; i++) {
            completed = detector.accept(frame(0));
        }

        assertThat(completed).isNotNull();
        assertThat(completed.completedTurn()).isPresent();
        SpeechTurnDetector.SpeechTurn turn = completed.completedTurn().orElseThrow();
        // Only the latest 200 ms pre-roll is retained, not all 400 ms fed above.
        assertThat(turn.audio().duration()).isEqualTo(Duration.ofMillis(720));
        assertThat(turn.speechDuration()).isEqualTo(Duration.ofMillis(20));
        short[] pcm = turn.audio().pcm16();
        assertThat(pcm[0]).isZero();
        assertThat(pcm[10 * SpeechTurnDetector.FRAME_SAMPLES]).isEqualTo((short) SPEECH);
        assertThat(pcm[pcm.length - 1]).isZero();
    }

    @Test
    void internalSilenceCountsTowardSpeechButTrailingSilenceDoesNot() {
        SpeechTurnDetector detector = new SpeechTurnDetector(
                THRESHOLD, Duration.ZERO, Duration.ofMillis(100), Duration.ofSeconds(10));
        detector.accept(frame(SPEECH));
        detector.accept(frame(0));
        detector.accept(frame(SPEECH));
        SpeechTurnDetector.Detection completed = null;
        for (int i = 0; i < 5; i++) {
            completed = detector.accept(frame(0));
        }

        SpeechTurnDetector.SpeechTurn turn = completed.completedTurn().orElseThrow();
        assertThat(turn.speechDuration()).isEqualTo(Duration.ofMillis(60));
        assertThat(turn.audio().duration()).isEqualTo(Duration.ofMillis(160));
    }

    @Test
    void maxTurnCapIncludesPreRollAndEmitsWithoutWaitingForTrailingSilence() {
        SpeechTurnDetector detector = new SpeechTurnDetector(
                THRESHOLD, Duration.ofMillis(200), Duration.ofMillis(500), Duration.ofSeconds(1));
        for (int i = 0; i < 10; i++) {
            detector.accept(frame(0));
        }

        SpeechTurnDetector.Detection completed = null;
        for (int i = 0; i < 40; i++) {
            completed = detector.accept(frame(SPEECH));
        }
        assertThat(completed.completedTurn()).isPresent();
        SpeechTurnDetector.SpeechTurn turn = completed.completedTurn().orElseThrow();
        assertThat(turn.audio().duration()).isEqualTo(Duration.ofSeconds(1));
        assertThat(turn.speechDuration()).isEqualTo(Duration.ofMillis(800));
    }

    @Test
    void repeatedTurnsAndLongSpeechStayBounded() {
        SpeechTurnDetector detector = new SpeechTurnDetector(
                THRESHOLD, Duration.ofMillis(200), Duration.ofMillis(500), Duration.ofSeconds(1));
        int completedTurns = 0;
        for (int i = 0; i < 10; i++) {
            detector.accept(frame(0));
        }
        for (int i = 0; i < 2_000; i++) {
            SpeechTurnDetector.Detection detection = detector.accept(frame(SPEECH));
            if (detection.completedTurn().isPresent()) {
                completedTurns++;
                assertThat(detection.completedTurn().orElseThrow().audio().duration())
                        .isLessThanOrEqualTo(Duration.ofSeconds(1));
            }
        }
        // The first turn spends ten frames on pre-roll; later turns use all 50.
        assertThat(completedTurns).isEqualTo(40);
    }

    @Test
    void separateTurnsCanBeEmittedRepeatedly() {
        SpeechTurnDetector detector = new SpeechTurnDetector(
                THRESHOLD, Duration.ZERO, Duration.ofMillis(40), Duration.ofSeconds(10));
        int completedTurns = 0;
        for (int turn = 0; turn < 3; turn++) {
            detector.accept(frame(SPEECH));
            detector.accept(frame(0));
            SpeechTurnDetector.Detection completed = detector.accept(frame(0));
            assertThat(completed.completedTurn()).isPresent();
            assertThat(completed.completedTurn().orElseThrow().speechDuration())
                    .isEqualTo(Duration.ofMillis(20));
            completedTurns++;
        }
        assertThat(completedTurns).isEqualTo(3);
    }

    @Test
    void thresholdIsConfigurableAndUsesRms() {
        SpeechTurnDetector detector = new SpeechTurnDetector(
                1_500.0, Duration.ZERO, Duration.ofMillis(20), Duration.ofSeconds(1));
        assertThat(detector.accept(frame(1_000)).speechStarted()).isFalse();
        assertThat(detector.accept(frame(-2_000)).speechStarted()).isTrue();
        assertThat(detector.accept(frame(0)).completedTurn()).isPresent();
    }

    @Test
    void resetDropsPartialTurnAndPreRoll() {
        SpeechTurnDetector detector = new SpeechTurnDetector(THRESHOLD);
        detector.accept(frame(0));
        detector.accept(frame(SPEECH));
        detector.reset();
        detector.accept(frame(SPEECH));
        SpeechTurnDetector.Detection completed = null;
        for (int i = 0; i < 25; i++) {
            completed = detector.accept(frame(0));
        }

        // No pre-roll survives reset: one speech frame plus 500 ms trailing.
        assertThat(completed.completedTurn().orElseThrow().audio().duration())
                .isEqualTo(Duration.ofMillis(520));
    }

    @Test
    void invalidConfigurationAndFrameGeometryAreRejected() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new SpeechTurnDetector(0.0))
                .withMessageContaining("rmsThreshold");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new SpeechTurnDetector(
                        THRESHOLD, Duration.ofSeconds(2), Duration.ofMillis(500), Duration.ofSeconds(1)))
                .withMessageContaining("maxTurn");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new SpeechTurnDetector(
                        THRESHOLD, Duration.ZERO, Duration.ZERO, Duration.ofSeconds(1)))
                .withMessageContaining("trailingSilence");

        SpeechTurnDetector detector = new SpeechTurnDetector(THRESHOLD);
        AudioFrame wrongSize = AudioFrame.fromPcm16(new short[10], 48_000, 1);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> detector.accept(wrongSize))
                .withMessageContaining("20 ms");
    }

    private static AudioFrame frame(int sample) {
        short[] pcm = new short[SpeechTurnDetector.FRAME_SAMPLES];
        Arrays.fill(pcm, (short) sample);
        return AudioFrame.fromPcm16(pcm, SpeechTurnDetector.SAMPLE_RATE, 1);
    }
}
