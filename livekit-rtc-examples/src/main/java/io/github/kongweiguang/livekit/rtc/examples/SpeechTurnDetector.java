/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Bounded energy-based turn detection for 48 kHz mono, 20 ms PCM frames. */
final class SpeechTurnDetector {

    static final int SAMPLE_RATE = 48_000;
    static final int FRAME_SAMPLES = 960;
    private static final long FRAME_NANOS = 20_000_000L;

    private final double rmsThreshold;
    private final int preRollFrames;
    private final int trailingSilenceFrames;
    private final int maxTurnFrames;
    private final ArrayDeque<AudioFrame> preRoll = new ArrayDeque<>();
    private final List<AudioFrame> turnFrames = new ArrayList<>();

    private boolean speaking;
    private int silentFrames;
    private Duration speechDuration = Duration.ZERO;

    SpeechTurnDetector(double rmsThreshold) {
        this(rmsThreshold, Duration.ofMillis(200), Duration.ofMillis(500), Duration.ofSeconds(10));
    }

    SpeechTurnDetector(
            double rmsThreshold,
            Duration preRoll,
            Duration trailingSilence,
            Duration maxTurn) {
        if (!Double.isFinite(rmsThreshold) || rmsThreshold <= 0.0) {
            throw new IllegalArgumentException("rmsThreshold must be a positive finite number");
        }
        this.rmsThreshold = rmsThreshold;
        this.preRollFrames = durationToFrames(preRoll, "preRoll", true);
        this.trailingSilenceFrames = durationToFrames(trailingSilence, "trailingSilence", false);
        this.maxTurnFrames = durationToFrames(maxTurn, "maxTurn", false);
        // A turn must be able to contain its pre-roll and at least one speech frame.
        if (maxTurnFrames <= preRollFrames) {
            throw new IllegalArgumentException("maxTurn must exceed preRoll by at least one frame");
        }
    }

    /**
     * Consumes one frame and reports start/completion separately so the UI can
     * react immediately without waiting for trailing silence. Returned audio
     * includes pre-roll and trailing silence; speechDuration excludes both.
     */
    Detection accept(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        validateFrame(frame);
        boolean speech = rms(frame) >= rmsThreshold;
        boolean started = false;

        if (!speaking && speech) {
            speaking = true;
            started = true;
            turnFrames.addAll(preRoll);
            preRoll.clear();
            speechDuration = Duration.ZERO;
            silentFrames = 0;
        }

        if (!speaking) {
            retainPreRoll(frame);
            return new Detection(false, Optional.empty());
        }

        turnFrames.add(frame);
        if (speech) {
            // Silence between speech bursts belongs to the turn, but trailing
            // silence does not inflate the reported speech duration.
            if (silentFrames > 0) {
                speechDuration = speechDuration.plus(
                        frame.duration().multipliedBy(silentFrames));
            }
            speechDuration = speechDuration.plus(frame.duration());
            silentFrames = 0;
        } else {
            silentFrames++;
        }

        if (turnFrames.size() >= maxTurnFrames || silentFrames >= trailingSilenceFrames) {
            SpeechTurn completed = emitTurn();
            return new Detection(started, Optional.of(completed));
        }
        return new Detection(started, Optional.empty());
    }

    /** Clears partial audio at track changes and after half-duplex playback. */
    void reset() {
        preRoll.clear();
        turnFrames.clear();
        speaking = false;
        silentFrames = 0;
        speechDuration = Duration.ZERO;
    }

    private SpeechTurn emitTurn() {
        AudioFrame audio = AudioFrame.combine(turnFrames);
        SpeechTurn turn = new SpeechTurn(audio, speechDuration);
        reset();
        return turn;
    }

    /** Keeps only the configured pre-roll window while no turn is active. */
    private void retainPreRoll(AudioFrame frame) {
        if (preRollFrames == 0) {
            return;
        }
        preRoll.addLast(frame);
        if (preRoll.size() > preRollFrames) {
            preRoll.removeFirst();
        }
    }

    private static double rms(AudioFrame frame) {
        short[] samples = frame.pcm16();
        double squareSum = 0.0;
        for (short sample : samples) {
            squareSum += (double) sample * sample;
        }
        return Math.sqrt(squareSum / samples.length);
    }

    private static void validateFrame(AudioFrame frame) {
        if (frame.sampleRate() != SAMPLE_RATE
                || frame.numChannels() != 1
                || frame.samplesPerChannel() != FRAME_SAMPLES) {
            throw new IllegalArgumentException(
                    "Expected 48 kHz mono 20 ms frames (960 samples per channel)");
        }
    }

    /** Converts durations upward so short configured windows never disappear. */
    private static int durationToFrames(Duration duration, String name, boolean allowZero) {
        Objects.requireNonNull(duration, name);
        if (duration.isNegative() || (!allowZero && duration.isZero())) {
            throw new IllegalArgumentException(name + (allowZero
                    ? " must not be negative" : " must be positive"));
        }
        final long frames;
        try {
            long nanos = duration.toNanos();
            frames = nanos / FRAME_NANOS + (nanos % FRAME_NANOS == 0L ? 0L : 1L);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(name + " is too large", e);
        }
        if (frames > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " is too large");
        }
        return (int) frames;
    }

    record Detection(boolean speechStarted, Optional<SpeechTurn> completedTurn) {
        Detection {
            Objects.requireNonNull(completedTurn, "completedTurn");
        }
    }

    record SpeechTurn(AudioFrame audio, Duration speechDuration) {
        SpeechTurn {
            Objects.requireNonNull(audio, "audio");
            Objects.requireNonNull(speechDuration, "speechDuration");
        }
    }
}
