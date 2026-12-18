/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/** Deadline-paced mono playback with cancellation and half-duplex drain hooks. */
final class VoiceBotPlayback {

    private static final int FRAME_SAMPLES = SpeechTurnDetector.FRAME_SAMPLES;
    private static final long FRAME_NANOS = 20_000_000L;

    private VoiceBotPlayback() {
    }

    /**
     * Splits arbitrary processor PCM into 20 ms frames. The active check cancels
     * stale track playback, while drainIncoming discards acoustic feedback.
     */
    static void play(
            AudioSource source,
            AudioFrame audio,
            BooleanSupplier isActive,
            Runnable drainIncoming) throws Exception {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(audio, "audio");
        Objects.requireNonNull(isActive, "isActive");
        Objects.requireNonNull(drainIncoming, "drainIncoming");
        short[] samples = audio.pcm16();
        int frameCount = (samples.length + FRAME_SAMPLES - 1) / FRAME_SAMPLES;
        long startNanos = System.nanoTime();
        for (int index = 0; index < frameCount; index++) {
            if (!isActive.getAsBoolean()) {
                throw new InterruptedException("Audio track replaced during playback");
            }
            drainIncoming.run();
            int from = index * FRAME_SAMPLES;
            int length = Math.min(FRAME_SAMPLES, samples.length - from);
            short[] chunk = new short[length];
            System.arraycopy(samples, from, chunk, 0, length);
            source.captureFrame(AudioFrame.fromPcm16(chunk, VoiceBotDemo.SAMPLE_RATE, 1))
                    .get(5, TimeUnit.SECONDS);
            long deadline = startNanos + (index + 1L) * FRAME_NANOS;
            long remaining;
            while ((remaining = deadline - System.nanoTime()) > 0L) {
                if (!isActive.getAsBoolean() || Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("Playback cancelled");
                }
                LockSupport.parkNanos(Math.min(remaining, FRAME_NANOS));
            }
        }
        if (!isActive.getAsBoolean()) {
            throw new InterruptedException("Audio track replaced before playout drained");
        }
        source.waitForPlayout().get(5, TimeUnit.SECONDS);
    }
}
