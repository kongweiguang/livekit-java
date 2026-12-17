/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class AudioMixerTest {

    @Test
    void mixesMultipleStreamsAndClampsPositiveAndNegativeSaturation() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 4, 20, 100);
        try {
            List<AudioFrame> frames = new ArrayList<>();
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {30_000, -30_000, 1_000, 2_000}, 48_000, 1)));
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {30_000, -30_000, 500, 500}, 48_000, 1)));
            mixer.endInput();
            for (AudioFrame frame : mixer) {
                frames.add(frame);
            }
            assertThat(frames).hasSize(1);
            assertThat(frames.get(0).samplesPerChannel()).isEqualTo(4);
            assertThat(frames.get(0).pcm16())
                    .containsExactly((short) 32_767, (short) -32_768, (short) 1_500, (short) 2_500);
        } finally {
            mixer.close();
        }
    }

    @Test
    void shorterAndStereoStreamsAreZeroPaddedIntoFixedBlocks() {
        AudioMixer mixer = new AudioMixer(48_000, 2, 3, 20, 100);
        try {
            // 2 stereo sample-frames per channel = 4 interleaved shorts
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {1, 2, 3, 4}, 48_000, 2)));
            // 3 stereo sample-frames = 6 shorts (exact block)
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {10, 20, 30, 40, 50, 60}, 48_000, 2)));
            mixer.endInput();
            List<AudioFrame> output = new ArrayList<>();
            for (AudioFrame frame : mixer) {
                output.add(frame);
            }
            assertThat(output).hasSize(1);
            assertThat(output.get(0).numChannels()).isEqualTo(2);
            assertThat(output.get(0).samplesPerChannel()).isEqualTo(3);
            assertThat(output.get(0).pcm16())
                    .containsExactly((short) 11, (short) 22, (short) 33,
                            (short) 44, (short) 50, (short) 60);
        } finally {
            mixer.close();
        }
    }

    @Test
    void preservesRemainingSamplesAcrossRoundsAndRemovesExhaustedStream() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            mixer.addStream(List.of(AudioFrame.fromPcm16(
                    new short[] {1, 2, 3, 4, 5, 6}, 48_000, 1)));
            mixer.addStream(List.of(AudioFrame.fromPcm16(new short[] {10, 20}, 48_000, 1)));
            mixer.endInput();
            List<short[]> blocks = new ArrayList<>();
            for (AudioFrame frame : mixer) {
                blocks.add(frame.pcm16());
            }
            assertThat(blocks).hasSize(3);
            assertThat(blocks.get(0)).containsExactly((short) 11, (short) 22);
            assertThat(blocks.get(1)).containsExactly((short) 3, (short) 4);
            assertThat(blocks.get(2)).containsExactly((short) 5, (short) 6);
        } finally {
            mixer.close();
        }
    }

    @Test
    void dynamicAddRemoveAndEndInputSemantics() {
        AudioMixer mixer = new AudioMixer(48_000, 1, 2, 20, 100);
        try {
            AudioFrame a = AudioFrame.fromPcm16(new short[] {1, 2, 3, 4}, 48_000, 1);
            List<AudioFrame> aSource = List.of(a);
            mixer.addStream(aSource);
            Optional<AudioFrame> first = mixer.nextFrame();
            assertThat(first).isPresent();
            assertThat(first.get().pcm16()).containsExactly((short) 1, (short) 2);

            mixer.removeStream(aSource);
            mixer.removeStream(List.of()); // removing unknown source is a no-op
            mixer.addStream(List.of(AudioFrame.fromPcm16(new short[] {10, 20}, 48_000, 1)));
            mixer.endInput();
            assertThatThrownBy(() -> mixer.addStream(List.of(a)))
                    .isInstanceOf(IllegalStateException.class);

            Optional<AudioFrame> second = mixer.nextFrame();
            assertThat(second).isPresent();
            assertThat(second.get().pcm16()).containsExactly((short) 10, (short) 20);
            assertThat(mixer.nextFrame()).isEmpty();
        } finally {
            mixer.close();
        }
    }

    @Test
    void closeWakesBlockedPullAndIsIdempotent() throws Exception {
        AudioMixer mixer = new AudioMixer(48_000, 1);
        AtomicReference<Optional<AudioFrame>> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread consumer = new Thread(() -> {
            try {
                result.set(mixer.nextFrame());
            } catch (Throwable t) {
                error.set(t);
            }
        }, "mixer-consumer");
        consumer.start();
        awaitCondition("consumer blocks waiting for mixer input",
                () -> consumer.getState() == Thread.State.WAITING);
        mixer.close();
        consumer.join(5_000);
        assertThat(consumer.isAlive()).isFalse();
        assertThat(error.get()).isNull();
        assertThat(result.get()).isEmpty();
        mixer.close();
        assertThatThrownBy(() -> mixer.addStream(List.of()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void concurrentRemoveAndCloseDuringMixRoundNeverCorruptsPendingBuffers() throws Exception {
        AudioMixer mixer = new AudioMixer(48_000, 1, 8_192, 50, 100);
        List<Iterable<AudioFrame>> sources = new ArrayList<>();
        for (int s = 0; s < 12; s++) {
            int seed = s + 1;
            sources.add(() -> new java.util.Iterator<>() {
                private int produced;

                @Override
                public boolean hasNext() {
                    return produced < 20_000;
                }

                @Override
                public AudioFrame next() {
                    produced++;
                    short[] samples = new short[1_024];
                    for (int i = 0; i < samples.length; i++) {
                        samples[i] = (short) ((seed + produced + i) & 0x7fff);
                    }
                    return AudioFrame.fromPcm16(samples, 48_000, 1);
                }
            });
        }
        try {
            for (Iterable<AudioFrame> source : sources) {
                mixer.addStream(source);
            }
            AtomicReference<Throwable> failure = new AtomicReference<>();
            java.util.concurrent.atomic.AtomicBoolean stop =
                    new java.util.concurrent.atomic.AtomicBoolean();
            Thread consumer = new Thread(() -> {
                try {
                    while (!stop.get()) {
                        Optional<AudioFrame> frame = mixer.nextFrame();
                        if (frame.isEmpty()) {
                            return;
                        }
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "mixer-stress-consumer");
            Thread mutator = new Thread(() -> {
                try {
                    int index = 0;
                    while (!stop.get()) {
                        Iterable<AudioFrame> source = sources.get(index++ % sources.size());
                        mixer.removeStream(source);
                        mixer.addStream(source);
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "mixer-stress-mutator");
            consumer.start();
            mutator.start();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(700);
            while (System.nanoTime() < deadline && failure.get() == null) {
                Thread.sleep(10);
            }
            stop.set(true);
            mutator.join(5_000);
            mixer.close();
            consumer.join(5_000);
            assertThat(mutator.isAlive()).isFalse();
            assertThat(consumer.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
        } finally {
            mixer.close();
        }
    }

    @Test
    void emptyMixerAfterEndInputEndsImmediately() {
        AudioMixer mixer = new AudioMixer(48_000, 1);
        try {
            mixer.endInput();
            assertThat(mixer.nextFrame()).isEmpty();
        } finally {
            mixer.close();
        }
    }

    private static void awaitCondition(String description, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
        }
    }
}
