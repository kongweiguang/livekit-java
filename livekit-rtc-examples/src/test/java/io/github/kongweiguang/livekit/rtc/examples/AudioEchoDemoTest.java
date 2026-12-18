/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class AudioEchoDemoTest {

    @Test
    void recordingCapDropsNewFramesWithoutGrowingTheList() {
        List<AudioFrame> frames = Collections.synchronizedList(new ArrayList<>());
        AtomicBoolean capLogged = new AtomicBoolean();
        AudioFrame retained = AudioFrame.create(48_000, 1, 0);
        AudioFrame dropped = AudioFrame.create(48_000, 1, 1);
        for (int i = 0; i < AudioEchoDemo.MAX_RECORDED_FRAMES; i++) {
            AudioEchoDemo.recordFrame(retained, frames, capLogged);
        }

        AudioEchoDemo.recordFrame(dropped, frames, capLogged);

        assertThat(frames).hasSize(AudioEchoDemo.MAX_RECORDED_FRAMES);
        assertThat(frames).allMatch(frame -> frame == retained);
        assertThat(frames).doesNotContain(dropped);
        assertThat(capLogged).isTrue();
    }
}
