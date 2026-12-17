/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import java.util.Objects;

/** Event carrying one received {@link AudioFrame}. */
public record AudioFrameEvent(AudioFrame frame) {

    public AudioFrameEvent {
        Objects.requireNonNull(frame, "frame");
    }
}
