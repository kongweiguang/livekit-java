/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;

/** Test-only bridge exposing package-private {@link AudioSource} constructors. */
public final class AudioTestSupport {

    private AudioTestSupport() {
    }

    public static AudioSource source(
            FfiRuntime runtime, int sampleRate, int numChannels, int queueSizeMs) {
        return new AudioSource(runtime, sampleRate, numChannels, queueSizeMs);
    }
}
