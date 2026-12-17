/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;

import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;

/**
 * Minimal packaged-consumer smoke entry point.
 *
 * <p>Intended to be launched with only the packaged {@code livekit-rtc} JAR,
 * the platform {@code livekit-rtc-natives} classifier JAR and runtime
 * dependencies on the classpath, without {@code -Dlivekit.ffi.path} or
 * {@code LIVEKIT_LIB_PATH}. Creating an {@link AudioSource} initializes the
 * FFI runtime purely through classpath extraction from the native classifier
 * JAR; a local audio track then proves native request/response handling and
 * clean shutdown before the process exits with status 0.
 */
public final class PackagedConsumerSmoke {

    private PackagedConsumerSmoke() {
    }

    public static void main(String[] args) {
        requireNoExplicitLibraryOverride();

        AudioSource source = new AudioSource(48_000, 1);
        LocalAudioTrack track = null;
        try {
            track = LocalAudioTrack.createAudioTrack("packaged-consumer-smoke", source);
            DomainInternals.closeTrackHandle(track);
            track = null;
        } finally {
            if (track != null) {
                DomainInternals.closeTrackHandle(track);
            }
            source.close();
            LiveKitRtc.shutdown();
        }
        System.out.println("PACKAGED_CONSUMER_OK");
    }

    private static void requireNoExplicitLibraryOverride() {
        String property = System.getProperty("livekit.ffi.path");
        if (property != null && !property.isBlank()) {
            throw new IllegalStateException(
                    "Packaged consumer smoke must not use -Dlivekit.ffi.path: " + property);
        }
        String env = System.getenv("LIVEKIT_LIB_PATH");
        if (env != null && !env.isBlank()) {
            throw new IllegalStateException(
                    "Packaged consumer smoke must not use LIVEKIT_LIB_PATH: " + env);
        }
    }
}
