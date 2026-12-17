/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.natives;

/**
 * Minimal metadata marker for the platform-classified native library
 * artifact.
 *
 * <p>This artifact intentionally exposes no native-loading API; runtime
 * resolution and extraction are owned by
 * {@code io.github.kongweiguang.livekit.rtc.internal.ffi.NativeLoader}.
 */
public final class NativeLibraryInfo {

    private static final String ARTIFACT_ID = "livekit-rtc-natives";

    private NativeLibraryInfo() {
    }

    /** Maven artifactId of the platform-classified native libraries. */
    public static String artifactId() {
        return ARTIFACT_ID;
    }
}
