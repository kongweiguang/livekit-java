/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.internal.proto.AudioSourceType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.resource.HandleState;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.runtime.RuntimeState;
import org.junit.jupiter.api.Test;

/**
 * Real native integration test executed by Failsafe in a fresh forked JVM.
 * Exercises the Phase 1B runtime over the real {@code livekit_ffi.dll}.
 */
class FfiRuntimeNativeIT {

    @Test
    void realNativeRequestAdoptBorrowCloseAndCleanShutdown() {
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not present on classpath; skipping native IT");

        JnaFfiTransport transport = new JnaFfiTransport();
        FfiRuntime runtime = FfiRuntime.create(transport, FfiRuntime.Config.defaults());
        try {
            FfiRequest request = FfiRequest.newBuilder()
                    .setNewAudioSource(NewAudioSourceRequest.newBuilder()
                            .setType(AudioSourceType.AUDIO_SOURCE_NATIVE)
                            .build())
                    .build();
            FfiResponse response = runtime.sendRequest(request);
            assertThat(response.hasNewAudioSource()).isTrue();
            long handleId = response.getNewAudioSource().getSource().getHandle().getId();
            assertThat(handleId).isNotZero();

            FfiHandle handle = runtime.adoptHandle(handleId);
            assertThat(handle.state()).isEqualTo(HandleState.OWNED);
            long borrowed = handle.withBorrow(id -> id);
            assertThat(borrowed).isEqualTo(handleId);

            handle.close();
            assertThat(handle.state()).isEqualTo(HandleState.CLOSED);
            // First drop happened inside close(); the native runtime must report gone.
            assertThat(transport.dropHandle(handleId)).isFalse();
        } finally {
            runtime.shutdown();
        }
        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
        runtime.shutdown();
        assertThat(runtime.state()).isEqualTo(RuntimeState.CLOSED);
    }

    private static boolean nativeLibraryAvailable() {
        String configured = System.getProperty(NativeLoader.LIB_PATH_PROPERTY);
        if (configured != null && !configured.isBlank()) {
            // Explicit -Dlivekit.ffi.path must run unconditionally so a bad path fails loudly.
            return true;
        }
        String env = System.getenv(NativeLoader.LIB_PATH_ENV);
        if (env != null && !env.isBlank()) {
            return true;
        }
        NativeLoader.Target target = NativeLoader.detectTarget(
                System.getProperty("os.name", ""), System.getProperty("os.arch", ""));
        if (target == null) {
            return false;
        }
        String resource = NativeLoader.RESOURCE_ROOT + "/" + target.classifier() + "/"
                + target.libraryFileName();
        return NativeLoader.class.getClassLoader().getResource(resource) != null;
    }
}
