/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.rtc.FfiException;
import io.github.kongweiguang.livekit.rtc.internal.proto.AudioSourceType;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewAudioSourceRequest;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Real native integration test executed by Failsafe in a fresh forked JVM so
 * the process-global {@code livekit-ffi} runtime starts clean.
 */
class JnaFfiTransportNativeIT {

    @Test
    void realNativeLifecycleInitializeRequestInvalidRequestDispose() throws Exception {
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not present on classpath; skipping native IT");

        JnaFfiTransport transport = new JnaFfiTransport();
        try {
            BlockingQueue<byte[]> events = new LinkedBlockingQueue<>();
            transport.initialize(events::offer, true, "java", "0.1.0-SNAPSHOT");

            // (a) captureLogs=true must deliver real LogBatch FfiEvent bytes asynchronously.
            FfiEvent logEvent = awaitLogEvent(events, 10, TimeUnit.SECONDS);
            assertThat(logEvent).isNotNull();
            assertThat(logEvent.hasLogs()).isTrue();
            assertThat(logEvent.getLogs().getRecordsCount()).isPositive();

            // (b) Valid request returns a non-zero owned handle; first drop succeeds, second is false.
            FfiRequest newSource = FfiRequest.newBuilder()
                    .setNewAudioSource(NewAudioSourceRequest.newBuilder()
                            .setType(AudioSourceType.AUDIO_SOURCE_NATIVE)
                            .build())
                    .build();
            byte[] responseBytes = transport.request(newSource.toByteArray());
            FfiResponse response = FfiResponse.parseFrom(responseBytes);
            assertThat(response.hasNewAudioSource()).isTrue();
            long sourceHandle = response.getNewAudioSource().getSource().getHandle().getId();
            assertThat(sourceHandle).isNotZero();
            assertThat(transport.dropHandle(sourceHandle)).isTrue();
            assertThat(transport.dropHandle(sourceHandle)).isFalse();

            // (c) Malformed protobuf bytes must return INVALID_HANDLE and surface as FfiException.
            byte[] garbageRequest = new byte[] {0x0A, 0x7F};
            assertThatThrownBy(() -> transport.request(garbageRequest))
                    .isInstanceOf(FfiException.class)
                    .hasMessageContaining("INVALID_HANDLE");

            // (d) A subsequent valid request still works, then dispose completes cleanly.
            FfiRequest secondSource = FfiRequest.newBuilder()
                    .setNewAudioSource(NewAudioSourceRequest.newBuilder()
                            .setType(AudioSourceType.AUDIO_SOURCE_NATIVE)
                            .build())
                    .build();
            FfiResponse secondResponse = FfiResponse.parseFrom(transport.request(secondSource.toByteArray()));
            long secondHandle = secondResponse.getNewAudioSource().getSource().getHandle().getId();
            assertThat(secondHandle).isNotZero();
            assertThat(transport.dropHandle(secondHandle)).isTrue();
        } finally {
            transport.dispose();
            transport.dispose();
        }
    }

    private static FfiEvent awaitLogEvent(BlockingQueue<byte[]> events, long timeout, TimeUnit unit)
            throws Exception {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                break;
            }
            byte[] raw = events.poll(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)),
                    TimeUnit.NANOSECONDS);
            if (raw == null) {
                continue;
            }
            FfiEvent event = FfiEvent.parseFrom(raw);
            if (event.hasLogs()) {
                return event;
            }
        }
        return null;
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
