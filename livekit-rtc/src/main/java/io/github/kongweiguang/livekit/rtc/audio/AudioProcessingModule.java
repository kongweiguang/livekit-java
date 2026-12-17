/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmProcessReverseStreamRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmProcessStreamRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.ApmSetStreamDelayRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewApmRequest;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * WebRTC audio processing module providing echo cancellation, noise
 * suppression, high-pass filtering and automatic gain control.
 *
 * <p>Matches the Python SDK: {@link #processStream(AudioFrame)} and
 * {@link #processReverseStream(AudioFrame)} copy the frame's PCM bytes into a
 * native buffer, issue the synchronous APM request (native code mutates the
 * buffer in place), copy the processed bytes back into a new immutable
 * {@link AudioFrame}, and close the native buffer in {@code finally}.
 * Frames must represent exactly 10 ms of audio for native APM processing.
 */
public final class AudioProcessingModule implements AutoCloseable {

    private final FfiRuntime runtime;
    private final FfiHandle handle;
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Creates a module with all processing features disabled. */
    public AudioProcessingModule() {
        this(false, false, false, false);
    }

    /**
     * Creates a module with explicit processing features.
     *
     * @param echoCancellation enable echo cancellation
     * @param noiseSuppression enable noise suppression
     * @param highPassFilter enable high-pass filter
     * @param autoGainControl enable automatic gain control
     */
    public AudioProcessingModule(
            boolean echoCancellation,
            boolean noiseSuppression,
            boolean highPassFilter,
            boolean autoGainControl) {
        this(FfiRuntime.getInstance(),
                echoCancellation, noiseSuppression, highPassFilter, autoGainControl);
    }

    /** Package-private constructor for deterministic tests with a fake runtime. */
    AudioProcessingModule(
            FfiRuntime runtime,
            boolean echoCancellation,
            boolean noiseSuppression,
            boolean highPassFilter,
            boolean autoGainControl) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                .setNewApm(NewApmRequest.newBuilder()
                        .setEchoCancellerEnabled(echoCancellation)
                        .setGainControllerEnabled(autoGainControl)
                        .setHighPassFilterEnabled(highPassFilter)
                        .setNoiseSuppressionEnabled(noiseSuppression)
                        .buildPartial())
                .buildPartial());
        if (response == null || !response.hasNewApm()) {
            throw new LiveKitException("NewApmResponse was missing from FFI response");
        }
        long handleId = response.getNewApm().getApm().getHandle().getId();
        if (handleId == 0L) {
            throw new LiveKitException("NewApmResponse did not include a valid handle");
        }
        FfiHandle adopted;
        try {
            adopted = runtime.adoptHandle(handleId);
        } catch (RuntimeException | Error e) {
            runtime.dropHandle(handleId);
            throw e;
        }
        this.handle = adopted;
    }

    /**
     * Processes a near-end audio frame in place in a native buffer and returns
     * the processed immutable frame.
     */
    public AudioFrame processStream(AudioFrame frame) {
        return process(frame, false);
    }

    /**
     * Processes a far-end reverse audio frame (typically the reference signal
     * for echo cancellation) and returns the processed immutable frame.
     */
    public AudioFrame processReverseStream(AudioFrame frame) {
        return process(frame, true);
    }

    private AudioFrame process(AudioFrame frame, boolean reverse) {
        Objects.requireNonNull(frame, "frame");
        if (closed.get()) {
            throw new LiveKitException("AudioProcessingModule is closed");
        }
        byte[] input = frame.pcmBytes();
        NativeBuffer buffer = runtime.allocateBuffer(input);
        try {
            handle.withBorrowVoid(apmHandle -> {
                FfiResponse response;
                String error;
                if (reverse) {
                    response = runtime.sendRequest(FfiRequest.newBuilder()
                            .setApmProcessReverseStream(
                                    ApmProcessReverseStreamRequest.newBuilder()
                                            .setApmHandle(apmHandle)
                                            .setDataPtr(buffer.address())
                                            .setSize(buffer.length())
                                            .setSampleRate(frame.sampleRate())
                                            .setNumChannels(frame.numChannels())
                                            .buildPartial())
                            .buildPartial());
                    if (response == null || !response.hasApmProcessReverseStream()) {
                        throw new LiveKitException(
                                "ApmProcessReverseStreamResponse was missing from FFI response");
                    }
                    var result = response.getApmProcessReverseStream();
                    error = result.hasError() ? result.getError() : "";
                } else {
                    response = runtime.sendRequest(FfiRequest.newBuilder()
                            .setApmProcessStream(ApmProcessStreamRequest.newBuilder()
                                    .setApmHandle(apmHandle)
                                    .setDataPtr(buffer.address())
                                    .setSize(buffer.length())
                                    .setSampleRate(frame.sampleRate())
                                    .setNumChannels(frame.numChannels())
                                    .buildPartial())
                            .buildPartial());
                    if (response == null || !response.hasApmProcessStream()) {
                        throw new LiveKitException(
                                "ApmProcessStreamResponse was missing from FFI response");
                    }
                    var result = response.getApmProcessStream();
                    error = result.hasError() ? result.getError() : "";
                }
                if (!error.isEmpty()) {
                    throw new LiveKitException((reverse
                            ? "APM reverse stream processing failed: "
                            : "APM stream processing failed: ") + error);
                }
            });
            byte[] processed = runtime.readMemory(buffer.address(), buffer.length());
            return AudioFrame.fromPcm16(
                    processed, frame.sampleRate(), frame.numChannels(),
                    frame.samplesPerChannel());
        } finally {
            buffer.close();
        }
    }

    /**
     * Sets the delay in milliseconds between reverse-stream and stream
     * processing; required when echo cancellation is enabled.
     */
    public void setStreamDelayMs(int delayMs) {
        if (closed.get()) {
            throw new LiveKitException("AudioProcessingModule is closed");
        }
        handle.withBorrowVoid(apmHandle -> {
            FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                    .setApmSetStreamDelay(ApmSetStreamDelayRequest.newBuilder()
                            .setApmHandle(apmHandle)
                            .setDelayMs(delayMs)
                            .buildPartial())
                    .buildPartial());
            if (response == null || !response.hasApmSetStreamDelay()) {
                throw new LiveKitException(
                        "ApmSetStreamDelayResponse was missing from FFI response");
            }
            var result = response.getApmSetStreamDelay();
            if (result.hasError() && !result.getError().isEmpty()) {
                throw new LiveKitException(
                        "Failed to set APM stream delay: " + result.getError());
            }
        });
    }

    /** Idempotently releases the native APM handle. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            handle.close();
        }
    }
}
