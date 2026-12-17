/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.FlushSoxResamplerRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FlushSoxResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewSoxResamplerRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewSoxResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.PushSoxResamplerRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PushSoxResamplerResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.SoxQualityRecipe;
import io.github.kongweiguang.livekit.rtc.internal.proto.SoxResamplerDataType;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Native SoX-backed PCM16 resampler matching Python's
 * {@code AudioResampler}. Input and output are interleaved 16-bit signed
 * little-endian PCM.
 *
 * <p>Rust {@code SoxResampler} owns a single reusable output vector and
 * returns a raw pointer into it. Operations are therefore strictly serialized
 * per resampler and the owned handle borrow is held across both the native
 * request and the subsequent Java memory copy, so neither a concurrent
 * {@link #close()} nor a concurrent {@link #push(byte[])} / {@link #flush()}
 * can free or overwrite the output buffer before Java owns the copied PCM.
 */
public final class AudioResampler implements AutoCloseable {

    private final FfiRuntime runtime;
    private final int inputRate;
    private final int outputRate;
    private final int numChannels;
    private final AudioResamplerQuality quality;
    private final FfiHandle handle;
    private final ReentrantLock opLock = new ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean();

    public AudioResampler(int inputRate, int outputRate) {
        this(inputRate, outputRate, 1, AudioResamplerQuality.MEDIUM);
    }

    public AudioResampler(int inputRate, int outputRate, int numChannels) {
        this(inputRate, outputRate, numChannels, AudioResamplerQuality.MEDIUM);
    }

    public AudioResampler(
            int inputRate,
            int outputRate,
            int numChannels,
            AudioResamplerQuality quality) {
        this(FfiRuntime.getInstance(), inputRate, outputRate, numChannels, quality);
    }

    /** Package-private constructor allowing deterministic tests with a fake runtime. */
    AudioResampler(
            FfiRuntime runtime,
            int inputRate,
            int outputRate,
            int numChannels,
            AudioResamplerQuality quality) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        if (inputRate <= 0) {
            throw new IllegalArgumentException("inputRate must be positive: " + inputRate);
        }
        if (outputRate <= 0) {
            throw new IllegalArgumentException("outputRate must be positive: " + outputRate);
        }
        if (numChannels <= 0) {
            throw new IllegalArgumentException("numChannels must be positive: " + numChannels);
        }
        this.inputRate = inputRate;
        this.outputRate = outputRate;
        this.numChannels = numChannels;
        this.quality = Objects.requireNonNull(quality, "quality");

        FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                .setNewSoxResampler(NewSoxResamplerRequest.newBuilder()
                        .setInputRate(inputRate)
                        .setOutputRate(outputRate)
                        .setNumChannels(numChannels)
                        .setInputDataType(SoxResamplerDataType.SOXR_DATATYPE_INT16I)
                        .setOutputDataType(SoxResamplerDataType.SOXR_DATATYPE_INT16I)
                        .setQualityRecipe(toProtoQuality(quality))
                        .setFlags(0)
                        .buildPartial())
                .buildPartial());
        if (response == null || !response.hasNewSoxResampler()) {
            throw new LiveKitException("NewSoxResamplerResponse was missing from FFI response");
        }
        NewSoxResamplerResponse resamplerResponse = response.getNewSoxResampler();
        if (resamplerResponse.hasError() && !resamplerResponse.getError().isEmpty()) {
            throw new LiveKitException(
                    "Failed to create audio resampler: " + resamplerResponse.getError());
        }
        if (!resamplerResponse.hasResampler()) {
            throw new LiveKitException("NewSoxResamplerResponse did not include a resampler");
        }
        long handleId = resamplerResponse.getResampler().getHandle().getId();
        if (handleId == 0L) {
            throw new LiveKitException("NewSoxResamplerResponse included an invalid handle");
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

    public int inputRate() {
        return inputRate;
    }

    public int outputRate() {
        return outputRate;
    }

    public int numChannels() {
        return numChannels;
    }

    public AudioResamplerQuality quality() {
        return quality;
    }

    /**
     * Resamples one frame and returns any produced output frames (possibly
     * empty when the native resampler buffers input internally).
     */
    public List<AudioFrame> push(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        return push(frame.pcmBytes());
    }

    /** Resamples raw interleaved PCM16 little-endian bytes. */
    public List<AudioFrame> push(byte[] pcmLittleEndian) {
        Objects.requireNonNull(pcmLittleEndian, "pcmLittleEndian");
        opLock.lock();
        try {
            if (closed.get()) {
                throw new LiveKitException("AudioResampler is closed");
            }
            if (pcmLittleEndian.length == 0) {
                return List.of();
            }
            NativeBuffer buffer = runtime.allocateBuffer(pcmLittleEndian);
            try {
                return handle.withBorrow(handleId -> {
                    FfiResponse ffiResponse = runtime.sendRequest(FfiRequest.newBuilder()
                            .setPushSoxResampler(PushSoxResamplerRequest.newBuilder()
                                    .setResamplerHandle(handleId)
                                    .setDataPtr(buffer.address())
                                    .setSize(buffer.length())
                                    .buildPartial())
                            .buildPartial());
                    if (ffiResponse == null || !ffiResponse.hasPushSoxResampler()) {
                        throw new LiveKitException(
                                "PushSoxResamplerResponse was missing from FFI response");
                    }
                    PushSoxResamplerResponse response = ffiResponse.getPushSoxResampler();
                    if (response.hasError() && !response.getError().isEmpty()) {
                        throw new LiveKitException(
                                "Failed to resample audio: " + response.getError());
                    }
                    // Must stay inside withBorrow: Rust output_ptr points into
                    // the resampler's reusable out_buf until the next op/close.
                    return decodeOutput(response.getOutputPtr(), response.getSize());
                });
            } finally {
                buffer.close();
            }
        } finally {
            opLock.unlock();
        }
    }

    /**
     * Flushes buffered resampler state and returns any remaining output frames.
     */
    public List<AudioFrame> flush() {
        opLock.lock();
        try {
            if (closed.get()) {
                throw new LiveKitException("AudioResampler is closed");
            }
            return handle.withBorrow(handleId -> {
                FfiResponse ffiResponse = runtime.sendRequest(FfiRequest.newBuilder()
                        .setFlushSoxResampler(FlushSoxResamplerRequest.newBuilder()
                                .setResamplerHandle(handleId)
                                .buildPartial())
                        .buildPartial());
                if (ffiResponse == null || !ffiResponse.hasFlushSoxResampler()) {
                    throw new LiveKitException(
                            "FlushSoxResamplerResponse was missing from FFI response");
                }
                FlushSoxResamplerResponse response = ffiResponse.getFlushSoxResampler();
                if (response.hasError() && !response.getError().isEmpty()) {
                    throw new LiveKitException(
                            "Failed to flush audio resampler: " + response.getError());
                }
                return decodeOutput(response.getOutputPtr(), response.getSize());
            });
        } finally {
            opLock.unlock();
        }
    }

    private List<AudioFrame> decodeOutput(long outputPtr, int sizeField) {
        if (outputPtr == 0L) {
            return List.of();
        }
        long sizeLong = Integer.toUnsignedLong(sizeField);
        if (sizeLong == 0L) {
            return List.of();
        }
        if (sizeLong > Integer.MAX_VALUE) {
            throw new LiveKitException("Resampler output is too large: " + sizeLong);
        }
        byte[] output = runtime.readMemory(outputPtr, (int) sizeLong);
        int bytesPerSampleFrame = numChannels * 2;
        if (bytesPerSampleFrame <= 0 || output.length < bytesPerSampleFrame) {
            return List.of();
        }
        int samplesPerChannel = output.length / bytesPerSampleFrame;
        if (samplesPerChannel <= 0) {
            return List.of();
        }
        return List.of(AudioFrame.fromPcm16(
                output, outputRate, numChannels, samplesPerChannel));
    }

    @Override
    public void close() {
        opLock.lock();
        try {
            if (closed.compareAndSet(false, true)) {
                handle.close();
            }
        } finally {
            opLock.unlock();
        }
    }

    private static SoxQualityRecipe toProtoQuality(AudioResamplerQuality quality) {
        return switch (quality) {
            case QUICK -> SoxQualityRecipe.SOXR_QUALITY_QUICK;
            case LOW -> SoxQualityRecipe.SOXR_QUALITY_LOW;
            case MEDIUM -> SoxQualityRecipe.SOXR_QUALITY_MEDIUM;
            case HIGH -> SoxQualityRecipe.SOXR_QUALITY_HIGH;
            case VERY_HIGH -> SoxQualityRecipe.SOXR_QUALITY_VERYHIGH;
        };
    }
}
