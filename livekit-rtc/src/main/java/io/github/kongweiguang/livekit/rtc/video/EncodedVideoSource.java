/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.CaptureEncodedVideoFrameRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.EncodedVideoBufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.TakeEncodedVideoSourceFeedbackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TakeEncodedVideoSourceFeedbackResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceType;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoFrameCodec;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoInternals;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongFunction;

/**
 * Publish pre-encoded video without decoding or re-encoding it.
 *
 * <p>Create a {@code LocalVideoTrack} with this source and publish it with a
 * matching {@code videoCodec}, {@code videoEncoder(PRE_ENCODED)} and
 * {@code simulcast(false)}. Feed complete access units at the intended playback
 * rate; this source does not pace or buffer a file for playback.
 *
 * <p>Poll {@link #takeFeedback()} and forward keyframe and rate-control requests
 * to the upstream encoder. The native implementation copies the payload before
 * {@link #captureFrame(EncodedVideoFrame)} returns, so the native buffer is
 * released in a {@code finally} block immediately after the synchronous request.
 */
public final class EncodedVideoSource implements AutoCloseable {

    static {
        VideoInternals.registerEncodedSourceAccess(new VideoInternals.EncodedSourceAccess() {
            @Override
            public FfiRuntime runtime(EncodedVideoSource source) {
                return source.runtime;
            }

            @Override
            public <T> T withNativeHandle(EncodedVideoSource source, LongFunction<T> action) {
                return source.handle.withBorrow(action);
            }
        });
    }

    private final FfiRuntime runtime;
    private final int width;
    private final int height;
    private final FfiHandle handle;
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * Creates an encoded source with the initial encoded frame dimensions.
     *
     * @param width  initial frame width in pixels, must be positive
     * @param height initial frame height in pixels, must be positive
     */
    public EncodedVideoSource(int width, int height) {
        this(FfiRuntime.getInstance(), width, height);
    }

    /** Package-private constructor allowing deterministic tests with a fake runtime. */
    EncodedVideoSource(FfiRuntime runtime, int width, int height) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        if (width <= 0) {
            throw new IllegalArgumentException("encoded source width must be positive: " + width);
        }
        if (height <= 0) {
            throw new IllegalArgumentException("encoded source height must be positive: " + height);
        }
        this.width = width;
        this.height = height;

        FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                .setNewVideoSource(NewVideoSourceRequest.newBuilder()
                        .setType(VideoSourceType.VIDEO_SOURCE_ENCODED)
                        .setResolution(
                                io.github.kongweiguang.livekit.rtc.internal.proto
                                        .VideoSourceResolution.newBuilder()
                                        .setWidth(width)
                                        .setHeight(height)
                                        .buildPartial())
                        .buildPartial())
                .buildPartial());
        if (response == null
                || response.getMessageCase() != FfiResponse.MessageCase.NEW_VIDEO_SOURCE) {
            throw new LiveKitException("NewVideoSourceResponse was missing from FFI response");
        }
        NewVideoSourceResponse newSource = response.getNewVideoSource();
        long handleId = newSource.getSource().getHandle().getId();
        if (handleId == 0L) {
            throw new LiveKitException(
                    "NewVideoSourceResponse did not include a valid handle");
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

    public int width() {
        return width;
    }

    public int height() {
        return height;
    }

    /**
     * Submits one complete encoded access unit and returns whether the native
     * source accepted it. Acceptance does not guarantee delivery to subscribers.
     */
    public boolean captureFrame(EncodedVideoFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (closed.get()) {
            return false;
        }
        // Resolve enums before allocating so unsupported frame types fail early.
        io.github.kongweiguang.livekit.rtc.internal.proto.VideoCodec codec =
                VideoFrameCodec.toProto(frame.codec());
        io.github.kongweiguang.livekit.rtc.internal.proto.EncodedFrameType frameType =
                VideoFrameCodec.toProto(frame.frameType());
        byte[] payload = frame.data();
        NativeBuffer buffer = runtime.allocateBuffer(payload);
        try {
            CaptureEncodedVideoFrameRequest.Builder request =
                    CaptureEncodedVideoFrameRequest.newBuilder()
                            .setSourceHandle(0L)
                            .setBuffer(EncodedVideoBufferInfo.newBuilder()
                                    .setDataPtr(buffer.address())
                                    .setDataLen(payload.length)
                                    .buildPartial())
                            .setCodec(codec)
                            .setFrameType(frameType)
                            .setWidth(frame.width())
                            .setHeight(frame.height())
                            .setTimestampUs(frame.timestampUs());
            if (frame.metadata() != null) {
                request.setMetadata(VideoFrameCodec.toProto(frame.metadata()));
            }
            FfiResponse response = handle.withBorrow(handleId -> runtime.sendRequest(
                    FfiRequest.newBuilder()
                            .setCaptureEncodedVideoFrame(request
                                    .setSourceHandle(handleId)
                                    .buildPartial())
                            .buildPartial()));
            if (response == null
                    || response.getMessageCase()
                            != FfiResponse.MessageCase.CAPTURE_ENCODED_VIDEO_FRAME) {
                return false;
            }
            return response.getCaptureEncodedVideoFrame().getAccepted();
        } catch (IllegalStateException e) {
            if (closed.get()) {
                return false;
            }
            throw e;
        } finally {
            buffer.close();
        }
    }

    /** Consumes pending encoder feedback, including requests from late subscribers. */
    public EncodedVideoSourceFeedback takeFeedback() {
        if (closed.get()) {
            return new EncodedVideoSourceFeedback(false, null);
        }
        FfiResponse response;
        try {
            response = handle.withBorrow(handleId -> runtime.sendRequest(
                    FfiRequest.newBuilder()
                            .setTakeEncodedVideoSourceFeedback(
                                    TakeEncodedVideoSourceFeedbackRequest.newBuilder()
                                            .setSourceHandle(handleId)
                                            .buildPartial())
                            .buildPartial()));
        } catch (IllegalStateException e) {
            if (closed.get()) {
                return new EncodedVideoSourceFeedback(false, null);
            }
            throw e;
        }
        if (response == null
                || response.getMessageCase()
                        != FfiResponse.MessageCase.TAKE_ENCODED_VIDEO_SOURCE_FEEDBACK) {
            throw new LiveKitException(
                    "TakeEncodedVideoSourceFeedbackResponse was missing from FFI response");
        }
        TakeEncodedVideoSourceFeedbackResponse feedback =
                response.getTakeEncodedVideoSourceFeedback();
        EncodedRateControl rateControl = null;
        if (feedback.hasRateControl()) {
            rateControl = new EncodedRateControl(
                    feedback.getRateControl().getTargetBitrateBps(),
                    feedback.getRateControl().getFramerateFps());
        }
        return new EncodedVideoSourceFeedback(feedback.getKeyframeRequested(), rateControl);
    }

    /** Idempotently releases the native encoded video source handle. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            handle.close();
        }
    }
}
