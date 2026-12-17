/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.video;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.NewVideoSourceResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.VideoSourceType;
import io.github.kongweiguang.livekit.rtc.internal.resource.FfiHandle;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoFrameCodec;
import io.github.kongweiguang.livekit.rtc.internal.video.VideoInternals;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongFunction;

/**
 * Push-based real-time video source backed by a native
 * {@code VIDEO_SOURCE_NATIVE}.
 *
 * <p>Each {@link #captureFrame} allocates a short-lived native copy of the
 * packed frame data, sends a synchronous {@code CaptureVideoFrameRequest}, and
 * closes the native buffer in a {@code finally} block. The native side consumes
 * the request before returning, so no buffer survives past the call.
 */
public final class VideoSource implements AutoCloseable {

    static {
        VideoInternals.registerSourceAccess(new VideoInternals.SourceAccess() {
            @Override
            public FfiRuntime runtime(VideoSource source) {
                return source.runtime;
            }

            @Override
            public <T> T withNativeHandle(VideoSource source, LongFunction<T> action) {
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
     * Creates a native video source advertising the given capture resolution.
     *
     * @param width  capture width in pixels, must be positive
     * @param height capture height in pixels, must be positive
     */
    public VideoSource(int width, int height) {
        this(FfiRuntime.getInstance(), width, height);
    }

    /** Package-private constructor allowing deterministic tests with a fake runtime. */
    VideoSource(FfiRuntime runtime, int width, int height) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        if (width <= 0) {
            throw new IllegalArgumentException("width must be positive: " + width);
        }
        if (height <= 0) {
            throw new IllegalArgumentException("height must be positive: " + height);
        }
        this.width = width;
        this.height = height;

        FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                .setNewVideoSource(NewVideoSourceRequest.newBuilder()
                        .setType(VideoSourceType.VIDEO_SOURCE_NATIVE)
                        .setResolution(
                                io.github.kongweiguang.livekit.rtc.internal.proto
                                        .VideoSourceResolution.newBuilder()
                                        .setWidth(width)
                                        .setHeight(height)
                                        .buildPartial())
                        .setIsScreencast(false)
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

    /** Captures a frame at timestamp 0 with no rotation. */
    public void captureFrame(VideoFrame frame) {
        captureFrame(frame, 0L, VideoRotation.ROTATION_0, null);
    }

    /** Captures a frame with an explicit microsecond timestamp and rotation. */
    public void captureFrame(VideoFrame frame, long timestampUs, VideoRotation rotation) {
        captureFrame(frame, timestampUs, rotation, null);
    }

    /** Captures a frame with explicit timestamp, rotation and optional metadata. */
    public void captureFrame(
            VideoFrame frame,
            long timestampUs,
            VideoRotation rotation,
            FrameMetadata metadata) {
        Objects.requireNonNull(frame, "frame");
        if (rotation == null) {
            throw new IllegalArgumentException("rotation must not be null");
        }
        if (closed.get()) {
            return;
        }
        try {
            handle.withBorrowVoid(handleId -> VideoFrameCodec.captureFrame(
                    runtime, handleId, frame, timestampUs, rotation, metadata));
        } catch (IllegalStateException e) {
            if (!closed.get()) {
                throw e;
            }
        }
    }

    /** Idempotently releases the native video source handle. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            handle.close();
        }
    }
}
