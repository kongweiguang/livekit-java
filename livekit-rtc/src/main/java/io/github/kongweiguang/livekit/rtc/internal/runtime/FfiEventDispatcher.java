/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.runtime;

import com.google.protobuf.InvalidProtocolBufferException;
import io.github.kongweiguang.livekit.rtc.internal.ffi.FfiTransport;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.LogBatch;
import io.github.kongweiguang.livekit.rtc.internal.proto.LogLevel;
import io.github.kongweiguang.livekit.rtc.internal.proto.LogRecord;
import io.github.kongweiguang.livekit.rtc.internal.resource.OwnedHandleExtractor;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Dual-lane FFI event dispatcher.
 *
 * <p>The native Tokio callback thread only copies bytes into a bounded ingress
 * queue (no protobuf parsing). A single daemon control thread decodes events
 * in strict FIFO order and routes them:
 * <ul>
 *   <li>logs to SLF4J with debug filtering matching the Python SDK;</li>
 *   <li>panic and control-queue overflow into the runtime failure path;</li>
 *   <li>media stream events to per-stream handlers (dropping owned handles
 *       when no stream is registered);</li>
 *   <li>async callbacks into the {@link PendingOperationRegistry};</li>
 *   <li>room events to per-room listeners (dropping owned handles when no
 *       room listener is registered).</li>
 * </ul>
 * User-visible callbacks and future completions are always offloaded to the
 * application executor; this thread never runs user code.
 */
final class FfiEventDispatcher {

    private static final Logger LOGGER = LoggerFactory.getLogger(FfiEventDispatcher.class);
    private static final Object STOP_SENTINEL = new Object();
    private static final String CONTROL_THREAD_NAME = "livekit-ffi-control";

    private final FfiRuntime runtime;
    private final FfiTransport transport;
    private final PendingOperationRegistry registry;
    private final BlockingQueue<Object> ingress;
    private final Object ingressGate = new Object();
    private final AtomicBoolean accepting = new AtomicBoolean(true);
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean stopping = new AtomicBoolean();

    private volatile Thread controlThread;

    FfiEventDispatcher(
            FfiRuntime runtime,
            FfiTransport transport,
            PendingOperationRegistry registry,
            int ingressCapacity) {
        this.runtime = runtime;
        this.transport = transport;
        this.registry = registry;
        this.ingress = new ArrayBlockingQueue<>(ingressCapacity);
    }

    void start() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("FfiEventDispatcher already started");
        }
        Thread thread = new Thread(this::runControlLoop, CONTROL_THREAD_NAME);
        thread.setDaemon(true);
        controlThread = thread;
        thread.start();
    }

    /**
     * Non-blocking native callback entry point. Called on the Tokio callback
     * thread; only enqueues raw bytes. Overflow explicitly fails the runtime
     * instead of silently dropping a control event.
     */
    void onNativeEvent(byte[] rawEvent) {
        if (rawEvent == null) {
            return;
        }
        boolean overflow = false;
        synchronized (ingressGate) {
            if (!accepting.get()) {
                return;
            }
            if (!ingress.offer(rawEvent)) {
                overflow = true;
            }
        }
        if (overflow) {
            runtime.handleControlOverflow();
        }
    }

    boolean isControlThread() {
        return Thread.currentThread() == controlThread;
    }

    /**
     * Stops accepting new ingress events, drains everything enqueued before
     * the stop marker, and joins the control worker.
     */
    void stopAndDrain() {
        if (!stopping.compareAndSet(false, true)) {
            joinControlThread();
            return;
        }
        synchronized (ingressGate) {
            accepting.set(false);
        }
        try {
            ingress.put(STOP_SENTINEL);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        joinControlThread();
    }

    private void joinControlThread() {
        Thread thread = controlThread;
        if (thread == null || thread == Thread.currentThread()) {
            return;
        }
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void runControlLoop() {
        while (true) {
            Object item;
            try {
                item = ingress.take();
            } catch (InterruptedException e) {
                if (stopping.get()) {
                    return;
                }
                continue;
            }
            if (item == STOP_SENTINEL) {
                return;
            }
            try {
                FfiEvent event = FfiEvent.parseFrom((byte[]) item);
                dispatch(event);
            } catch (InvalidProtocolBufferException e) {
                LOGGER.error("Failed to decode FFI event protobuf payload", e);
            } catch (Throwable t) {
                LOGGER.error("Unexpected failure while dispatching FFI event", t);
            }
        }
    }

    private void dispatch(FfiEvent event) {
        FfiEvent.MessageCase messageCase = event.getMessageCase();
        if (messageCase == null) {
            return;
        }
        switch (messageCase) {
            case LOGS -> {
                handleLogs(event.getLogs());
                return;
            }
            case PANIC -> {
                runtime.handleNativePanic(event.getPanic().getMessage());
                return;
            }
            case ROOM_EVENT -> {
                runtime.routeRoomEvent(event);
                return;
            }
            case TEXT_STREAM_READER_EVENT -> {
                runtime.routeReaderEvent(
                        event, event.getTextStreamReaderEvent().getReaderHandle());
                return;
            }
            case BYTE_STREAM_READER_EVENT -> {
                runtime.routeReaderEvent(
                        event, event.getByteStreamReaderEvent().getReaderHandle());
                return;
            }
            case RPC_METHOD_INVOCATION -> {
                runtime.routeRpcInvocationEvent(event);
                return;
            }
            case AUDIO_STREAM_EVENT -> {
                runtime.routeMediaEvent(event, event.getAudioStreamEvent().getStreamHandle());
                return;
            }
            case VIDEO_STREAM_EVENT -> {
                runtime.routeMediaEvent(event, event.getVideoStreamEvent().getStreamHandle());
                return;
            }
            case DATA_TRACK_STREAM_EVENT -> {
                runtime.routeMediaEvent(event, event.getDataTrackStreamEvent().getStreamHandle());
                return;
            }
            default -> {
                // Async callback or unhandled event handled below.
            }
        }

        long asyncId = extractAsyncId(event);
        if (asyncId > 0L) {
            registry.completeFromEvent(event, asyncId);
            return;
        }

        // Unhandled non-async events (track event, reader events, RPC invocation
        // events) carry no async id; still drop any owned handles they might
        // unexpectedly contain so nothing can leak.
        OwnedHandleExtractor.dropEventHandles(event, transport);
    }

    /**
     * Extracts the callback {@code async_id} from every FfiEvent case that
     * carries one, or 0 for non-callback events.
     */
    static long extractAsyncId(FfiEvent event) {
        return switch (event.getMessageCase()) {
            case CONNECT -> event.getConnect().getAsyncId();
            case DISCONNECT -> event.getDisconnect().getAsyncId();
            case DISPOSE -> event.getDispose().getAsyncId();
            case PUBLISH_TRACK -> event.getPublishTrack().getAsyncId();
            case UNPUBLISH_TRACK -> event.getUnpublishTrack().getAsyncId();
            case PUBLISH_DATA -> event.getPublishData().getAsyncId();
            case PUBLISH_TRANSCRIPTION -> event.getPublishTranscription().getAsyncId();
            case CAPTURE_AUDIO_FRAME -> event.getCaptureAudioFrame().getAsyncId();
            case SET_LOCAL_METADATA -> event.getSetLocalMetadata().getAsyncId();
            case SET_LOCAL_NAME -> event.getSetLocalName().getAsyncId();
            case SET_LOCAL_ATTRIBUTES -> event.getSetLocalAttributes().getAsyncId();
            case GET_STATS -> event.getGetStats().getAsyncId();
            case GET_SESSION_STATS -> event.getGetSessionStats().getAsyncId();
            case PUBLISH_SIP_DTMF -> event.getPublishSipDtmf().getAsyncId();
            case CHAT_MESSAGE -> event.getChatMessage().getAsyncId();
            case PERFORM_RPC -> event.getPerformRpc().getAsyncId();
            case SEND_STREAM_HEADER -> event.getSendStreamHeader().getAsyncId();
            case SEND_STREAM_CHUNK -> event.getSendStreamChunk().getAsyncId();
            case SEND_STREAM_TRAILER -> event.getSendStreamTrailer().getAsyncId();
            case BYTE_STREAM_READER_READ_ALL -> event.getByteStreamReaderReadAll().getAsyncId();
            case BYTE_STREAM_READER_WRITE_TO_FILE ->
                    event.getByteStreamReaderWriteToFile().getAsyncId();
            case BYTE_STREAM_OPEN -> event.getByteStreamOpen().getAsyncId();
            case BYTE_STREAM_WRITER_WRITE -> event.getByteStreamWriterWrite().getAsyncId();
            case BYTE_STREAM_WRITER_CLOSE -> event.getByteStreamWriterClose().getAsyncId();
            case SEND_FILE -> event.getSendFile().getAsyncId();
            case TEXT_STREAM_READER_READ_ALL -> event.getTextStreamReaderReadAll().getAsyncId();
            case TEXT_STREAM_OPEN -> event.getTextStreamOpen().getAsyncId();
            case TEXT_STREAM_WRITER_WRITE -> event.getTextStreamWriterWrite().getAsyncId();
            case TEXT_STREAM_WRITER_CLOSE -> event.getTextStreamWriterClose().getAsyncId();
            case SEND_TEXT -> event.getSendText().getAsyncId();
            case SEND_BYTES -> event.getSendBytes().getAsyncId();
            case PUBLISH_DATA_TRACK -> event.getPublishDataTrack().getAsyncId();
            case SIMULATE_SCENARIO -> event.getSimulateScenario().getAsyncId();
            case DEFINE_SCHEMA -> event.getDefineSchema().getAsyncId();
            case GET_SCHEMA -> event.getGetSchema().getAsyncId();
            case NEW_CAPTURE_SOURCE -> event.getNewCaptureSource().getAsyncId();
            case JOIN_CAPTURE -> event.getJoinCapture().getAsyncId();
            case PREPARE_CONNECTION -> event.getPrepareConnection().getAsyncId();
            default -> 0L;
        };
    }

    private void handleLogs(LogBatch batch) {
        boolean rtcDebug = isRtcDebugEnabled();
        for (LogRecord record : batch.getRecordsList()) {
            LogLevel level = record.getLevel();
            String target = record.getTarget();
            boolean rtcTarget = "libwebrtc".equals(target) || target.startsWith("livekit");
            if (!rtcDebug && rtcTarget
                    && (level == LogLevel.LOG_DEBUG || level == LogLevel.LOG_TRACE)) {
                continue;
            }
            Logger logger = LoggerFactory.getLogger(
                    target.isEmpty() ? "io.github.kongweiguang.livekit.rtc.native" : "io.github.kongweiguang.livekit.rtc.native." + target);
            String location = record.hasModulePath()
                    ? record.getModulePath()
                    : (record.hasFile() ? record.getFile() : "");
            int line = record.hasLine() ? record.getLine() : 0;
            String formatted = target + ":" + line + ":" + location + " - " + record.getMessage();
            if (level == null) {
                logger.info(formatted);
                continue;
            }
            switch (level) {
                case LOG_ERROR -> logger.error(formatted);
                case LOG_WARN -> logger.warn(formatted);
                case LOG_INFO -> logger.info(formatted);
                case LOG_DEBUG -> logger.debug(formatted);
                case LOG_TRACE -> logger.trace(formatted);
                default -> logger.info(formatted);
            }
        }
    }

    private static boolean isRtcDebugEnabled() {
        String raw = System.getenv("LIVEKIT_RTC_DEBUG");
        if (raw == null) {
            return false;
        }
        String value = raw.trim();
        return "true".equalsIgnoreCase(value) || "1".equals(value);
    }
}
