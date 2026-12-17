/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

/**
 * User-supplied frame processor that can transform media frames inside a
 * stream and receive lifecycle metadata about the stream's room context and
 * refreshed credentials.
 *
 * <p>Matches Python's {@code FrameProcessor}: streams only invoke
 * {@link #process(Object)} while {@link #isEnabled()} is true and isolate
 * processor exceptions by passing the original frame through. Lifecycle hooks
 * default to no-ops; {@link #close()} is invoked by streams configured with
 * {@code autoCloseFrameProcessor}.
 *
 * @param <T> media frame type ({@link AudioFrame} for audio streams)
 */
public abstract class FrameProcessor<T> implements AutoCloseable {

    private volatile boolean enabled = true;

    /** Whether processing is currently enabled for frames passing through. */
    public boolean isEnabled() {
        return enabled;
    }

    /** Enables or disables frame processing without closing the processor. */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * Transforms one frame. Returning the input instance passes it through
     * unchanged; returning a new instance replaces it in the stream.
     */
    public abstract T process(T frame);

    /** Called when the backing stream attaches to a room/publication context. */
    public void onStreamInfoUpdated(
            String roomName, String participantIdentity, String publicationSid) {
    }

    /** Called when the backing track leaves its room context. */
    public void onStreamInfoCleared() {
    }

    /** Called when room credentials are refreshed or attached. */
    public void onCredentialsUpdated(String token, String url) {
    }

    /** Called when the track leaves its room context and credentials clear. */
    public void onCredentialsCleared() {
    }

    /** Releases processor resources; default is a no-op. */
    @Override
    public void close() {
    }
}
