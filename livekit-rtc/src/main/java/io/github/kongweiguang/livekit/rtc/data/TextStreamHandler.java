/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

/**
 * Callback invoked when a remote participant opens a text stream on a topic
 * registered through {@code Room.registerTextStreamHandler}.
 */
@FunctionalInterface
public interface TextStreamHandler {

    /**
     * Handles an incoming text stream.
     *
     * @param reader the stream reader; the handler owns consuming or closing it
     * @param participantIdentity identity of the participant that opened the stream
     */
    void handle(TextStreamReader reader, String participantIdentity);
}
