/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

/**
 * Callback invoked when a remote participant opens a byte stream on a topic
 * registered through {@code Room.registerByteStreamHandler}.
 */
@FunctionalInterface
public interface ByteStreamHandler {

    /**
     * Handles an incoming byte stream.
     *
     * @param reader the stream reader; the handler owns consuming or closing it
     * @param participantIdentity identity of the participant that opened the stream
     */
    void handle(ByteStreamReader reader, String participantIdentity);
}
