/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import java.util.Objects;

/**
 * A received user data packet.
 *
 * <p>The payload is copied both on construction and on every {@link #data()}
 * access so callers can never mutate a shared buffer or the native memory
 * snapshot.
 */
public final class DataPacket {

    private final byte[] data;
    private final DataPacketKind kind;
    private final RemoteParticipant participant;
    private final String topic;

    public DataPacket(
            byte[] data,
            DataPacketKind kind,
            RemoteParticipant participant,
            String topic) {
        this.data = Objects.requireNonNull(data, "data").clone();
        this.kind = Objects.requireNonNull(kind, "kind");
        this.participant = participant;
        this.topic = topic;
    }

    public byte[] data() {
        return data.clone();
    }

    public DataPacketKind kind() {
        return kind;
    }

    /** Sender participant, or {@code null} for packets sent by a server SDK. */
    public RemoteParticipant participant() {
        return participant;
    }

    /** Application topic, or {@code null} when the sender omitted it. */
    public String topic() {
        return topic;
    }

    @Override
    public String toString() {
        return "DataPacket{kind=" + kind
                + ", topic=" + topic
                + ", length=" + data.length
                + ", participant=" + (participant == null ? "null" : participant.identity())
                + '}';
    }
}
