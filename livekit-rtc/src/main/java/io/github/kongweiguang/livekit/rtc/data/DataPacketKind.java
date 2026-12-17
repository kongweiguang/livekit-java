/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

/** Delivery guarantee for a published or received data packet. */
public enum DataPacketKind {
    LOSSY,
    RELIABLE
}
