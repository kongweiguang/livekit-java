/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.e2ee;

/**
 * End-to-end encryption scheme used for published/subscribed media tracks.
 *
 * <p>Matches {@code livekit.proto.EncryptionType} in {@code e2ee.proto}.
 */
public enum EncryptionType {
    NONE,
    GCM,
    CUSTOM
}
