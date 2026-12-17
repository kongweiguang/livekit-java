/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.e2ee;

/**
 * State reported for a participant's end-to-end encryption pipeline.
 *
 * <p>Matches {@code livekit.proto.EncryptionState} in {@code e2ee.proto}.
 */
public enum EncryptionState {
    NEW,
    OK,
    ENCRYPTION_FAILED,
    DECRYPTION_FAILED,
    MISSING_KEY,
    KEY_RATCHETED,
    INTERNAL_ERROR
}
