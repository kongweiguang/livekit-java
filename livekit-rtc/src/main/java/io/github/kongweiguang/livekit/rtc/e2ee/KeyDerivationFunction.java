/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.e2ee;

/**
 * Key derivation function used to derive frame encryption keys from the
 * shared key.
 *
 * <p>Matches {@code livekit.proto.KeyDerivationFunction} in {@code e2ee.proto}.
 */
public enum KeyDerivationFunction {
    PBKDF2,
    HKDF
}
