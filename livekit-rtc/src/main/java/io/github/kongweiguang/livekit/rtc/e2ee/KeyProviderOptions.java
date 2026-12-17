/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.e2ee;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable key provider configuration for end-to-end encryption.
 *
 * <p>Defaults mirror the Python SDK: a 16-byte ratchet salt, ratchet window
 * of 16, failure tolerance of {@code -1} (unlimited), key ring size of 16 and
 * PBKDF2 key derivation. Byte arrays are defensively copied on the way in and
 * out, and {@link #toString()} never includes key or salt material so secrets
 * cannot leak into logs or exception messages.
 */
public final class KeyProviderOptions {

    public static final int DEFAULT_RATCHET_WINDOW_SIZE = 16;
    public static final int DEFAULT_FAILURE_TOLERANCE = -1;
    public static final int DEFAULT_KEY_RING_SIZE = 16;

    private static final byte[] DEFAULT_RATCHET_SALT =
            "LKFrameEncryptionKey".getBytes(StandardCharsets.US_ASCII);

    private static final KeyProviderOptions DEFAULTS = builder().build();

    private final byte[] sharedKey;
    private final byte[] ratchetSalt;
    private final int ratchetWindowSize;
    private final int failureTolerance;
    private final int keyRingSize;
    private final KeyDerivationFunction keyDerivationFunction;

    private KeyProviderOptions(Builder builder) {
        this.sharedKey = builder.sharedKey == null ? null : builder.sharedKey.clone();
        this.ratchetSalt = builder.ratchetSalt.clone();
        this.ratchetWindowSize = builder.ratchetWindowSize;
        this.failureTolerance = builder.failureTolerance;
        this.keyRingSize = builder.keyRingSize;
        this.keyDerivationFunction = builder.keyDerivationFunction;
    }

    /** Returns the immutable defaults instance. */
    public static KeyProviderOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Defensive copy of the shared key, or {@code null} when unset.
     */
    public byte[] sharedKey() {
        return sharedKey == null ? null : sharedKey.clone();
    }

    public boolean hasSharedKey() {
        return sharedKey != null;
    }

    /** Defensive copy of the ratchet salt. */
    public byte[] ratchetSalt() {
        return ratchetSalt.clone();
    }

    public int ratchetWindowSize() {
        return ratchetWindowSize;
    }

    public int failureTolerance() {
        return failureTolerance;
    }

    public int keyRingSize() {
        return keyRingSize;
    }

    public KeyDerivationFunction keyDerivationFunction() {
        return keyDerivationFunction;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof KeyProviderOptions that)) {
            return false;
        }
        return ratchetWindowSize == that.ratchetWindowSize
                && failureTolerance == that.failureTolerance
                && keyRingSize == that.keyRingSize
                && keyDerivationFunction == that.keyDerivationFunction
                && Arrays.equals(sharedKey, that.sharedKey)
                && Arrays.equals(ratchetSalt, that.ratchetSalt);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(
                ratchetWindowSize, failureTolerance, keyRingSize, keyDerivationFunction);
        result = 31 * result + Arrays.hashCode(sharedKey);
        result = 31 * result + Arrays.hashCode(ratchetSalt);
        return result;
    }

    /** Redacted description: never includes key or salt bytes. */
    @Override
    public String toString() {
        return "KeyProviderOptions{sharedKeyConfigured=" + (sharedKey != null)
                + ", ratchetSaltLength=" + ratchetSalt.length
                + ", ratchetWindowSize=" + ratchetWindowSize
                + ", failureTolerance=" + failureTolerance
                + ", keyRingSize=" + keyRingSize
                + ", keyDerivationFunction=" + keyDerivationFunction
                + '}';
    }

    /** Fluent builder for {@link KeyProviderOptions}. */
    public static final class Builder {

        private byte[] sharedKey;
        private byte[] ratchetSalt = DEFAULT_RATCHET_SALT.clone();
        private int ratchetWindowSize = DEFAULT_RATCHET_WINDOW_SIZE;
        private int failureTolerance = DEFAULT_FAILURE_TOLERANCE;
        private int keyRingSize = DEFAULT_KEY_RING_SIZE;
        private KeyDerivationFunction keyDerivationFunction = KeyDerivationFunction.PBKDF2;

        private Builder() {
        }

        public Builder sharedKey(byte[] sharedKey) {
            this.sharedKey = sharedKey == null ? null : sharedKey.clone();
            return this;
        }

        public Builder ratchetSalt(byte[] ratchetSalt) {
            Objects.requireNonNull(ratchetSalt, "ratchetSalt");
            if (ratchetSalt.length == 0) {
                throw new IllegalArgumentException("ratchetSalt must not be empty");
            }
            this.ratchetSalt = ratchetSalt.clone();
            return this;
        }

        public Builder ratchetWindowSize(int ratchetWindowSize) {
            if (ratchetWindowSize < 0) {
                throw new IllegalArgumentException(
                        "ratchetWindowSize must be non-negative: " + ratchetWindowSize);
            }
            this.ratchetWindowSize = ratchetWindowSize;
            return this;
        }

        public Builder failureTolerance(int failureTolerance) {
            if (failureTolerance < -1) {
                throw new IllegalArgumentException(
                        "failureTolerance must be >= -1: " + failureTolerance);
            }
            this.failureTolerance = failureTolerance;
            return this;
        }

        public Builder keyRingSize(int keyRingSize) {
            if (keyRingSize <= 0) {
                throw new IllegalArgumentException(
                        "keyRingSize must be positive: " + keyRingSize);
            }
            this.keyRingSize = keyRingSize;
            return this;
        }

        public Builder keyDerivationFunction(KeyDerivationFunction keyDerivationFunction) {
            this.keyDerivationFunction =
                    Objects.requireNonNull(keyDerivationFunction, "keyDerivationFunction");
            return this;
        }

        public KeyProviderOptions build() {
            return new KeyProviderOptions(this);
        }
    }
}
