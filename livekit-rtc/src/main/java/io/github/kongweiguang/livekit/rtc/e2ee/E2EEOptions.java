/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.e2ee;

import io.github.kongweiguang.livekit.rtc.RoomOptionsExtension;
import java.util.Objects;

/**
 * End-to-end encryption options attached to {@code RoomOptions}.
 *
 * <p>Defaults mirror the Python SDK: GCM encryption with default
 * {@link KeyProviderOptions}. The nested key provider options never expose
 * key material through {@link #toString()}.
 */
public final class E2EEOptions implements RoomOptionsExtension {

    private static final E2EEOptions DEFAULTS =
            new E2EEOptions(EncryptionType.GCM, KeyProviderOptions.defaults());

    private final EncryptionType encryptionType;
    private final KeyProviderOptions keyProviderOptions;

    public E2EEOptions(EncryptionType encryptionType, KeyProviderOptions keyProviderOptions) {
        this.encryptionType =
                Objects.requireNonNull(encryptionType, "encryptionType");
        this.keyProviderOptions =
                Objects.requireNonNull(keyProviderOptions, "keyProviderOptions");
    }

    public E2EEOptions(EncryptionType encryptionType) {
        this(encryptionType, KeyProviderOptions.defaults());
    }

    public E2EEOptions(KeyProviderOptions keyProviderOptions) {
        this(EncryptionType.GCM, keyProviderOptions);
    }

    /** Returns the immutable defaults instance (GCM + default provider options). */
    public static E2EEOptions defaults() {
        return DEFAULTS;
    }

    public EncryptionType encryptionType() {
        return encryptionType;
    }

    public KeyProviderOptions keyProviderOptions() {
        return keyProviderOptions;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof E2EEOptions that)) {
            return false;
        }
        return encryptionType == that.encryptionType
                && keyProviderOptions.equals(that.keyProviderOptions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(encryptionType, keyProviderOptions);
    }

    @Override
    public String toString() {
        return "E2EEOptions{encryptionType=" + encryptionType
                + ", keyProviderOptions=" + keyProviderOptions
                + '}';
    }
}
