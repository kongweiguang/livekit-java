/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import com.sun.jna.Native;
import com.sun.jna.ptr.ByReference;
import java.util.Objects;

/**
 * Out-parameter carrier for a C {@code size_t*} ({@code size_t* res_len} in
 * {@code livekit_ffi_request}).
 *
 * <p>Reads and writes the full pointer width of the current platform so the
 * out-parameter is 64-bit on Windows x64 (LLP64) as well as Linux/macOS
 * (LP64), instead of relying on 32-bit {@code IntByReference}.
 */
public final class SizeTByReference extends ByReference {

    public SizeTByReference() {
        this(SizeT.ZERO);
    }

    public SizeTByReference(SizeT value) {
        super(Native.SIZE_T_SIZE);
        setValue(value);
    }

    public SizeT getValue() {
        if (Native.SIZE_T_SIZE == 8) {
            return new SizeT(getPointer().getLong(0));
        }
        return new SizeT(Integer.toUnsignedLong(getPointer().getInt(0)));
    }

    public void setValue(SizeT value) {
        Objects.requireNonNull(value, "value");
        long raw = value.longValue();
        if (Native.SIZE_T_SIZE == 8) {
            getPointer().setLong(0, raw);
        } else {
            getPointer().setInt(0, (int) raw);
        }
    }
}
