/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import com.sun.jna.IntegerType;
import com.sun.jna.Native;

/**
 * Unsigned C {@code size_t} mapped to JNA without {@link com.sun.jna.NativeLong}.
 *
 * <p>{@code NativeLong} is 32-bit on Windows x64 (LLP64) while Rust's
 * {@code usize}/{@code size_t} is 64-bit there, which would truncate lengths
 * and corrupt the FFI ABI. Using {@link Native#SIZE_T_SIZE} keeps Java and
 * native widths identical on Windows x64, Linux and macOS.
 */
public final class SizeT extends IntegerType {

    private static final long serialVersionUID = 1L;

    /** Width of a native {@code size_t} in bytes for the current JVM. */
    public static final int SIZE = Native.SIZE_T_SIZE;

    /** Shared immutable zero value to avoid allocations on common read paths. */
    public static final SizeT ZERO = new SizeT(0L);

    public SizeT() {
        this(0L);
    }

    public SizeT(long value) {
        super(Native.SIZE_T_SIZE, value, true);
    }

    /**
     * Narrows this unsigned size to a non-negative Java array/buffer length.
     *
     * @return the value as an {@code int} in {@code [0, Integer.MAX_VALUE]}
     * @throws ArithmeticException if the value exceeds {@code Integer.MAX_VALUE}
     *                             or represents a negative signed long
     */
    public int toIntExact() {
        long value = longValue();
        if (value < 0L || value > Integer.MAX_VALUE) {
            throw new ArithmeticException(
                    "size_t value " + Long.toUnsignedString(value) + " does not fit in a non-negative Java int");
        }
        return (int) value;
    }
}
