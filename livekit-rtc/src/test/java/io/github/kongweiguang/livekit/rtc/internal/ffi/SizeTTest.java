/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class SizeTTest {

    @Test
    void zeroAndSmallValuesFitInInt() {
        assertThat(SizeT.ZERO.toIntExact()).isZero();
        assertThat(new SizeT(0).toIntExact()).isZero();
        assertThat(new SizeT(1).toIntExact()).isEqualTo(1);
        assertThat(new SizeT(48_000).toIntExact()).isEqualTo(48_000);
        assertThat(SizeT.SIZE).isEqualTo(com.sun.jna.Native.SIZE_T_SIZE);
    }

    @Test
    void integerMaxValueIsAccepted() {
        SizeT max = new SizeT(Integer.MAX_VALUE);
        assertThat(max.toIntExact()).isEqualTo(Integer.MAX_VALUE);
        assertThat(max.longValue()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    void valuesAboveIntegerMaxValueThrowOnExactNarrowing() {
        SizeT tooLarge = new SizeT((long) Integer.MAX_VALUE + 1L);
        assertThat(tooLarge.longValue()).isEqualTo((long) Integer.MAX_VALUE + 1L);
        assertThatThrownBy(tooLarge::toIntExact)
                .isInstanceOf(ArithmeticException.class)
                .hasMessageContaining("size_t");
        assertThatThrownBy(() -> new SizeT(-1L).toIntExact())
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    void sizeTByReferenceRoundTripsFullPointerWidth() {
        SizeTByReference ref = new SizeTByReference();
        assertThat(ref.getValue()).isEqualTo(SizeT.ZERO);

        long large = (long) Integer.MAX_VALUE + 123_456L;
        ref.setValue(new SizeT(large));
        assertThat(ref.getValue().longValue()).isEqualTo(large);

        ref.setValue(SizeT.ZERO);
        assertThat(ref.getValue().toIntExact()).isZero();

        SizeTByReference preset = new SizeTByReference(new SizeT(4096));
        assertThat(preset.getValue().toIntExact()).isEqualTo(4096);
        preset.setValue(new SizeT(8192));
        assertThat(preset.getValue().toIntExact()).isEqualTo(8192);
    }
}
