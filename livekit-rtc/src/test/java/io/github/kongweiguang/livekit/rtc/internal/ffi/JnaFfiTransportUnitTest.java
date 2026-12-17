/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;
import com.sun.jna.ptr.PointerByReference;
import io.github.kongweiguang.livekit.rtc.FfiException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

class JnaFfiTransportUnitTest {

    @Test
    void nativeBufferAllocatesCopiesReadsAndClosesSafely() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        JnaFfiTransport transport = new JnaFfiTransport(fake);

        NativeBuffer buffer = transport.allocateBuffer(new byte[] {1, 2, 3});
        assertThat(buffer.length()).isEqualTo(3);
        assertThat(buffer.address()).isNotZero();
        assertThat(transport.readMemory(buffer.address(), 3)).containsExactly(1, 2, 3);
        buffer.close();
        buffer.close();
        assertThatThrownBy(buffer::address).isInstanceOf(IllegalStateException.class);

        NativeBuffer empty = transport.allocateBuffer(new byte[0]);
        assertThat(empty.length()).isZero();
        assertThat(empty.address()).isNotZero();
        assertThat(transport.readMemory(empty.address(), 0)).isEmpty();
        assertThat(transport.readMemory(0L, 0)).isEmpty();
        empty.close();

        assertThatThrownBy(() -> transport.readMemory(1L, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> transport.readMemory(0L, 2))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void initializeEncodesRustBoolAsOneByte() {
        FakeLiveKitFfi trueFake = new FakeLiveKitFfi();
        JnaFfiTransport trueTransport = new JnaFfiTransport(trueFake);
        trueTransport.initialize(raw -> { }, true, "java", "0.1.0-SNAPSHOT");
        assertThat(trueFake.initializeCalls).isEqualTo(1);
        assertThat(trueFake.captureLogs).isEqualTo((byte) 1);
        assertThat(trueFake.sdk).isEqualTo("java");
        assertThat(trueFake.sdkVersion).isEqualTo("0.1.0-SNAPSHOT");

        FakeLiveKitFfi falseFake = new FakeLiveKitFfi();
        JnaFfiTransport falseTransport = new JnaFfiTransport(falseFake);
        falseTransport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");
        assertThat(falseFake.captureLogs).isEqualTo((byte) 0);
    }

    @Test
    void requestCopiesBytesAndAlwaysDropsResponseHandle() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        fake.responseBytes = new byte[] {10, 20, 30};
        fake.requestHandleId = 77L;
        JnaFfiTransport transport = new JnaFfiTransport(fake);
        transport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");

        byte[] request = new byte[] {1, 2, 3};
        byte[] response = transport.request(request);

        assertThat(response).containsExactly(10, 20, 30);
        assertThat(fake.lastRequestBytes).containsExactly(1, 2, 3);
        assertThat(fake.lastRequestLength).isEqualTo(3L);
        assertThat(Pointer.nativeValue(fake.lastRequestPointer)).isNotZero();
        assertThat(fake.droppedHandles).containsExactly(77L);
    }

    @Test
    void emptyRequestStillPassesNonNullNativePointer() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        fake.responseBytes = new byte[] {9};
        fake.requestHandleId = 11L;
        JnaFfiTransport transport = new JnaFfiTransport(fake);
        transport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");

        byte[] response = transport.request(new byte[0]);

        assertThat(response).containsExactly(9);
        assertThat(fake.lastRequestPointer).isNotNull();
        assertThat(Pointer.nativeValue(fake.lastRequestPointer)).isNotZero();
        assertThat(fake.lastRequestLength).isZero();
        assertThat(fake.lastRequestBytes).isEmpty();
        assertThat(fake.droppedHandles).containsExactly(11L);
    }

    @Test
    void invalidHandleThrowsFfiExceptionWithoutDroppingHandle() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        fake.requestHandleId = 0L;
        fake.responseBytes = new byte[] {1};
        JnaFfiTransport transport = new JnaFfiTransport(fake);
        transport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");

        assertThatThrownBy(() -> transport.request(new byte[] {1}))
                .isInstanceOf(FfiException.class)
                .hasMessageContaining("INVALID_HANDLE");
        assertThat(fake.droppedHandles).isEmpty();
    }

    @Test
    void responseHandleIsDroppedWhenResponseLengthIsOutOfRange() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        fake.requestHandleId = 88L;
        fake.responseLengthOverride = (long) Integer.MAX_VALUE + 1L;
        fake.responsePointerNull = true;
        JnaFfiTransport transport = new JnaFfiTransport(fake);
        transport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");

        assertThatThrownBy(() -> transport.request(new byte[] {1}))
                .isInstanceOf(FfiException.class)
                .hasMessageContaining("out-of-range");
        assertThat(fake.droppedHandles).containsExactly(88L);
    }

    @Test
    void responseHandleIsDroppedWhenNonNullLengthHasNullPointer() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        fake.requestHandleId = 99L;
        fake.responseLengthOverride = 4L;
        fake.responsePointerNull = true;
        JnaFfiTransport transport = new JnaFfiTransport(fake);
        transport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");

        assertThatThrownBy(() -> transport.request(new byte[] {1}))
                .isInstanceOf(FfiException.class)
                .hasMessageContaining("null response pointer");
        assertThat(fake.droppedHandles).containsExactly(99L);
    }

    @Test
    void dropHandleMapsNativeByteToBooleanAndIgnoresZero() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        JnaFfiTransport transport = new JnaFfiTransport(fake);

        assertThat(transport.dropHandle(0L)).isFalse();
        assertThat(fake.dropCalls).isZero();

        fake.dropReturnByte = (byte) 1;
        assertThat(transport.dropHandle(42L)).isTrue();
        assertThat(fake.dropCalls).isEqualTo(1);
        assertThat(fake.lastDroppedHandle).isEqualTo(42L);

        fake.dropReturnByte = (byte) 0;
        assertThat(transport.dropHandle(43L)).isFalse();
        assertThat(fake.dropCalls).isEqualTo(2);

        // Defense-in-depth: after dispose the transport must not touch native code.
        transport.dispose();
        assertThat(transport.dropHandle(44L)).isFalse();
        assertThat(fake.dropCalls).isEqualTo(2);
    }

    @Test
    void callbackCopiesBytesAndSwallowsConsumerExceptions() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        JnaFfiTransport transport = new JnaFfiTransport(fake);
        List<byte[]> received = new ArrayList<>();
        Consumer<byte[]> throwingConsumer = payload -> {
            received.add(payload);
            throw new IllegalStateException("consumer failure must not escape callback");
        };
        transport.initialize(throwingConsumer, true, "java", "0.1.0-SNAPSHOT");
        assertThat(fake.callback).isNotNull();

        Memory nativeEvent = new Memory(4);
        nativeEvent.write(0, new byte[] {5, 6, 7, 8}, 0, 4);

        assertThatCode(() -> fake.callback.invoke(nativeEvent, new SizeT(3))).doesNotThrowAnyException();
        assertThat(received).hasSize(1);
        assertThat(received.get(0)).containsExactly(5, 6, 7);

        // Mutating native memory afterwards must not affect the already delivered copy.
        nativeEvent.write(0, new byte[] {9}, 0, 1);
        assertThat(received.get(0)).containsExactly(5, 6, 7);

        assertThatCode(() -> fake.callback.invoke(nativeEvent, new SizeT((long) Integer.MAX_VALUE + 1L)))
                .doesNotThrowAnyException();
        assertThatCode(() -> fake.callback.invoke(null, new SizeT(4))).doesNotThrowAnyException();
        assertThat(received).hasSize(1);
    }

    @Test
    void disposeIsIdempotentAndLifecycleGuardsHold() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        JnaFfiTransport transport = new JnaFfiTransport(fake);

        assertThatThrownBy(() -> transport.request(new byte[] {1}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not initialized");
        transport.dispose();
        transport.dispose();
        assertThat(fake.disposeCalls).isZero();

        FakeLiveKitFfi initializedFake = new FakeLiveKitFfi();
        JnaFfiTransport initializedTransport = new JnaFfiTransport(initializedFake);
        initializedTransport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");
        assertThatThrownBy(() -> initializedTransport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already initialized");

        initializedTransport.dispose();
        initializedTransport.dispose();
        assertThat(initializedFake.disposeCalls).isEqualTo(1);
        assertThatThrownBy(() -> initializedTransport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("disposed");
        assertThatThrownBy(() -> initializedTransport.request(new byte[] {1}))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void failedInitializeDoesNotPoisonTransport() {
        FakeLiveKitFfi fake = new FakeLiveKitFfi();
        fake.initializeFailure = new IllegalStateException("native init failed");
        JnaFfiTransport transport = new JnaFfiTransport(fake);

        assertThatThrownBy(() -> transport.initialize(raw -> { }, true, "java", "0.1.0-SNAPSHOT"))
                .isSameAs(fake.initializeFailure);
        assertThat(fake.initializeCalls).isEqualTo(1);

        fake.initializeFailure = null;
        transport.initialize(raw -> { }, false, "java", "0.1.0-SNAPSHOT");
        assertThat(fake.initializeCalls).isEqualTo(2);
        assertThat(fake.captureLogs).isEqualTo((byte) 0);
    }

    private static final class FakeLiveKitFfi implements LiveKitFfi {

        LiveKitFfi.FfiEventCallback callback;
        byte captureLogs;
        String sdk;
        String sdkVersion;
        int initializeCalls;
        int disposeCalls;
        int dropCalls;
        long lastDroppedHandle;
        byte dropReturnByte = 1;
        RuntimeException initializeFailure;

        long requestHandleId = 77L;
        byte[] responseBytes = new byte[0];
        Long responseLengthOverride;
        boolean responsePointerNull;
        Pointer lastRequestPointer;
        long lastRequestLength = -1;
        byte[] lastRequestBytes;
        private Memory pinnedResponseMemory;
        final List<Long> droppedHandles = new ArrayList<>();

        @Override
        public void livekit_ffi_initialize(
                FfiEventCallback callback, byte captureLogs, String sdk, String sdkVersion) {
            this.callback = callback;
            this.captureLogs = captureLogs;
            this.sdk = sdk;
            this.sdkVersion = sdkVersion;
            this.initializeCalls++;
            if (initializeFailure != null) {
                throw initializeFailure;
            }
        }

        @Override
        public long livekit_ffi_request(
                Pointer data, SizeT len, PointerByReference resPtr, SizeTByReference resLen) {
            this.lastRequestPointer = data;
            this.lastRequestLength = len.longValue();
            this.lastRequestBytes = len.longValue() == 0
                    ? new byte[0]
                    : data.getByteArray(0, len.toIntExact());

            if (responseBytes != null) {
                pinnedResponseMemory = new Memory(Math.max(1, responseBytes.length));
                if (responseBytes.length > 0) {
                    pinnedResponseMemory.write(0, responseBytes, 0, responseBytes.length);
                }
                resPtr.setValue(responsePointerNull ? null : pinnedResponseMemory);
                resLen.setValue(new SizeT(responseBytes.length));
            }
            if (responseLengthOverride != null) {
                resLen.setValue(new SizeT(responseLengthOverride));
            }
            if (responsePointerNull) {
                resPtr.setValue(null);
            }
            return requestHandleId;
        }

        @Override
        public byte livekit_ffi_drop_handle(long handleId) {
            this.dropCalls++;
            this.lastDroppedHandle = handleId;
            this.droppedHandles.add(handleId);
            return dropReturnByte;
        }

        @Override
        public void livekit_ffi_dispose() {
            this.disposeCalls++;
        }
    }
}
