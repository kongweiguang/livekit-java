/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

/**
 * Options controlling incoming data stream handling for a room.
 *
 * @param maxPayloadByteLength maximum decompressed payload size accepted for a
 *     single incoming stream; {@code null} means use the native FFI default
 */
public record DataStreamOptions(Long maxPayloadByteLength) {

    public DataStreamOptions {
        if (maxPayloadByteLength != null && maxPayloadByteLength < 0L) {
            throw new IllegalArgumentException("maxPayloadByteLength must be non-negative");
        }
    }

    /** Returns options that defer every limit to the native FFI defaults. */
    public static DataStreamOptions defaults() {
        return new DataStreamOptions(null);
    }

    /** Convenience factory for a single payload-size limit. */
    public static DataStreamOptions of(long maxPayloadByteLength) {
        return new DataStreamOptions(maxPayloadByteLength);
    }
}
