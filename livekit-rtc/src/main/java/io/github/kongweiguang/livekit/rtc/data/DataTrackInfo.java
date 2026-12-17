/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.data;

/**
 * Immutable metadata describing a published data track.
 *
 * @param sid SFU-assigned track identifier (may change on reconnect)
 * @param name publisher-assigned stable track name
 * @param usesE2ee whether frames sent on this track use end-to-end encryption
 */
public record DataTrackInfo(String sid, String name, boolean usesE2ee) {

    public DataTrackInfo {
        sid = sid == null ? "" : sid;
        name = name == null ? "" : name;
    }
}
