/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import java.util.List;
import java.util.Objects;

/**
 * Immutable STUN/TURN server definition for {@link RtcConfiguration}.
 *
 * @param urls non-null list of ICE server URLs (defensively copied)
 * @param username optional credential username
 * @param password optional credential password
 */
public record IceServer(List<String> urls, String username, String password) {

    public IceServer {
        Objects.requireNonNull(urls, "urls");
        urls = List.copyOf(urls);
    }

    /** Creates a credential-less ICE server for one or more URLs. */
    public static IceServer of(String... urls) {
        Objects.requireNonNull(urls, "urls");
        return new IceServer(List.of(urls), null, null);
    }

    /** Creates a credential-less ICE server from a URL list. */
    public static IceServer of(List<String> urls) {
        return new IceServer(urls, null, null);
    }

    /** Creates an ICE server with credentials for one or more URLs. */
    public static IceServer withCredentials(
            List<String> urls, String username, String password) {
        return new IceServer(urls, username, password);
    }

    /** Creates an ICE server with credentials for a single URL. */
    public static IceServer withCredentials(String url, String username, String password) {
        Objects.requireNonNull(url, "url");
        return new IceServer(List.of(url), username, password);
    }
}
