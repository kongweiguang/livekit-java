/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Minimal pure-JDK HS256 JWT generator for local LiveKit dev servers.
 *
 * <p>It deliberately avoids any JWT library dependency so the examples module
 * can demonstrate connecting to {@code livekit-server --dev} with only the JDK.
 * The generated token grants room join, publish, subscribe, data publish and
 * own-metadata update permissions for the requested room and identity.
 */
public final class DevAccessToken {

    private static final Base64.Encoder BASE64_URL =
            Base64.getUrlEncoder().withoutPadding();
    private static final String HEADER =
            encode("{\"alg\":\"HS256\",\"typ\":\"JWT\"}");

    private DevAccessToken() {
    }

    /** Generates a dev token using the identity as the display name. */
    public static String generate(
            String apiKey, String apiSecret, String roomName, String identity) {
        return generate(apiKey, apiSecret, roomName, identity, identity);
    }

    /** Generates a dev token with the given display name and default grants. */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name) {
        return generate(apiKey, apiSecret, roomName, identity, name, true, true, true);
    }

    /** Generates a dev token with explicit publish/subscribe/data grants. */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name,
            boolean canPublish,
            boolean canSubscribe,
            boolean canPublishData) {
        Objects.requireNonNull(apiKey, "apiKey");
        Objects.requireNonNull(apiSecret, "apiSecret");
        Objects.requireNonNull(roomName, "roomName");
        Objects.requireNonNull(identity, "identity");
        long now = Instant.now().getEpochSecond();
        StringBuilder payload = new StringBuilder(256);
        payload.append('{')
                .append("\"iss\":\"").append(escape(apiKey)).append("\",")
                .append("\"sub\":\"").append(escape(identity)).append("\",");
        if (name != null && !name.isEmpty()) {
            payload.append("\"name\":\"").append(escape(name)).append("\",");
        }
        payload.append("\"nbf\":").append(now - 5).append(',')
                .append("\"exp\":").append(now + 3600).append(',')
                .append("\"video\":{")
                .append("\"room\":\"").append(escape(roomName)).append("\",")
                .append("\"roomJoin\":true,")
                .append("\"canPublish\":").append(canPublish).append(',')
                .append("\"canSubscribe\":").append(canSubscribe).append(',')
                .append("\"canPublishData\":").append(canPublishData).append(',')
                .append("\"canUpdateOwnMetadata\":true")
                .append("}}");
        String signingInput = HEADER + "." + encode(payload.toString());
        byte[] signature = sign(signingInput, apiSecret);
        return signingInput + "." + BASE64_URL.encodeToString(signature);
    }

    private static byte[] sign(String signingInput, String apiSecret) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(
                    apiSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("Failed to sign LiveKit dev token", e);
        }
    }

    private static String encode(String value) {
        return BASE64_URL.encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String escape(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> {
                    if (c < 0x20) {
                        escaped.append(String.format("\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.toString();
    }
}
