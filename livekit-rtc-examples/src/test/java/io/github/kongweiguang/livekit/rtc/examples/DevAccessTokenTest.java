/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class DevAccessTokenTest {

    private static final Pattern NBF = Pattern.compile("\\\"nbf\\\":(\\d+)");
    private static final Pattern EXP = Pattern.compile("\\\"exp\\\":(\\d+)");

    @Test
    void rejectsNullEmptyAndWhitespaceOnlyRequiredValues() {
        assertBlankRejected(null, "secret", "room", "identity", "apiKey");
        assertBlankRejected(" ", "secret", "room", "identity", "apiKey");
        assertBlankRejected("key", "", "room", "identity", "apiSecret");
        assertBlankRejected("key", "\t", "room", "identity", "apiSecret");
        assertBlankRejected("key", "secret", null, "identity", "room");
        assertBlankRejected("key", "secret", " ", "identity", "room");
        assertBlankRejected("key", "secret", "room", "", "identity");
        assertBlankRejected("key", "secret", "room", " ", "identity");
    }

    @Test
    void ttlMustBePositiveAndRepresentable() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate("key", "secret", "room", "id", 0))
                .withMessage("ttlSeconds must be positive");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate("key", "secret", "room", "id", -1))
                .withMessage("ttlSeconds must be positive");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate(
                        "key", "secret", "room", "id", Long.MAX_VALUE))
                .withMessageContaining("ttlSeconds is too large");
    }

    @Test
    void explicitTtlIsEncodedInPayload() {
        String payload = payload(DevAccessToken.generate(
                "key", "secret", "room", "identity", "display", 120));

        assertThat(longValue(EXP, payload) - longValue(NBF, payload)).isEqualTo(125);
        assertThat(payload).contains("\"iss\":\"key\"")
                .contains("\"sub\":\"identity\"")
                .contains("\"name\":\"display\"")
                .contains("\"room\":\"room\"")
                .contains("\"roomJoin\":true")
                .contains("\"canPublish\":true")
                .contains("\"canSubscribe\":true")
                .contains("\"canPublishData\":true");
    }

    @Test
    void defaultTtlAndExplicitGrantsRemainCompatible() {
        String defaultPayload = payload(DevAccessToken.generate(
                "key", "secret", "room", "identity"));
        assertThat(longValue(EXP, defaultPayload) - longValue(NBF, defaultPayload))
                .isEqualTo(3605);

        String restricted = payload(DevAccessToken.generate(
                "key", "secret", "room", "identity", null, false, true, false, 60));
        assertThat(restricted).doesNotContain("\"name\"")
                .contains("\"canPublish\":false")
                .contains("\"canSubscribe\":true")
                .contains("\"canPublishData\":false");
        assertThat(longValue(EXP, restricted) - longValue(NBF, restricted)).isEqualTo(65);
    }

    @Test
    void tokenHasThreeCompactJwtPartsAndEscapesJson() {
        String token = DevAccessToken.generate(
                "key\"\\", "secret", "room\n", "identity\t", 30);

        assertThat(token.split("\\.")).hasSize(3);
        assertThat(token).doesNotContain("=");
        String payload = payload(token);
        assertThat(payload).contains("\"iss\":\"key\\\"\\\\\"")
                .contains("\"room\":\"room\\n\"")
                .contains("\"sub\":\"identity\\t\"");
    }

    private static void assertBlankRejected(
            String key, String secret, String room, String identity, String expectedField) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate(key, secret, room, identity))
                .withMessage(expectedField + " must not be blank");
    }

    private static String payload(String token) {
        String[] parts = token.split("\\.");
        return new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8);
    }

    private static long longValue(Pattern pattern, String payload) {
        Matcher matcher = pattern.matcher(payload);
        assertThat(matcher.find()).as("pattern %s in %s", pattern, payload).isTrue();
        return Long.parseLong(matcher.group(1));
    }
}
