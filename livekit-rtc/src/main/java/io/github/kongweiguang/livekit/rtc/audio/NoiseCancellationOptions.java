/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Identifies a loaded native audio-filter plugin and its JSON-serialized
 * options, passed to {@code AudioStream} as {@code audio_filter_module_id} and
 * {@code audio_filter_options}.
 */
public record NoiseCancellationOptions(String moduleId, Map<String, Object> options) {

    public NoiseCancellationOptions {
        Objects.requireNonNull(moduleId, "moduleId");
        if (moduleId.isEmpty()) {
            throw new IllegalArgumentException("moduleId must not be empty");
        }
        options = options == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(options));
    }

    /** Convenience factory for a module using default empty options. */
    public static NoiseCancellationOptions of(String moduleId) {
        return new NoiseCancellationOptions(moduleId, Map.of());
    }
}
