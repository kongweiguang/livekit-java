/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.audio;

import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.LoadAudioFilterPluginRequest;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.List;
import java.util.Objects;

/**
 * Loads a native audio filter plugin (for example noise cancellation) into the
 * FFI runtime.
 *
 * <p>Matches the Python SDK: the plugin is identified by a caller-chosen
 * {@code moduleId} that can then be passed to {@link NoiseCancellationOptions}
 * when opening an {@link AudioStream}. Loading is a process-wide FFI operation;
 * the locked protocol exposes no unload request, so {@link #close()} is an
 * idempotent no-op retained for try-with-resources ergonomics.
 */
public final class AudioFilter implements AutoCloseable {

    private final String moduleId;
    private final String path;
    private final List<String> dependencies;

    public AudioFilter(String moduleId, String path) {
        this(moduleId, path, List.of());
    }

    public AudioFilter(String moduleId, String path, List<String> dependencies) {
        this(FfiRuntime.getInstance(), moduleId, path, dependencies);
    }

    /** Package-private constructor for deterministic tests with a fake runtime. */
    AudioFilter(
            FfiRuntime runtime, String moduleId, String path, List<String> dependencies) {
        Objects.requireNonNull(runtime, "runtime");
        this.moduleId = Objects.requireNonNull(moduleId, "moduleId");
        this.path = Objects.requireNonNull(path, "path");
        this.dependencies = dependencies == null ? List.of() : List.copyOf(dependencies);
        FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                .setLoadAudioFilterPlugin(LoadAudioFilterPluginRequest.newBuilder()
                        .setModuleId(moduleId)
                        .setPluginPath(path)
                        .addAllDependencies(this.dependencies)
                        .buildPartial())
                .buildPartial());
        if (response == null || !response.hasLoadAudioFilterPlugin()) {
            throw new LiveKitException(
                    "LoadAudioFilterPluginResponse was missing from FFI response");
        }
        var result = response.getLoadAudioFilterPlugin();
        if (result.hasError() && !result.getError().isEmpty()) {
            throw new LiveKitException(
                    "Failed to initialize audio filter: " + result.getError());
        }
    }

    public String moduleId() {
        return moduleId;
    }

    public String path() {
        return path;
    }

    public List<String> dependencies() {
        return dependencies;
    }

    @Override
    public void close() {
        // Native plugin lifetime is process-wide; nothing to unload.
    }
}
