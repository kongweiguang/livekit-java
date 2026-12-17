/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.FfiException;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NativeLoaderTest {

    private static final String VERSION = "0.18.0";

    @TempDir
    Path tempDir;

    @Test
    void mapsAllManifestPlatformsToExpectedClassifiers() {
        assertTarget("Windows 11", "amd64", "windows-x86_64", "livekit_ffi.dll");
        assertTarget("Windows 10", "x86_64", "windows-x86_64", "livekit_ffi.dll");
        assertTarget("Linux", "amd64", "linux-x86_64", "liblivekit_ffi.so");
        assertTarget("Linux", "aarch64", "linux-aarch64", "liblivekit_ffi.so");
        assertTarget("Mac OS X", "aarch64", "macos-arm64", "liblivekit_ffi.dylib");
        assertTarget("Darwin", "x86_64", "macos-x86_64", "liblivekit_ffi.dylib");

        assertThat(NativeLoader.detectTarget("SunOS", "sparc")).isNull();
        assertThat(NativeLoader.detectTarget("Linux", "riscv64")).isNull();
    }

    @Test
    void resolvesEachPlatformFromItsExpectedClasspathResource() throws Exception {
        byte[] payload = "fake-native-for-classifier".getBytes(StandardCharsets.UTF_8);
        String sha = sha256(payload);
        List<PlatformCase> cases = List.of(
                new PlatformCase("Windows 11", "amd64", "windows-x86_64", "livekit_ffi.dll"),
                new PlatformCase("Linux", "amd64", "linux-x86_64", "liblivekit_ffi.so"),
                new PlatformCase("Linux", "aarch64", "linux-aarch64", "liblivekit_ffi.so"),
                new PlatformCase("Mac OS X", "aarch64", "macos-arm64", "liblivekit_ffi.dylib"),
                new PlatformCase("Mac OS X", "x86_64", "macos-x86_64", "liblivekit_ffi.dylib"));

        for (PlatformCase platform : cases) {
            String resource = "META-INF/livekit-ffi/" + platform.classifier + "/" + platform.library;
            ClassLoader loader = singleResourceClassLoader(Map.of(resource, payload), new AtomicInteger());
            Path cacheRoot = tempDir.resolve("case-" + platform.classifier);

            String resolved = NativeLoader.resolveLibraryPath(
                    platform.os, platform.arch, null, null, loader, cacheRoot, VERSION);

            Path expected = cacheRoot.resolve("livekit-ffi-cache")
                    .resolve(VERSION)
                    .resolve(platform.classifier)
                    .resolve(sha)
                    .resolve(platform.library)
                    .toAbsolutePath()
                    .normalize();
            assertThat(Path.of(resolved)).isEqualTo(expected);
            assertThat(Files.readAllBytes(expected)).isEqualTo(payload);
        }
    }

    @Test
    void explicitPathPrecedenceIsPropertyThenEnvironmentThenClasspath() throws Exception {
        Path propertyFile = Files.writeString(tempDir.resolve("from-property.dll"), "property");
        Path envFile = Files.writeString(tempDir.resolve("from-env.dll"), "env");
        byte[] classpathBytes = "classpath".getBytes(StandardCharsets.UTF_8);
        ClassLoader loader = singleResourceClassLoader(
                Map.of("META-INF/livekit-ffi/windows-x86_64/livekit_ffi.dll", classpathBytes), new AtomicInteger());

        String fromProperty = NativeLoader.resolveLibraryPath(
                "Windows 11", "amd64", propertyFile.toString(), envFile.toString(), loader, tempDir, VERSION);
        assertThat(Path.of(fromProperty)).isEqualTo(propertyFile.toAbsolutePath().normalize());

        String fromEnv = NativeLoader.resolveLibraryPath(
                "Windows 11", "amd64", "   ", envFile.toString(), loader, tempDir, VERSION);
        assertThat(Path.of(fromEnv)).isEqualTo(envFile.toAbsolutePath().normalize());

        String fromClasspath = NativeLoader.resolveLibraryPath(
                "Windows 11", "amd64", null, "", loader, tempDir, VERSION);
        assertThat(Path.of(fromClasspath)).isEqualTo(tempDir.resolve("livekit-ffi-cache")
                .resolve(VERSION)
                .resolve("windows-x86_64")
                .resolve(sha256(classpathBytes))
                .resolve("livekit_ffi.dll")
                .toAbsolutePath()
                .normalize());
    }

    @Test
    void invalidExplicitPathFailsWithoutFallingBack() throws Exception {
        Path envFile = Files.writeString(tempDir.resolve("env-valid.dll"), "env");
        Path missing = tempDir.resolve("missing.dll");
        ClassLoader loader = singleResourceClassLoader(Map.of(), new AtomicInteger());

        assertThatThrownBy(() -> NativeLoader.resolveLibraryPath(
                "Windows 11", "amd64", missing.toString(), envFile.toString(), loader, tempDir, VERSION))
                .isInstanceOf(FfiException.class)
                .isInstanceOf(LiveKitException.class)
                .hasMessageContaining("does not exist")
                .hasMessageContaining(missing.toAbsolutePath().normalize().toString());

        Path directory = Files.createDirectory(tempDir.resolve("not-a-file.dll"));
        assertThatThrownBy(() -> NativeLoader.resolveLibraryPath(
                "Windows 11", "amd64", null, directory.toString(), loader, tempDir, VERSION))
                .isInstanceOf(FfiException.class)
                .hasMessageContaining("not a regular file");
    }

    @Test
    void extractionIsIdempotentAndReusesContentAddressedCache() throws Exception {
        byte[] payload = "native-library-binary-content".getBytes(StandardCharsets.UTF_8);
        AtomicInteger opens = new AtomicInteger();
        ClassLoader loader = singleResourceClassLoader(
                Map.of("META-INF/livekit-ffi/windows-x86_64/livekit_ffi.dll", payload), opens);
        String expectedSha = sha256(payload);

        String first = NativeLoader.resolveLibraryPath(
                "Windows 11", "amd64", null, null, loader, tempDir, VERSION);
        Path cachedFile = Path.of(first);
        assertThat(cachedFile).exists().isRegularFile();
        assertThat(Files.readAllBytes(cachedFile)).isEqualTo(payload);
        assertThat(cachedFile.getParent().getFileName().toString()).isEqualTo(expectedSha);
        assertThat(opens).hasValue(1);

        long modifiedBefore = Files.getLastModifiedTime(cachedFile).toMillis();
        String second = NativeLoader.resolveLibraryPath(
                "Windows 11", "amd64", null, null, loader, tempDir, VERSION);
        assertThat(second).isEqualTo(first);
        assertThat(Files.getLastModifiedTime(cachedFile).toMillis()).isEqualTo(modifiedBefore);
        assertThat(opens).hasValue(2);

        Path cacheBase = tempDir.resolve("livekit-ffi-cache").resolve(VERSION).resolve("windows-x86_64");
        try (Stream<Path> files = Files.list(cacheBase)) {
            assertThat(files.filter(path -> path.getFileName().toString().endsWith(".part"))).isEmpty();
        }
    }

    @Test
    void concurrentExtractionProducesOneValidFileWithoutLeftovers() throws Exception {
        byte[] payload = new byte[256 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i * 31);
        }
        String resource = "META-INF/livekit-ffi/linux-x86_64/liblivekit_ffi.so";
        ClassLoader loader = singleResourceClassLoader(Map.of(resource, payload), new AtomicInteger());

        int workers = 8;
        ExecutorService executor = Executors.newFixedThreadPool(workers);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<String>> futures = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                Callable<String> task = () -> {
                    start.await(5, TimeUnit.SECONDS);
                    return NativeLoader.resolveLibraryPath(
                            "Linux", "amd64", null, null, loader, tempDir, VERSION);
                };
                futures.add(executor.submit(task));
            }
            start.countDown();
            List<String> paths = new ArrayList<>();
            for (Future<String> future : futures) {
                paths.add(future.get(30, TimeUnit.SECONDS));
            }
            assertThat(paths).containsOnly(paths.get(0));
            Path library = Path.of(paths.get(0));
            assertThat(Files.readAllBytes(library)).isEqualTo(payload);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        Path targetDir = tempDir.resolve("livekit-ffi-cache")
                .resolve(VERSION)
                .resolve("linux-x86_64")
                .resolve(sha256(payload));
        try (Stream<Path> files = Files.list(targetDir)) {
            assertThat(files.filter(path -> path.getFileName().toString().endsWith(".part"))).isEmpty();
        }
    }

    @Test
    void missingClasspathNativeThrowsActionableException() {
        ClassLoader empty = singleResourceClassLoader(Map.of(), new AtomicInteger());
        assertThatThrownBy(() -> NativeLoader.resolveLibraryPath(
                "Linux", "aarch64", null, null, empty, tempDir, VERSION))
                .isInstanceOf(LiveKitException.class)
                .isInstanceOf(FfiException.class)
                .hasMessageContaining("Linux")
                .hasMessageContaining("aarch64")
                .hasMessageContaining("linux-aarch64")
                .hasMessageContaining("io.github.kongweiguang:livekit-rtc-natives:linux-aarch64")
                .hasMessageContaining("-Dlivekit.ffi.path")
                .hasMessageContaining("LIVEKIT_LIB_PATH");
    }

    @Test
    void unsupportedPlatformThrowsActionableException() {
        ClassLoader empty = singleResourceClassLoader(Map.of(), new AtomicInteger());
        assertThatThrownBy(() -> NativeLoader.resolveLibraryPath(
                "Plan9", "mips64", null, null, empty, tempDir, VERSION))
                .isInstanceOf(FfiException.class)
                .hasMessageContaining("Plan9")
                .hasMessageContaining("mips64")
                .hasMessageContaining("windows-x86_64")
                .hasMessageContaining("-Dlivekit.ffi.path")
                .hasMessageContaining("LIVEKIT_LIB_PATH");
    }

    private static void assertTarget(String os, String arch, String classifier, String library) {
        NativeLoader.Target target = NativeLoader.detectTarget(os, arch);
        assertThat(target).isNotNull();
        assertThat(target.classifier()).isEqualTo(classifier);
        assertThat(target.libraryFileName()).isEqualTo(library);
    }

    private static ClassLoader singleResourceClassLoader(
            Map<String, byte[]> resources, AtomicInteger openCounter) {
        return new ClassLoader(NativeLoaderTest.class.getClassLoader()) {
            @Override
            public InputStream getResourceAsStream(String name) {
                byte[] content = resources.get(name);
                if (content == null) {
                    return null;
                }
                openCounter.incrementAndGet();
                return new ByteArrayInputStream(content);
            }
        };
    }

    private static String sha256(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    private record PlatformCase(String os, String arch, String classifier, String library) {
    }
}
