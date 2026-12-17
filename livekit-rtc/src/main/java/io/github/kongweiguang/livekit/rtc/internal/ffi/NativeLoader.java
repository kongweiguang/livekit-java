/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.ffi;

import io.github.kongweiguang.livekit.rtc.FfiException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Resolves and extracts the platform-specific {@code livekit-ffi} native
 * library following the SDK's fixed precedence:
 *
 * <ol>
 *   <li>JVM system property {@code -Dlivekit.ffi.path}</li>
 *   <li>environment variable {@code LIVEKIT_LIB_PATH}</li>
 *   <li>classpath resource
 *       {@code META-INF/livekit-ffi/<classifier>/<library>} from
 *       {@code io.github.kongweiguang:livekit-rtc-natives:<classifier>}</li>
 * </ol>
 *
 * <p>Classpath extraction is content-addressed by SHA-256 under
 * {@code <java.io.tmpdir>/livekit-ffi-cache/<version>/<classifier>/<sha256>/}.
 * A per-path in-process lock plus a cross-JVM {@link FileLock} and atomic
 * temp-file move prevents concurrent JVM startups from observing partial or
 * corrupt shared libraries, and avoids overwriting a DLL already mapped by
 * another process.
 */
public final class NativeLoader {

    static final String LIB_PATH_PROPERTY = "livekit.ffi.path";
    static final String LIB_PATH_ENV = "LIVEKIT_LIB_PATH";
    static final String FFI_VERSION = "0.18.0";
    static final String RESOURCE_ROOT = "META-INF/livekit-ffi";
    static final String CACHE_DIRECTORY = "livekit-ffi-cache";
    static final List<String> SUPPORTED_CLASSIFIERS = List.of(
            "windows-x86_64",
            "linux-x86_64",
            "linux-aarch64",
            "macos-arm64",
            "macos-x86_64");

    private static final int COPY_BUFFER_SIZE = 8192;
    private static final ConcurrentHashMap<String, ReentrantLock> IN_PROCESS_LOCKS = new ConcurrentHashMap<>();

    private NativeLoader() {
    }

    /** Resolves the absolute library path using the current JVM environment. */
    public static String resolveLibraryPath() {
        return resolveLibraryPath(
                System.getProperty("os.name", ""),
                System.getProperty("os.arch", ""),
                System.getProperty(LIB_PATH_PROPERTY),
                System.getenv(LIB_PATH_ENV),
                NativeLoader.class.getClassLoader(),
                Path.of(System.getProperty("java.io.tmpdir")),
                FFI_VERSION);
    }

    /**
     * Test seam exposing every environment input so precedence, platform
     * mapping and extraction can be verified deterministically offline.
     */
    static String resolveLibraryPath(
            String osName,
            String osArch,
            String configuredPath,
            String envPath,
            ClassLoader classLoader,
            Path tempRoot,
            String version) {
        if (configuredPath != null && !configuredPath.isBlank()) {
            return resolveExplicitPath(configuredPath, "system property -D" + LIB_PATH_PROPERTY);
        }
        if (envPath != null && !envPath.isBlank()) {
            return resolveExplicitPath(envPath, "environment variable " + LIB_PATH_ENV);
        }

        Objects.requireNonNull(classLoader, "classLoader");
        Objects.requireNonNull(tempRoot, "tempRoot");
        Objects.requireNonNull(version, "version");

        Target target = detectTarget(osName, osArch);
        if (target == null) {
            throw new FfiException("Unsupported platform for LiveKit FFI: os='" + osName + "', arch='" + osArch
                    + "'. Supported classifiers: " + String.join(", ", SUPPORTED_CLASSIFIERS)
                    + ". Provide the native library explicitly via -D" + LIB_PATH_PROPERTY
                    + "=<abs-path> or environment variable " + LIB_PATH_ENV + "=<abs-path>.");
        }

        String resourceName = RESOURCE_ROOT + "/" + target.classifier() + "/" + target.libraryFileName();
        try (InputStream resource = classLoader.getResourceAsStream(resourceName)) {
            if (resource == null) {
                throw missingResourceException(osName, osArch, target);
            }
            return extractFromResource(resource, target, tempRoot, version);
        } catch (IOException e) {
            throw new FfiException("Failed to read LiveKit FFI classpath resource '" + resourceName
                    + "' for OS='" + osName + "', arch='" + osArch + "'. Provide the library explicitly via -D"
                    + LIB_PATH_PROPERTY + "=<abs-path> or " + LIB_PATH_ENV + "=<abs-path>.", e);
        }
    }

    /**
     * Maps JVM {@code os.name}/{@code os.arch} values to the Maven native
     * classifier and library file name used by {@code ffi-manifest.properties}.
     */
    static Target detectTarget(String osName, String osArch) {
        String os = osName == null ? "" : osName.trim().toLowerCase(Locale.ROOT);
        String arch = osArch == null ? "" : osArch.trim().toLowerCase(Locale.ROOT);
        boolean windows = os.startsWith("windows");
        boolean linux = os.contains("linux");
        boolean mac = os.contains("mac") || os.contains("darwin");
        boolean x86_64 = arch.equals("amd64") || arch.equals("x86_64") || arch.equals("x64");
        boolean aarch64 = arch.equals("aarch64") || arch.equals("arm64");

        if (windows) {
            if (x86_64) {
                return new Target("windows-x86_64", "livekit_ffi.dll");
            }
        } else if (linux) {
            if (x86_64) {
                return new Target("linux-x86_64", "liblivekit_ffi.so");
            }
            if (aarch64) {
                return new Target("linux-aarch64", "liblivekit_ffi.so");
            }
        } else if (mac) {
            if (aarch64) {
                return new Target("macos-arm64", "liblivekit_ffi.dylib");
            }
            if (x86_64) {
                return new Target("macos-x86_64", "liblivekit_ffi.dylib");
            }
        }
        return null;
    }

    private static String resolveExplicitPath(String rawPath, String source) {
        Path path;
        try {
            path = Path.of(rawPath.trim()).toAbsolutePath().normalize();
        } catch (InvalidPathException e) {
            throw new FfiException("Invalid path configured via " + source + ": '" + rawPath + "'", e);
        }
        if (!Files.exists(path)) {
            throw new FfiException("LiveKit FFI library configured via " + source + " does not exist: " + path);
        }
        if (!Files.isRegularFile(path)) {
            throw new FfiException("LiveKit FFI library configured via " + source + " is not a regular file: " + path);
        }
        if (!Files.isReadable(path)) {
            throw new FfiException("LiveKit FFI library configured via " + source + " is not readable: " + path);
        }
        return path.toString();
    }

    private static String extractFromResource(InputStream resource, Target target, Path tempRoot, String version)
            throws IOException {
        Path cacheBase = tempRoot.toAbsolutePath().normalize()
                .resolve(CACHE_DIRECTORY)
                .resolve(version)
                .resolve(target.classifier());
        Files.createDirectories(cacheBase);

        Path staging = Files.createTempFile(cacheBase, target.libraryFileName() + "-", ".part");
        boolean moved = false;
        try {
            long size;
            String sha256;
            MessageDigest digest = newDigest();
            try (OutputStream out = Files.newOutputStream(
                    staging, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                byte[] buffer = new byte[COPY_BUFFER_SIZE];
                long total = 0;
                int read;
                while ((read = resource.read(buffer)) != -1) {
                    if (read == 0) {
                        continue;
                    }
                    out.write(buffer, 0, read);
                    digest.update(buffer, 0, read);
                    total += read;
                }
                size = total;
            }
            sha256 = HexFormat.of().formatHex(digest.digest());

            Path targetDir = cacheBase.resolve(sha256);
            Files.createDirectories(targetDir);
            Path targetFile = targetDir.resolve(target.libraryFileName());

            ReentrantLock inProcessLock = IN_PROCESS_LOCKS.computeIfAbsent(
                    targetFile.toString(), ignored -> new ReentrantLock());
            inProcessLock.lock();
            try {
                Path lockFile = targetDir.resolve(".extract.lock");
                try (FileChannel lockChannel = FileChannel.open(
                        lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                        FileLock ignored = lockChannel.lock()) {
                    if (isValidCachedLibrary(targetFile, sha256, size)) {
                        return targetFile.toAbsolutePath().normalize().toString();
                    }
                    moveIntoPlace(staging, targetFile);
                    moved = true;
                    if (!isValidCachedLibrary(targetFile, sha256, size)) {
                        throw new FfiException("Extracted LiveKit FFI library failed integrity verification: "
                                + targetFile);
                    }
                    return targetFile.toAbsolutePath().normalize().toString();
                }
            } finally {
                inProcessLock.unlock();
            }
        } finally {
            if (!moved) {
                try {
                    Files.deleteIfExists(staging);
                } catch (IOException ignored) {
                    // Best-effort cleanup of our own temporary staging file.
                }
            }
        }
    }

    private static void moveIntoPlace(Path staging, Path target) throws IOException {
        try {
            Files.move(staging, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(staging, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static boolean isValidCachedLibrary(Path file, String expectedSha256, long expectedSize) {
        if (!Files.isRegularFile(file)) {
            return false;
        }
        try {
            if (Files.size(file) != expectedSize) {
                return false;
            }
            return computeSha256(file).equals(expectedSha256);
        } catch (IOException e) {
            return false;
        }
    }

    private static String computeSha256(Path file) throws IOException {
        MessageDigest digest = newDigest();
        try (InputStream in = Files.newInputStream(file)) {
            byte[] buffer = new byte[COPY_BUFFER_SIZE];
            int read;
            while ((read = in.read(buffer)) != -1) {
                if (read > 0) {
                    digest.update(buffer, 0, read);
                }
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static MessageDigest newDigest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 MessageDigest is required by the Java runtime", e);
        }
    }

    private static FfiException missingResourceException(String osName, String osArch, Target target) {
        return new FfiException("LiveKit FFI native library not found for OS='" + osName + "', arch='" + osArch
                + "' (classifier '" + target.classifier() + "'). Expected classpath resource '"
                + RESOURCE_ROOT + "/" + target.classifier() + "/" + target.libraryFileName()
                + "' from artifact io.github.kongweiguang:livekit-rtc-natives:" + target.classifier()
                + ". Add that classified dependency or provide the library explicitly via -D"
                + LIB_PATH_PROPERTY + "=<abs-path> or environment variable " + LIB_PATH_ENV + "=<abs-path>.");
    }

    record Target(String classifier, String libraryFileName) {
    }
}
