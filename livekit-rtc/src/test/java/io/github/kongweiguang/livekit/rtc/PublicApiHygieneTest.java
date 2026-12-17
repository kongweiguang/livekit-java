/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Guards the public API surface and architecture boundaries at release time.
 *
 * <p>Every compiled public class under {@code target/classes} (excluding
 * {@code internal/}) is discovered dynamically instead of relying on a
 * hand-maintained allow-list, so newly added public types cannot silently leak
 * internal, protobuf or JNA types. A bytecode scan additionally proves that no
 * class outside {@code internal.ffi} references JNA, and a source scan keeps
 * the mandatory author header on every hand-written main source file.
 */
class PublicApiHygieneTest {

    private static final String BASE_PACKAGE = "io.github.kongweiguang.livekit.rtc";
    private static final String INTERNAL_PREFIX = "io/github/kongweiguang/livekit/rtc/internal/";
    private static final String FFI_PACKAGE_PREFIX =
            "io/github/kongweiguang/livekit/rtc/internal/ffi/";

    @Test
    void publicSignaturesNeverExposeInternalProtobufOrJnaTypes() throws Exception {
        List<Class<?>> publicClasses = discoverPublicClasses();
        assertThat(publicClasses)
                .as("dynamically discovered compiled public API classes")
                .contains(Room.class, LiveKitRtc.class, RoomListener.class)
                .hasSizeGreaterThan(50);

        for (Class<?> type : publicClasses) {
            assertThat(type.getPackageName()).startsWith(BASE_PACKAGE);
            assertThat(type.getPackageName()).doesNotStartWith(BASE_PACKAGE + ".internal");
            for (Constructor<?> constructor : type.getConstructors()) {
                assertClean("constructor " + constructor, constructor.getGenericParameterTypes());
                assertClean("constructor throws " + constructor,
                        constructor.getGenericExceptionTypes());
            }
            for (Method method : type.getMethods()) {
                if (method.getDeclaringClass() == Object.class) {
                    continue;
                }
                assertClean(type.getSimpleName() + "." + method.getName(),
                        new Type[] {method.getGenericReturnType()});
                assertClean(type.getSimpleName() + "." + method.getName() + " params",
                        method.getGenericParameterTypes());
                assertClean(type.getSimpleName() + "." + method.getName() + " throws",
                        method.getGenericExceptionTypes());
            }
            for (Field field : type.getFields()) {
                assertClean(type.getSimpleName() + "." + field.getName(),
                        new Type[] {field.getGenericType()});
            }
        }
    }

    @Test
    void jnaReferencesOnlyExistInsideIsolatedFfiPackage() throws Exception {
        Path classesDir = classesDirectory();
        List<String> violations = new ArrayList<>();
        for (Path classFile : classFiles(classesDir)) {
            String relative = classesDir.relativize(classFile).toString().replace('\\', '/');
            if (relative.startsWith(FFI_PACKAGE_PREFIX)) {
                continue;
            }
            String bytecode = new String(Files.readAllBytes(classFile), StandardCharsets.ISO_8859_1);
            if (bytecode.contains("com/sun/jna/") || bytecode.contains("com.sun.jna.")) {
                violations.add(relative);
            }
        }
        assertThat(violations)
                .as("classes outside internal.ffi must not reference JNA")
                .isEmpty();

        Path reactorRoot = reactorRoot();
        Path exampleClasses = reactorRoot.resolve("livekit-rtc-examples/target/classes");
        if (Files.isDirectory(exampleClasses)) {
            List<String> exampleViolations = new ArrayList<>();
            for (Path classFile : classFiles(exampleClasses)) {
                String bytecode = new String(
                        Files.readAllBytes(classFile), StandardCharsets.ISO_8859_1);
                if (bytecode.contains("com/sun/jna/") || bytecode.contains("com.sun.jna.")) {
                    exampleViolations.add(
                            exampleClasses.relativize(classFile).toString().replace('\\', '/'));
                }
            }
            assertThat(exampleViolations)
                    .as("example classes must not reference JNA")
                    .isEmpty();
        }
    }

    @Test
    void allHandWrittenMainJavaSourcesDeclareAuthor() throws Exception {
        Path moduleDir = moduleDirectory();
        Path reactorRoot = reactorRoot();
        List<Path> sourceRoots = List.of(
                moduleDir.resolve("src/main/java"),
                reactorRoot.resolve("livekit-rtc-examples/src/main/java"));

        List<String> missingAuthor = new ArrayList<>();
        int scanned = 0;
        for (Path sourceRoot : sourceRoots) {
            assertThat(sourceRoot).as("main source root").isDirectory();
            try (Stream<Path> walk = Files.walk(sourceRoot)) {
                for (Path source : walk.filter(Files::isRegularFile)
                        .filter(path -> path.toString().endsWith(".java"))
                        .sorted()
                        .toList()) {
                    scanned++;
                    String sourceText = Files.readString(source, StandardCharsets.UTF_8);
                    if (!sourceText.contains("@author kongweiguang")) {
                        missingAuthor.add(reactorRoot.relativize(source).toString());
                    }
                }
            }
        }
        assertThat(scanned).as("scanned hand-written Java sources").isPositive();
        assertThat(missingAuthor)
                .as("hand-written Java sources missing @author kongweiguang")
                .isEmpty();
    }

    @Test
    void roomDoesNotExposeInternalHooksAsPublicMethods() throws Exception {
        List<String> publicMethodNames = java.util.Arrays.stream(Room.class.getMethods())
                .map(Method::getName)
                .toList();
        assertThat(publicMethodNames)
                .doesNotContain("eventRouter", "stateAccess", "stateMachine", "domain");
        assertThat(Modifier.isPublic(Room.class.getMethod("localParticipant").getModifiers()))
                .isTrue();
        assertThat(Modifier.isPublic(Room.class.getMethod("remoteParticipants").getModifiers()))
                .isTrue();
    }

    @Test
    void mediaStreamDefaultsAreFiniteAndVideoFrameEventExposesMetadataCompatibly()
            throws Exception {
        assertThat(io.github.kongweiguang.livekit.rtc.audio.AudioStream.Options.defaults()
                .capacity()).isEqualTo(100);
        assertThat(io.github.kongweiguang.livekit.rtc.video.VideoStream.Options.defaults()
                .capacity()).isEqualTo(30);
        assertThat(io.github.kongweiguang.livekit.rtc.data.DataTrackStream.Options.defaults()
                .capacity()).isEqualTo(64);

        Class<?> eventType = io.github.kongweiguang.livekit.rtc.video.VideoFrameEvent.class;
        assertThat(eventType.getRecordComponents()).hasSize(4);
        assertThat(eventType.getRecordComponents()[3].getName()).isEqualTo("metadata");
        assertThat(eventType.getConstructor(
                io.github.kongweiguang.livekit.rtc.video.VideoFrame.class,
                long.class,
                io.github.kongweiguang.livekit.rtc.video.VideoRotation.class)).isNotNull();

        Class<?> laneType = Class.forName(
                "io.github.kongweiguang.livekit.rtc.internal.runtime.BoundedMediaLane");
        assertThat(Modifier.isPublic(laneType.getModifiers()))
                .as("bounded media lane must stay internal")
                .isFalse();
    }

    @Test
    void domainClassesDoNotExposeInternalLifecycleMutatorsOrHandleMethods() {
        assertNoPublicMethods(
                io.github.kongweiguang.livekit.rtc.track.Track.class,
                "withNativeHandle",
                "closeNativeHandle",
                "applyInfo",
                "updateTrack",
                "updateMuted",
                "updateSid",
                "attachRoom",
                "detachRoom",
                "attachedRoom",
                "addRoomContextListener");
        assertNoPublicMethods(
                io.github.kongweiguang.livekit.rtc.participant.Participant.class,
                "withNativeHandle",
                "closeNativeHandle",
                "applyInfo",
                "updateTrack",
                "updateMetadata",
                "updateName",
                "updateAttributes",
                "updateState",
                "updateDisconnectReason",
                "updateConnectionQuality");
        assertNoPublicMethods(
                io.github.kongweiguang.livekit.rtc.track.TrackPublication.class,
                "withNativeHandle",
                "closeNativeHandle",
                "applyInfo",
                "updateTrack",
                "updateMuted",
                "clearTrack");
        assertNoPublicMethods(
                io.github.kongweiguang.livekit.rtc.participant.LocalParticipant.class,
                "withNativeHandle",
                "closeNativeHandle",
                "applyInfo",
                "putPublication",
                "removePublication",
                "getPublication",
                "findRpcHandler");
        assertNoPublicMethods(
                io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant.class,
                "withNativeHandle",
                "closeNativeHandle",
                "applyInfo",
                "putPublication",
                "removePublication",
                "getPublication");
        assertNoPublicMethods(
                io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication.class,
                "withNativeHandle",
                "closeNativeHandle",
                "completeFirstSubscription",
                "failFirstSubscription",
                "markPublishEventEmitted",
                "markSubscriptionEventEmitted");
        assertNoPublicMethods(
                io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication.class,
                "withNativeHandle",
                "closeNativeHandle",
                "markSubscribed",
                "markUnsubscribed");
    }

    private static void assertNoPublicMethods(Class<?> type, String... forbidden) {
        List<String> publicMethodNames = java.util.Arrays.stream(type.getMethods())
                .map(Method::getName)
                .toList();
        assertThat(publicMethodNames)
                .as(type.getSimpleName() + " public methods")
                .doesNotContain(forbidden);
    }

    private static List<Class<?>> discoverPublicClasses() throws Exception {
        Path classesDir = classesDirectory();
        ClassLoader classLoader = PublicApiHygieneTest.class.getClassLoader();
        List<Class<?>> publicClasses = new ArrayList<>();
        for (Path classFile : classFiles(classesDir)) {
            String relative = classesDir.relativize(classFile).toString().replace('\\', '/');
            if (!relative.startsWith("io/github/kongweiguang/livekit/rtc/")) {
                continue;
            }
            if (relative.startsWith(INTERNAL_PREFIX)) {
                continue;
            }
            String binaryName = relative.substring(0, relative.length() - ".class".length())
                    .replace('/', '.');
            if (binaryName.endsWith("package-info") || binaryName.endsWith("module-info")) {
                continue;
            }
            Class<?> type = Class.forName(binaryName, false, classLoader);
            if (Modifier.isPublic(type.getModifiers())) {
                publicClasses.add(type);
            }
        }
        publicClasses.sort(Comparator.comparing(Class::getName));
        return publicClasses;
    }

    private static List<Path> classFiles(Path root) throws IOException {
        try (Stream<Path> walk = Files.walk(root)) {
            return walk.filter(Files::isRegularFile)
                    .filter(path -> path.toString().endsWith(".class"))
                    .sorted()
                    .toList();
        }
    }

    private static Path classesDirectory() {
        Path codeSource = codeSourcePath();
        Path targetDir = codeSource.getParent();
        Path candidate = targetDir.resolve("classes");
        if (Files.isDirectory(candidate)) {
            return candidate;
        }
        Path fallback = Path.of("target/classes").toAbsolutePath().normalize();
        if (Files.isDirectory(fallback)) {
            return fallback;
        }
        throw new IllegalStateException(
                "Compiled classes directory not found at " + candidate + " or " + fallback);
    }

    private static Path moduleDirectory() {
        Path codeSource = codeSourcePath();
        Path targetDir = codeSource.getParent();
        return targetDir.getParent();
    }

    private static Path reactorRoot() {
        return moduleDirectory().getParent();
    }

    private static Path codeSourcePath() {
        try {
            return Path.of(PublicApiHygieneTest.class.getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException("Failed to resolve test code source path", e);
        }
    }

    private static void assertClean(String location, Type[] types) {
        for (Type type : types) {
            String name = type.getTypeName();
            assertThat(name)
                    .as(location + " must not expose internal type " + name)
                    .doesNotContain("io.github.kongweiguang.livekit.rtc.internal.");
            assertThat(name)
                    .as(location + " must not expose protobuf type " + name)
                    .doesNotContain("com.google.protobuf.");
            assertThat(name)
                    .as(location + " must not expose JNA type " + name)
                    .doesNotContain("com.sun.jna.");
        }
    }
}
