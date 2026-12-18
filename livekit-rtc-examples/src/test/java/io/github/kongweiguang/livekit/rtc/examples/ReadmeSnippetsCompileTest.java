/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Compiles every fenced {@code java} README snippet against the real public API. */
class ReadmeSnippetsCompileTest {

    private static final Pattern JAVA_BLOCK =
            Pattern.compile("```java\\s*\\n(.*?)```", Pattern.DOTALL);

    /** Pins snippet compilation to JDK 21 so newer JDK APIs cannot leak into examples. */
    @Test
    void everyReadmeJavaSnippetCompiles(@TempDir Path tempDir) throws Exception {
        String readme = Files.readString(locateReadme(), StandardCharsets.UTF_8);
        List<String> blocks = new ArrayList<>();
        Matcher matcher = JAVA_BLOCK.matcher(readme);
        while (matcher.find()) {
            blocks.add(matcher.group(1));
        }
        assertThat(blocks).as("README java snippets").isNotEmpty();

        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertThat(compiler).as("JDK compiler").isNotNull();
        String classpath = System.getProperty(
                "surefire.test.class.path", System.getProperty("java.class.path"));
        for (int i = 0; i < blocks.size(); i++) {
            String snippet = blocks.get(i);
            String source = wrapSnippet(i, snippet);
            Path sourceFile = tempDir.resolve("ReadmeSnippet" + i + ".java");
            Files.writeString(sourceFile, source, StandardCharsets.UTF_8);

            DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
            try (StandardJavaFileManager fileManager =
                    compiler.getStandardFileManager(diagnostics, null, StandardCharsets.UTF_8)) {
                Iterable<? extends JavaFileObject> units =
                        fileManager.getJavaFileObjects(sourceFile.toFile());
                List<String> options = List.of(
                        "--release", "21",
                        "-classpath", classpath,
                        "-d", tempDir.toString());
                Boolean ok = compiler.getTask(
                        null, fileManager, diagnostics, options, null, units).call();
                assertThat(ok)
                        .as("README snippet #%d failed to compile:\n%s\n--- diagnostics ---\n%s",
                                i, source, formatDiagnostics(diagnostics))
                        .isTrue();
            }
            Path classFile = tempDir.resolve("ReadmeSnippet" + i + ".class");
            assertThat(classFile).as("compiled README snippet #%d", i).isRegularFile();
        }
    }

    private static String wrapSnippet(int index, String snippet) {
        StringBuilder imports = new StringBuilder();
        StringBuilder body = new StringBuilder();
        boolean declaresRoom = Pattern.compile("\\bRoom\\s+room\\b").matcher(snippet).find();
        for (String line : snippet.split("\\R", -1)) {
            String trimmed = line.trim();
            if (trimmed.startsWith("import ")) {
                imports.append(line).append('\n');
            } else {
                body.append(line).append('\n');
            }
        }
        StringBuilder source = new StringBuilder();
        source.append(imports);
        if (!imports.toString().contains("import io.github.kongweiguang.livekit.rtc.Room;")) {
            source.append("import io.github.kongweiguang.livekit.rtc.Room;\n");
        }
        source.append("public class ReadmeSnippet").append(index).append(" {\n");
        source.append("  static void run(String url, String token, String publisherToken,")
                .append(" String subscriberToken) throws Exception {\n");
        if (!declaresRoom) {
            source.append("    Room room = new Room();\n");
        }
        source.append(body);
        source.append("  }\n}\n");
        return source.toString();
    }

    private static String formatDiagnostics(DiagnosticCollector<JavaFileObject> diagnostics) {
        StringBuilder text = new StringBuilder();
        for (Diagnostic<? extends JavaFileObject> diagnostic : diagnostics.getDiagnostics()) {
            text.append(diagnostic.getKind())
                    .append(" line ").append(diagnostic.getLineNumber())
                    .append(": ").append(diagnostic.getMessage(null))
                    .append('\n');
        }
        return text.toString();
    }

    private static Path locateReadme() throws IOException {
        Path direct = Path.of("README.md");
        if (Files.isRegularFile(direct)) {
            return direct;
        }
        Path parent = Path.of("..", "README.md");
        if (Files.isRegularFile(parent)) {
            return parent;
        }
        throw new IOException("README.md not found from " + Path.of("").toAbsolutePath());
    }
}
