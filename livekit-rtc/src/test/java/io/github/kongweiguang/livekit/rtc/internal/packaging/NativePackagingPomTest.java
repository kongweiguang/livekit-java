/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.packaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

class NativePackagingPomTest {

    private static final Map<String, String> EXPECTED_PLATFORMS = Map.of(
            "windows-x86_64", "livekit_ffi.dll",
            "linux-x86_64", "liblivekit_ffi.so",
            "linux-aarch64", "liblivekit_ffi.so",
            "macos-arm64", "liblivekit_ffi.dylib",
            "macos-x86_64", "liblivekit_ffi.dylib");

    @Test
    void nativesPomHasFiveIndependentClassifierExecutionsAndCleanDefaultArtifacts()
            throws Exception {
        Path reactorRoot = reactorRoot();
        Path nativesPom = reactorRoot.resolve("livekit-rtc-natives/pom.xml");
        Document document = parse(nativesPom);
        Element project = document.getDocumentElement();

        Element build = directChild(project, "build");
        assertThat(build).as("natives pom build section").isNotNull();

        Element resources = directChild(build, "resources");
        assertThat(resources).isNotNull();
        List<String> resourceExcludes = allText(
                resources, "exclude");
        assertThat(resourceExcludes).contains("META-INF/livekit-ffi/**");

        Map<String, Element> defaultJarExecutions = executionsByPlugin(
                directChild(build, "plugins"), "maven-jar-plugin");
        Element defaultJar = defaultJarExecutions.get("default-jar");
        assertThat(defaultJar).as("default-jar execution").isNotNull();
        assertThat(allText(defaultJar, "exclude")).contains("META-INF/livekit-ffi/**");

        Element sourcePlugin = pluginByArtifact(directChild(build, "plugins"), "maven-source-plugin");
        assertThat(sourcePlugin).as("maven-source-plugin").isNotNull();
        assertThat(allText(sourcePlugin, "exclude")).contains("META-INF/livekit-ffi/**");
        Element javadocPlugin =
                pluginByArtifact(directChild(build, "plugins"), "maven-javadoc-plugin");
        assertThat(javadocPlugin).as("maven-javadoc-plugin").isNotNull();

        Element profiles = directChild(project, "profiles");
        assertThat(profiles).isNotNull();
        Map<String, Element> profilesById = new LinkedHashMap<>();
        for (Element profile : directChildren(profiles, "profile")) {
            profilesById.put(text(directChild(profile, "id")), profile);
        }
        assertThat(profilesById.keySet())
                .containsExactlyInAnyOrderElementsOf(EXPECTED_PLATFORMS.keySet().stream()
                        .map(classifier -> "natives-" + classifier)
                        .toList());

        Set<String> executionIds = new LinkedHashSet<>();
        Set<String> classifiers = new LinkedHashSet<>();
        for (Map.Entry<String, String> entry : EXPECTED_PLATFORMS.entrySet()) {
            String classifier = entry.getKey();
            String library = entry.getValue();
            Element profile = profilesById.get("natives-" + classifier);
            Element profileBuild = directChild(profile, "build");
            Element plugins = directChild(profileBuild, "plugins");

            Element enforcer = pluginByArtifact(plugins, "maven-enforcer-plugin");
            assertThat(enforcer).as("enforcer plugin for " + classifier).isNotNull();
            List<String> requiredFiles = allText(enforcer, "file");
            assertThat(requiredFiles)
                    .as("missing-file guard for " + classifier)
                    .anyMatch(path -> path.replace('\\', '/')
                            .endsWith("staging/" + classifier + "/" + library));

            Element resourcesPlugin = pluginByArtifact(plugins, "maven-resources-plugin");
            assertThat(resourcesPlugin).as("resources plugin for " + classifier).isNotNull();
            assertThat(allText(resourcesPlugin, "targetPath"))
                    .contains("META-INF/livekit-ffi/" + classifier);
            assertThat(allText(resourcesPlugin, "outputDirectory"))
                    .anyMatch(path -> path.replace('\\', '/')
                            .contains("native-jar-input/" + classifier));

            Element jarPlugin = pluginByArtifact(plugins, "maven-jar-plugin");
            assertThat(jarPlugin).as("jar plugin for " + classifier).isNotNull();
            List<Element> jarExecutions = directChildren(
                    directChild(jarPlugin, "executions"), "execution");
            assertThat(jarExecutions).hasSize(1);
            Element jarExecution = jarExecutions.get(0);
            String executionId = text(directChild(jarExecution, "id"));
            assertThat(executionId).isEqualTo("attach-natives-" + classifier);
            assertThat(executionIds.add(executionId))
                    .as("duplicate maven-jar-plugin execution id " + executionId)
                    .isTrue();
            assertThat(classifiers.add(classifier)).isTrue();
            Element configuration = directChild(jarExecution, "configuration");
            assertThat(text(directChild(configuration, "classifier"))).isEqualTo(classifier);
            assertThat(allText(configuration, "include"))
                    .contains("META-INF/livekit-ffi/" + classifier + "/**");
        }
        assertThat(executionIds).hasSize(5);
        assertThat(classifiers).hasSize(5);
    }

    @Test
    void rootPomOssrhProfileConfiguresCentralPublishingAndGpgSigningOnlyWhenActivated()
            throws Exception {
        Path rootPom = reactorRoot().resolve("pom.xml");
        Document document = parse(rootPom);
        Element project = document.getDocumentElement();
        Element profiles = directChild(project, "profiles");
        assertThat(profiles).isNotNull();
        Element ossrhProfile = null;
        for (Element profile : directChildren(profiles, "profile")) {
            if ("ossrh".equals(text(directChild(profile, "id")))) {
                ossrhProfile = profile;
            }
        }
        assertThat(ossrhProfile).as("ossrh profile").isNotNull();
        Element plugins = directChild(directChild(ossrhProfile, "build"), "plugins");

        Element central = pluginByArtifact(plugins, "central-publishing-maven-plugin");
        assertThat(central).as("central-publishing-maven-plugin in ossrh profile").isNotNull();
        assertThat(text(directChild(central, "groupId"))).isEqualTo("org.sonatype.central");
        assertThat(text(directChild(central, "extensions"))).isEqualTo("true");
        Element centralConfiguration = directChild(central, "configuration");
        assertThat(text(directChild(centralConfiguration, "publishingServerId"))).isEqualTo("ossrh");
        assertThat(text(directChild(centralConfiguration, "autoPublish"))).isEqualTo("true");
        assertThat(text(directChild(centralConfiguration, "waitUntil"))).isEqualTo("published");

        Element gpg = pluginByArtifact(plugins, "maven-gpg-plugin");
        assertThat(gpg).as("maven-gpg-plugin in ossrh profile").isNotNull();
        assertThat(allText(gpg, "goal")).contains("sign");
        assertThat(allText(gpg, "phase")).contains("verify");
        assertThat(allText(gpg, "arg")).contains("--pinentry-mode", "loopback");

        Element defaultPlugins = directChild(directChild(project, "build"), "plugins");
        assertThat(pluginByArtifact(defaultPlugins, "maven-gpg-plugin"))
                .as("default builds must stay unsigned")
                .isNull();
        assertThat(pluginByArtifact(defaultPlugins, "central-publishing-maven-plugin"))
                .as("default builds must not publish to Maven Central")
                .isNull();
    }

    @Test
    void examplesPomSkipsDeployAndRootPomExcludesExamplesFromCentralPublishing() throws Exception {
        Path examplesPom = reactorRoot().resolve("livekit-rtc-examples/pom.xml");
        Document document = parse(examplesPom);
        Element plugins = directChild(directChild(document.getDocumentElement(), "build"), "plugins");

        Element deploy = pluginByArtifact(plugins, "maven-deploy-plugin");
        assertThat(deploy).as("maven-deploy-plugin in examples pom").isNotNull();
        assertThat(text(directChild(directChild(deploy, "configuration"), "skip"))).isEqualTo("true");

        // skipPublishing=true on the last reactor module would suppress the ENTIRE reactor
        // upload, not just this module. Exclusion must use excludeArtifacts in the root POM.
        Element central = pluginByArtifact(plugins, "central-publishing-maven-plugin");
        assertThat(central)
                .as("central-publishing-maven-plugin must not be configured in examples pom; "
                        + "skipPublishing=true would suppress the entire reactor upload")
                .isNull();

        // Verify the root POM ossrh profile excludes livekit-rtc-examples via excludeArtifacts.
        Path rootPom = reactorRoot().resolve("pom.xml");
        Document rootDocument = parse(rootPom);
        Element profiles = directChild(rootDocument.getDocumentElement(), "profiles");
        assertThat(profiles).as("profiles in root pom").isNotNull();
        Element ossrhProfile = null;
        for (Element profile : directChildren(profiles, "profile")) {
            if ("ossrh".equals(text(directChild(profile, "id")))) {
                ossrhProfile = profile;
            }
        }
        assertThat(ossrhProfile).as("ossrh profile in root pom").isNotNull();
        Element rootPlugins = directChild(directChild(ossrhProfile, "build"), "plugins");
        Element rootCentral = pluginByArtifact(rootPlugins, "central-publishing-maven-plugin");
        assertThat(rootCentral).as("central-publishing-maven-plugin in root ossrh profile").isNotNull();
        Element rootCentralConfig = directChild(rootCentral, "configuration");
        assertThat(allText(rootCentralConfig, "excludeArtifact"))
                .as("excludeArtifacts in root ossrh profile must include livekit-rtc-examples")
                .contains("livekit-rtc-examples");
    }

    private static Document parse(Path pom) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setNamespaceAware(false);
        try (InputStream input = Files.newInputStream(pom)) {
            return factory.newDocumentBuilder().parse(input);
        }
    }

    private static Element pluginByArtifact(Element plugins, String artifactId) {
        if (plugins == null) {
            return null;
        }
        for (Element plugin : directChildren(plugins, "plugin")) {
            if (artifactId.equals(text(directChild(plugin, "artifactId")))) {
                return plugin;
            }
        }
        return null;
    }

    private static Map<String, Element> executionsByPlugin(Element plugins, String artifactId) {
        Map<String, Element> result = new LinkedHashMap<>();
        Element plugin = pluginByArtifact(plugins, artifactId);
        if (plugin == null) {
            return result;
        }
        Element executions = directChild(plugin, "executions");
        if (executions == null) {
            return result;
        }
        for (Element execution : directChildren(executions, "execution")) {
            result.put(text(directChild(execution, "id")), execution);
        }
        return result;
    }

    private static List<Element> directChildren(Element parent, String name) {
        List<Element> result = new ArrayList<>();
        if (parent == null) {
            return result;
        }
        NodeList children = parent.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            Node node = children.item(i);
            if (node instanceof Element element && name.equals(element.getTagName())) {
                result.add(element);
            }
        }
        return result;
    }

    private static Element directChild(Element parent, String name) {
        List<Element> children = directChildren(parent, name);
        return children.isEmpty() ? null : children.get(0);
    }

    private static String text(Element element) {
        return element == null ? null : element.getTextContent().trim();
    }

    private static List<String> allText(Element root, String tagName) {
        List<String> result = new ArrayList<>();
        if (root == null) {
            return result;
        }
        NodeList nodes = root.getElementsByTagName(tagName);
        for (int i = 0; i < nodes.getLength(); i++) {
            result.add(nodes.item(i).getTextContent().trim());
        }
        return result;
    }

    private static Path reactorRoot() throws Exception {
        Path codeSource = Path.of(NativePackagingPomTest.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI());
        Path targetDir = Files.isDirectory(codeSource) ? codeSource : codeSource.getParent();
        // target/test-classes -> target -> livekit-rtc -> reactor root
        return targetDir.getParent().getParent().getParent();
    }
}
