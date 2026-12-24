/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.model;

import io.strimzi.api.kafka.model.connect.build.Artifact;
import io.strimzi.api.kafka.model.connect.build.Build;
import io.strimzi.api.kafka.model.connect.build.DownloadableArtifact;
import io.strimzi.api.kafka.model.connect.build.JarArtifact;
import io.strimzi.api.kafka.model.connect.build.MavenArtifact;
import io.strimzi.api.kafka.model.connect.build.OtherArtifact;
import io.strimzi.api.kafka.model.connect.build.Plugin;
import io.strimzi.api.kafka.model.connect.build.TgzArtifact;
import io.strimzi.api.kafka.model.connect.build.ZipArtifact;
import io.strimzi.operator.cluster.ClusterOperatorConfig;
import io.strimzi.operator.common.InvalidConfigurationException;
import io.strimzi.operator.common.Util;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * This class is used to generate the Dockerfile used by Kafka Connect Build. It takes the API definition with the
 * desired plugins and generates a Dockerfile which pulls and installs them. To generate the Dockerfile, it is using
 * the PrintWriter.
 */
public class KafkaConnectDockerfile {
    private static final String BASE_PLUGIN_PATH = "/opt/kafka/plugins/";
    private static final String ARTIFACTS_PATH = "/tmp/artifacts/";
    private static final String DOWNLOAD_STAGE = "downloadArtifacts";
    private static final String DEFAULT_MAVEN_IMAGE = "quay.io/strimzi/maven-builder:latest";

    // Maven group and artifact IDs (same rules as used by Maven itself)
    private static final Pattern MAVEN_ID_PATTERN = Pattern.compile("^[A-Za-z0-9_.-]+$");
    // Maven version cannot contain path separators or whitespace as it is used in paths and URLs
    private static final Pattern MAVEN_VERSION_PATTERN = Pattern.compile("^[^/\\\\\\s]+$");

    private final String dockerfile;

    private static Cmd run(String cmd, String... args) {
        return new Cmd(new StringBuilder(), cmd, args);
    }

    private static class Cmd {
        private final StringBuilder stringBuilder;
        boolean doneFirst = false;

        private Cmd(StringBuilder stringBuilder, String cmd, String... args) {
            this.stringBuilder = stringBuilder;
            append(cmd, args);
        }

        private Cmd append(String cmd, String[] args) {
            append(cmd);
            for (var s : args) {
                append(s);
            }
            return this;
        }

        private Cmd append(String str) {
            if (Objects.requireNonNull(str).isEmpty()) {
                throw new IllegalArgumentException();
            }
            checkNoLineBreaks(str);
            if (doneFirst) {
                stringBuilder.append(' ');
            }
            doneFirst = true;

            stringBuilder.append('\'');
            for (var i = 0; i < str.length(); i++) {
                char ch = str.charAt(i);
                if (ch == '\'') {
                    stringBuilder.append("'\"'\"'");
                } else {
                    stringBuilder.append(ch);
                }
            }
            stringBuilder.append('\'');
            return this;
        }

        public Cmd redirectTo(String str) {
            stringBuilder.append(" >");
            return append(str);
        }

        public Cmd pipeTo(String cmd, String... args) {
            stringBuilder.append(" |");
            return append(cmd, args);
        }

        public Cmd andRun(String cmd, String... args) {
            stringBuilder.append(" \\\n      &&");
            return append(cmd, args);
        }

        public String toString() {
            return stringBuilder.toString();
        }

    }

    /**
     * Generates the Dockerfile used to build the Kafka Connect image.
     *
     * @param fromImage     Image which should be used as a base image in the FROM statement
     * @param connectBuild  The Build definition from the API
     * @param sharedEnvironmentProvider  sharedEnvironmentProvider instance
     */
    public KafkaConnectDockerfile(String fromImage,
                                  Build connectBuild,
                                  SharedEnvironmentProvider sharedEnvironmentProvider) {
        String mavenBuilder = System.getenv().getOrDefault(ClusterOperatorConfig.STRIMZI_DEFAULT_MAVEN_BUILDER, DEFAULT_MAVEN_IMAGE);
        StringWriter stringWriter = new StringWriter();
        PrintWriter writer = new PrintWriter(stringWriter);

        printHeader(writer); // Print initial comment
        List<Plugin> plugins = connectBuild.getPlugins().stream()
                .filter(plugin -> !plugin.getArtifacts().isEmpty())
                .toList();
        if (!plugins.isEmpty()) {
            from(writer, checkNoLineBreaks(mavenBuilder) + " AS " + DOWNLOAD_STAGE);
            proxy(writer, sharedEnvironmentProvider);
            connectorPlugins(writer, plugins);
        }

        from(writer, fromImage); // Create FROM statement

        // COPY plugins when needed
        if (!plugins.isEmpty()) {
            writer.println("COPY --from=" + DOWNLOAD_STAGE + " " + ARTIFACTS_PATH + " " + BASE_PLUGIN_PATH);
            writer.println();
        }

        dockerfile = stringWriter.toString();

        writer.close();
    }

    private String mirrors(MavenArtifact mvn) {
        if (mvn.getMirrors() == null || mvn.getMirrors().isEmpty()) {
            return "";
        }

        StringBuilder mirrors = new StringBuilder("<mirrors>");
        for (int i = 0; i < mvn.getMirrors().size(); i++) {
            mirrors.append("<mirror><id>strimzi-mirror-").append(i).append("</id><url>")
                    .append(escapeXml(mvn.getMirrors().get(i).getUrl()))
                    .append("</url><mirrorOf>*</mirrorOf></mirror>");
        }
        mirrors.append("</mirrors>");
        return mirrors.toString();
    }

    private String assembleResourceUrl(String repo, MavenArtifact mvn, String extension) {
        return String.format("%s%s/%s/%s/%s-%s.%s",
                repo,
                mvn.getGroup().replace(".", "/"),
                mvn.getArtifact().replace(".", "/"),
                mvn.getVersion(),
                mvn.getArtifact(),
                mvn.getVersion(),
                extension);
    }

    /**
     * Generates the FROM statement to the Dockerfile. It uses the image passes in the parameter as the base image.
     *
     * @param writer        Writer for printing the Docker commands
     * @param fromImage     Base image which should be used
     */
    private void from(PrintWriter writer, String fromImage) {
        writer.println("FROM " + checkNoLineBreaks(fromImage));
        writer.println();
    }

    /**
     * Generates proxy arguments if set in the operator
     *
     * @param writer        Writer for printing the Docker commands
     * @param sharedEnvironmentProvider  sharedEnvironmentProvider instance
     */
    private void proxy(PrintWriter writer, SharedEnvironmentProvider sharedEnvironmentProvider) {
        String httpProxyValue = sharedEnvironmentProvider.value(ClusterOperatorConfig.HTTP_PROXY);
        if (httpProxyValue != null) {
            writer.println(String.format("ARG %s=%s", ClusterOperatorConfig.HTTP_PROXY.toLowerCase(Locale.ENGLISH), httpProxyValue));
            writer.println();
        }

        String httpsProxyValue = sharedEnvironmentProvider.value(ClusterOperatorConfig.HTTPS_PROXY);
        if (httpsProxyValue != null) {
            writer.println(String.format("ARG %s=%s", ClusterOperatorConfig.HTTPS_PROXY.toLowerCase(Locale.ENGLISH), httpsProxyValue));
            writer.println();
        }

        String noProxyValue = sharedEnvironmentProvider.value(ClusterOperatorConfig.NO_PROXY);
        if (noProxyValue != null) {
            writer.println(String.format("ARG %s=%s", ClusterOperatorConfig.NO_PROXY.toLowerCase(Locale.ENGLISH), noProxyValue));
            writer.println();
        }
    }

    /**
     * Adds the commands to download and possibly unpack the connector plugins
     *
     * @param writer    Writer for printing the Docker commands
     * @param plugins   List of plugins which should be added to the container image
     */
    private void connectorPlugins(PrintWriter writer, List<Plugin> plugins) {
        for (Plugin plugin : plugins)   {
            addPlugin(writer, plugin);
        }
    }

    /**
     * Adds a particular connector plugin to the container image. It will go through the individual artifacts and add
     * them one by one depending on their type.
     *
     * @param writer    Writer for printing the Docker commands
     * @param plugin    A single plugin which should be added to the new container image
     */
    private void addPlugin(PrintWriter writer, Plugin plugin)    {
        printSectionHeader(writer, "Connector plugin " + plugin.getName());

        String connectorPath = ARTIFACTS_PATH + plugin.getName();

        for (Artifact art : plugin.getArtifacts())  {
            if (art instanceof JarArtifact) {
                addJarArtifact(writer, connectorPath, (JarArtifact) art);
            } else if (art instanceof TgzArtifact) {
                addTgzArtifact(writer, connectorPath, (TgzArtifact) art);
            } else if (art instanceof ZipArtifact) {
                addZipArtifact(writer, connectorPath, (ZipArtifact) art);
            } else if (art instanceof MavenArtifact) {
                addMavenArtifact(writer, plugin.getName(), (MavenArtifact) art);
            } else if (art instanceof OtherArtifact) {
                addOtherArtifact(writer, connectorPath, (OtherArtifact) art);
            } else {
                throw new RuntimeException("Unexpected artifact type " + art.getType());
            }
        }
    }

    private static void checkUrlIsPresent(DownloadableArtifact art) {
        if (art.getUrl() == null || art.getUrl().isEmpty()) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact is missing a URL.");
        }
    }

    private static void checkGavIsValid(MavenArtifact art) {
        if (art.getGroup() == null || art.getGroup().isEmpty()) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact is missing a group ID.");
        } else if (!MAVEN_ID_PATTERN.matcher(art.getGroup()).matches()) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact has an invalid group ID. It can contain only letters, digits, '_', '-', and '.'.");
        }

        if (art.getArtifact() == null || art.getArtifact().isEmpty()) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact is missing an artifact ID.");
        } else if (!MAVEN_ID_PATTERN.matcher(art.getArtifact()).matches()) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact has an invalid artifact ID. It can contain only letters, digits, '_', '-', and '.'.");
        }

        if (art.getVersion() == null || art.getVersion().isEmpty()) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact is missing a version number.");
        } else if (!MAVEN_VERSION_PATTERN.matcher(art.getVersion()).matches()) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact has an invalid version number. It cannot contain '/', '\\', or whitespace.");
        }
    }

    private static void checkFileNameIsValid(OtherArtifact art) {
        if (art.getFileName() != null
                && (art.getFileName().isEmpty() || art.getFileName().contains("/") || ".".equals(art.getFileName()) || "..".equals(art.getFileName()))) {
            throw new InvalidConfigurationException("`" + art.getType() + "` artifact has an invalid file name. It cannot be empty, '.', or '..', and cannot contain '/'.");
        }
    }

    private static String checkNoLineBreaks(String value)  {
        if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
            throw new InvalidConfigurationException("Kafka Connect Build configuration contains a value with a line break: "
                    + value.replace("\r", "\\r").replace("\n", "\\n"));
        }

        return value;
    }

    private Cmd downloadArtifact(String artifactDir, String artifactPath, DownloadableArtifact artifact)  {
        Cmd cmd = run("mkdir", "-p", artifactDir);

        if (Boolean.TRUE.equals(artifact.getInsecure()))    {
            return cmd.andRun("curl", "-f", "-k", "-L", "--output", artifactPath, artifact.getUrl());
        } else {
            return cmd.andRun("curl", "-f", "-L", "--output", artifactPath, artifact.getUrl());
        }
    }

    /**
     * Add command sequence for downloading files and checking their checksums.
     *
     * @param writer            Writer for printing the Docker commands
     * @param connectorPath     Path where the connector to which this artifact belongs should be downloaded
     * @param jar               The JAR-type artifact
     */
    private void addJarArtifact(PrintWriter writer, String connectorPath, JarArtifact jar) {
        checkUrlIsPresent(jar);
        String artifactHash = Util.hashStub(jar.getUrl());
        String artifactDir = connectorPath + "/" + artifactHash;
        String artifactPath = artifactDir + "/" + artifactHash + ".jar";
        addUnmodifiedArtifact(writer, jar, artifactDir, artifactPath);
    }

    /**
     * Add command sequence for downloading files and checking their checksums.
     *
     * @param writer            Writer for printing the Docker commands
     * @param connectorPath     Path where the connector to which this artifact belongs should be downloaded
     * @param other             The Other-type artifact
     */
    private void addOtherArtifact(PrintWriter writer, String connectorPath, OtherArtifact other) {
        checkUrlIsPresent(other);
        checkFileNameIsValid(other);
        String artifactHash = Util.hashStub(other.getUrl());
        String artifactDir = connectorPath + "/" + artifactHash;
        String fileName = other.getFileName() != null ? other.getFileName() : artifactHash;
        String artifactPath = artifactDir + "/" + fileName;

        addUnmodifiedArtifact(writer, other, artifactDir, artifactPath);
    }

    /**
     * Adds download command for artifacts which are just downloaded without any unpacking or other processing.
     * @param writer            Writer for printing the Docker commands
     * @param art               Artifact which should be downloaded
     * @param artifactDir       Directory into which the artifact should be downloaded
     * @param artifactPath      Full path of the artifact
     */
    private void addUnmodifiedArtifact(PrintWriter writer, DownloadableArtifact art, String artifactDir, String artifactPath) {
        Cmd run = downloadArtifact(artifactDir, artifactPath, art);

        if (art.getSha512sum() != null && !art.getSha512sum().isEmpty()) {
            // Checksum exists => we need to check it
            String shaFile = artifactPath + ".sha512";
            run.andRun("echo", art.getSha512sum() + " " + artifactPath)
                    .redirectTo(shaFile)
                .andRun("sha512sum", "-c", shaFile)
                .andRun("rm", "-f", shaFile);
        }
        writer.append("RUN ").println(run);
        writer.println();
    }

    /**
     * Add command sequence for downloading and unpacking TAR.GZ archives and checking their checksums.
     *
     * @param writer            Writer for printing the Docker commands
     * @param connectorPath     Path where the connector to which this artifact belongs should be downloaded
     * @param tgz               The TGZ-type artifact
     */
    private void addTgzArtifact(PrintWriter writer, String connectorPath, TgzArtifact tgz) {
        checkUrlIsPresent(tgz);
        String artifactHash = Util.hashStub(tgz.getUrl());
        String artifactDir = connectorPath + "/" + artifactHash;
        String archivePath = connectorPath + "/" + artifactHash + ".tgz";

        Cmd run = downloadArtifact(artifactDir, archivePath, tgz);

        if (tgz.getSha512sum() != null && !tgz.getSha512sum().isEmpty()) {
            // Checksum exists => we need to check it
            String shaFile = archivePath + ".sha512";
            run.andRun("echo", tgz.getSha512sum() + " " + archivePath)
                    .redirectTo(shaFile)
                .andRun("sha512sum", "-c", shaFile)
                .andRun("rm", "-f", shaFile);
        }
        run.andRun("tar", "xvfz", archivePath, "-C", artifactDir)
            .andRun("rm", "-vf", archivePath);
        writer.append("RUN ").println(run);
        writer.println();
    }

    /**
     * Add command sequence for downloading and unpacking ZIP archives and checking their checksums.
     *
     * @param writer            Writer for printing the Docker commands
     * @param connectorPath     Path where the connector to which this artifact belongs should be downloaded
     * @param zip               The ZIP-type artifact
     */
    private void addZipArtifact(PrintWriter writer, String connectorPath, ZipArtifact zip) {
        checkUrlIsPresent(zip);
        String artifactHash = Util.hashStub(zip.getUrl());
        String artifactDir = connectorPath + "/" + artifactHash;
        String archivePath = connectorPath + "/" + artifactHash + ".zip";

        Cmd run = downloadArtifact(artifactDir, archivePath, zip);

        if (zip.getSha512sum() != null && !zip.getSha512sum().isEmpty()) {
            // Checksum exists => we need to check it
            String shaFile = archivePath + ".sha512";
            run.andRun("echo", zip.getSha512sum() + " " + archivePath)
                    .redirectTo(shaFile)
                .andRun("sha512sum", "-c", shaFile)
                .andRun("rm", "-f", shaFile);
        }

        run.andRun("unzip", archivePath, "-d", artifactDir)
            .andRun("find", artifactDir, "-type", "l").pipeTo("xargs", "rm", "-f")
            .andRun("rm", "-vf", archivePath);

        writer.append("RUN ").println(run);
        writer.println();
    }

    /**
     * Add command sequence for downloading Maven artifact
     *
     * @param writer            Writer for printing the Docker commands
     * @param connectorName     Name of the connector to which this artifact belongs should be downloaded
     * @param mvn               The maven artifact
     */
    private void addMavenArtifact(PrintWriter writer, String connectorName, MavenArtifact mvn) {
        checkGavIsValid(mvn);
        String repo = mvn.getRepository() == null ? MavenArtifact.DEFAULT_REPOSITORY : maybeAppendSlash(mvn.getRepository());
        String artifactHash = Util.hashStub(mvn.getGroup() + "/" + mvn.getArtifact() + "/" + mvn.getVersion());
        String artifactDir = connectorName + "/" + artifactHash;
        String outputDir = ARTIFACTS_PATH + artifactDir;
        // Keep Maven build inputs outside the directory that is copied into the runtime image.
        String workDir = "/tmp/maven/" + artifactDir;
        String pomFile = workDir + "/pom.xml";
        String settingsFile = workDir + "/settings.xml";
        String jarFile = outputDir + "/" + mvn.getArtifact() + "-" + mvn.getVersion() + ".jar";
        String settingsXml = "<settings xmlns=\"http://maven.apache.org/SETTINGS/1.0.0\">" + mirrors(mvn) + "<profiles><profile><id>download</id><repositories><repository><id>custom-repo</id><url>" + escapeXml(repo) + "</url></repository></repositories></profile></profiles><activeProfiles><activeProfile>download</activeProfile></activeProfiles></settings>";

        String includeScopeParam = "-DincludeScope=" + (mvn.getIncludeScope() != null ? mvn.getIncludeScope().toValue() : "");
        Cmd cmd;
        if (Boolean.TRUE.equals(mvn.getInsecure())) {
            // Insecure download => disables TLS certificate checks in curl and Maven commands
            cmd = run("curl", "-f", "-k", "-L", "--create-dirs", "--output", pomFile, assembleResourceUrl(repo, mvn, "pom"))
                    .andRun("echo", settingsXml).redirectTo(settingsFile)
                    .andRun("mvn", "dependency:copy-dependencies", "-s", settingsFile, "-DoutputDirectory=" + outputDir, includeScopeParam,
                            "-Daether.connector.https.securityMode=insecure", "-Dmaven.wagon.http.ssl.insecure=true", "-Dmaven.wagon.http.ssl.allowall=true",
                            "-Dmaven.wagon.http.ssl.ignore.validity.dates=true", "-f", pomFile)
                    .andRun("curl", "-f", "-k", "-L", "--create-dirs", "--output", jarFile, assembleResourceUrl(repo, mvn, "jar"));
        } else {
            cmd = run("curl", "-f", "-L", "--create-dirs", "--output", pomFile, assembleResourceUrl(repo, mvn, "pom"))
                    .andRun("echo", settingsXml).redirectTo(settingsFile)
                    .andRun("mvn", "dependency:copy-dependencies", "-s", settingsFile, "-DoutputDirectory=" + outputDir, includeScopeParam, "-f", pomFile)
                    .andRun("curl", "-f", "-L", "--create-dirs", "--output", jarFile, assembleResourceUrl(repo, mvn, "jar"));
        }

        writer.append("RUN ").println(cmd);
        writer.println();
    }

    /**
     * Ensures the string ends with a slash.
     *
     * @param checked The string to check whether contains the slash as the last character
     * @return The string with slash ('/') as the last character
     */
    private String maybeAppendSlash(String checked) {
        if (checked.lastIndexOf('/') + 1 == checked.length()) {
            return checked;
        } else {
            return checked + "/";
        }
    }

    /**
     * Internal method which prints the section header into the Dockerfile. This makes it more human readable.
     *
     * @param sectionName   Name of the section for which is this header printed
     */
    private void printSectionHeader(PrintWriter writer, String sectionName)   {
        writer.println("##########");
        writer.println("# " + sectionName);
        writer.println("##########");
    }

    /**
     * Prints the file header which is on the beginning of the Dockerfile.
     */
    private void printHeader(PrintWriter writer)   {
        writer.println("##############################");
        writer.println("##############################");
        writer.println("# This file is automatically generated by the Strimzi Cluster Operator");
        writer.println("# Any changes to this file will be ignored and overwritten!");
        writer.println("##############################");
        writer.println("##############################");
        writer.println();
    }

    /**
     * Returns the generated Dockerfile for building new Kafka Connect image with additional connectors.
     *
     * @return  Dockerfile
     */
    public String getDockerfile() {
        return dockerfile;
    }

    /**
     * Returns the hash stub identifying the Dockerfile. This can be used to detect changes.
     *
     * @return  Dockerfile hash stub
     */
    public String hashStub()    {
        return Util.hashStub(dockerfile);
    }

    /**
     * This method escapes some of the basic XML characters. This is used when generating the Maven settings XML file.
     * This method is not perfect - but for this use case it seems as an easier solution then including something like
     * Apache Commons as a dependency.
     *
     * @param text  The text which should be escaped
     *
     * @return  Escaped text
     */
    private static String escapeXml(String text)   {
        StringBuilder sb = new StringBuilder();

        text.codePoints().forEach(c -> {
            switch (c) {
                case '<':
                    sb.append("&lt;");
                    break;
                case '>':
                    sb.append("&gt;");
                    break;
                case '&':
                    sb.append("&amp;");
                    break;
                case '\"':
                    sb.append("&quot;");
                    break;
                case '\'':
                    sb.append("&apos;");
                    break;
                default:
                    if (c > 0x7e) {
                        sb.append("&#").append(c).append(";");
                    } else {
                        sb.append(Character.toChars(c));
                    }
            }
        });

        return sb.toString();
    }
}
