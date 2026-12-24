/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.utils;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.ConfigMapVolumeSourceBuilder;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.fabric8.kubernetes.api.model.VolumeMountBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.LocalPortForward;
import io.fabric8.kubernetes.client.dsl.ExecWatch;
import io.fabric8.kubernetes.client.dsl.NonDeletingOperation;
import io.skodjob.kubetest4j.resources.KubeResourceManager;
import io.strimzi.api.kafka.model.common.template.AdditionalVolume;
import io.strimzi.api.kafka.model.common.template.AdditionalVolumeBuilder;
import io.strimzi.api.kafka.model.common.template.ContainerEnvVar;
import io.strimzi.api.kafka.model.common.template.ContainerEnvVarBuilder;
import io.strimzi.api.kafka.model.common.template.ContainerTemplate;
import io.strimzi.api.kafka.model.common.template.MetadataTemplate;
import io.strimzi.api.kafka.model.common.template.PodTemplate;
import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaResources;
import io.strimzi.api.kafka.model.kafka.entityoperator.EntityOperatorSpec;
import io.strimzi.api.kafka.model.kafka.entityoperator.EntityOperatorTemplate;
import io.strimzi.operator.common.model.Labels;
import io.strimzi.systemtest.Environment;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jacoco.agent.AgentJar;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.zip.ZipFile;

/**
 * Opt-in collection of JaCoCo code coverage from the operator pods (Cluster Operator, Topic Operator and User Operator)
 * during the system tests.
 *
 * <p>Everything in this class is a no-op unless the {@value #ENABLED_PROPERTY} system property is {@code true} (set by
 * the {@code coverage} Maven profile of the {@code systemtest} module).</p>
 *
 * <p>How it works:</p>
 * <ul>
 *     <li>The JaCoCo agent jar is shipped in a ConfigMap and mounted into the operator containers. The agent is added
 *     only to the operator JVM through the {@code JAVA_OPTS} environment variable (read by {@code launch_java.sh}) and
 *     runs in {@code tcpserver} mode bound to the loopback interface of the Pod.</li>
 *     <li>Before an instrumented Pod is deleted or restarted, its coverage data is pulled through a port-forward
 *     (no extra JVM is started inside the memory-limited operator container). The data is never reset, so every dump
 *     is a superset of the previous ones from the same JVM and dumping more often is harmless.</li>
 *     <li>The operator jars are copied once from the first instrumented Pod which runs the version under test, so the
 *     report is built from the exact class files the Pods ran.</li>
 * </ul>
 *
 * <p>Collecting coverage is best-effort: all failures are logged and never fail the tests or their cleanup.</p>
 */
public final class CoverageUtils {
    private static final Logger LOGGER = LogManager.getLogger(CoverageUtils.class);

    /**
     * System property enabling the coverage collection.
     */
    public static final String ENABLED_PROPERTY = "strimzi.coverage.enabled";

    /**
     * System property with the directory where the coverage data and the class files are stored.
     */
    public static final String DIR_PROPERTY = "strimzi.coverage.dir";

    /**
     * System property with the Strimzi version under test. Images with operator jars of a different version (e.g.
     * older releases used in upgrade tests) are kept apart from the coverage data used for the report.
     */
    public static final String VERSION_PROPERTY = "strimzi.coverage.version";

    /**
     * Label marking the instrumented Pods.
     */
    public static final String COVERAGE_LABEL = "test.strimzi.io/jacoco";

    /**
     * Annotation with the "container=port" pairs of the JaCoCo agents running in the Pod.
     */
    public static final String PORTS_ANNOTATION = "test.strimzi.io/jacoco-ports";

    private static final boolean ENABLED = Boolean.getBoolean(ENABLED_PROPERTY);

    private static final String CONFIG_MAP_NAME = "strimzi-systemtest-jacoco-agent";
    private static final String VOLUME_NAME = "strimzi-systemtest-jacoco-agent";
    // Additional volumes of the operands have to be mounted under /mnt
    private static final String MOUNT_PATH = "/mnt/jacoco";
    private static final String AGENT_JAR_NAME = "jacocoagent.jar";
    private static final String JAVA_OPTS = "JAVA_OPTS";

    private static final String TOPIC_OPERATOR_CONTAINER = "topic-operator";
    private static final String USER_OPERATOR_CONTAINER = "user-operator";
    private static final int CLUSTER_OPERATOR_PORT = 6300;
    // The Topic and User Operators share the network namespace of the Entity Operator Pod, so they need different ports
    private static final int TOPIC_OPERATOR_PORT = 6300;
    private static final int USER_OPERATOR_PORT = 6301;

    private static final String OPERATOR_LIB_DIR = "/opt/strimzi/lib";
    private static final List<String> MODULES = List.of("api", "certificate-issuer", "cluster-operator", "config-model",
        "operator-common", "topic-operator", "user-operator");
    private static final Pattern MODULE_JAR = Pattern.compile("io\\.strimzi\\.(" + String.join("|", MODULES) + ")-(.+)\\.jar");

    private static final AtomicLong DUMP_SEQUENCE = new AtomicLong();
    private static final Object IMAGE_LOCK = new Object();
    // Image digest -> whether it is the image under test (its class files are in the classes directory)
    private static final Map<String, Boolean> IMAGES = new HashMap<>();
    private static String classesImageDigest = null;
    private static byte[] agentJar = null;

    private CoverageUtils() { }

    /**
     * @return  true when the coverage collection is enabled
     */
    public static boolean isEnabled() {
        return ENABLED;
    }

    /**
     * Adds the JaCoCo agent to the Cluster Operator Deployment and creates the agent ConfigMap in its Namespace.
     *
     * @param deployment    Cluster Operator Deployment which is about to be created
     */
    public static void instrumentClusterOperator(Deployment deployment) {
        if (!ENABLED) {
            return;
        }

        if (!ensureAgentConfigMap(deployment.getMetadata().getNamespace())) {
            return;
        }

        PodTemplateSpec template = deployment.getSpec().getTemplate();
        PodSpec podSpec = template.getSpec();
        Container container = podSpec.getContainers().get(0);

        container.setEnv(withAgentInJavaOpts(container.getEnv(), CLUSTER_OPERATOR_PORT));
        container.setVolumeMounts(withAgentVolumeMount(container.getVolumeMounts()));

        List<Volume> volumes = new ArrayList<>(Optional.ofNullable(podSpec.getVolumes()).orElse(List.of()));
        if (volumes.stream().noneMatch(volume -> VOLUME_NAME.equals(volume.getName()))) {
            volumes.add(new VolumeBuilder()
                .withName(VOLUME_NAME)
                .withConfigMap(new ConfigMapVolumeSourceBuilder().withName(CONFIG_MAP_NAME).build())
                .build());
        }
        podSpec.setVolumes(volumes);

        ObjectMeta metadata = Optional.ofNullable(template.getMetadata()).orElseGet(ObjectMeta::new);
        metadata.setLabels(withEntry(metadata.getLabels(), COVERAGE_LABEL, "true"));
        metadata.setAnnotations(withEntry(metadata.getAnnotations(), PORTS_ANNOTATION, container.getName() + "=" + CLUSTER_OPERATOR_PORT));
        template.setMetadata(metadata);

        LOGGER.info("Coverage: JaCoCo agent added to Cluster Operator {}/{}", deployment.getMetadata().getNamespace(), deployment.getMetadata().getName());
    }

    /**
     * Adds the JaCoCo agent to the Topic and User Operators of the Kafka cluster (through the Entity Operator template)
     * and creates the agent ConfigMap in its Namespace. Values configured by the test are kept. The method is
     * idempotent, so it can be called on every create and update of the Kafka resource.
     *
     * @param kafka     Kafka resource which is about to be created or updated
     */
    public static void instrumentKafka(Kafka kafka) {
        if (!ENABLED || kafka.getSpec() == null || kafka.getSpec().getEntityOperator() == null) {
            return;
        }

        EntityOperatorSpec entityOperator = kafka.getSpec().getEntityOperator();
        if (entityOperator.getTopicOperator() == null && entityOperator.getUserOperator() == null) {
            return;
        }

        if (!ensureAgentConfigMap(kafka.getMetadata().getNamespace())) {
            return;
        }

        EntityOperatorTemplate template = Optional.ofNullable(entityOperator.getTemplate()).orElseGet(EntityOperatorTemplate::new);
        PodTemplate pod = Optional.ofNullable(template.getPod()).orElseGet(PodTemplate::new);
        MetadataTemplate metadata = Optional.ofNullable(pod.getMetadata()).orElseGet(MetadataTemplate::new);

        List<String> ports = new ArrayList<>();
        if (entityOperator.getTopicOperator() != null) {
            template.setTopicOperatorContainer(withAgent(template.getTopicOperatorContainer(), TOPIC_OPERATOR_PORT));
            ports.add(TOPIC_OPERATOR_CONTAINER + "=" + TOPIC_OPERATOR_PORT);
        }
        if (entityOperator.getUserOperator() != null) {
            template.setUserOperatorContainer(withAgent(template.getUserOperatorContainer(), USER_OPERATOR_PORT));
            ports.add(USER_OPERATOR_CONTAINER + "=" + USER_OPERATOR_PORT);
        }

        List<AdditionalVolume> volumes = new ArrayList<>(Optional.ofNullable(pod.getVolumes()).orElse(List.of()));
        if (volumes.stream().noneMatch(volume -> VOLUME_NAME.equals(volume.getName()))) {
            volumes.add(new AdditionalVolumeBuilder()
                .withName(VOLUME_NAME)
                .withConfigMap(new ConfigMapVolumeSourceBuilder().withName(CONFIG_MAP_NAME).build())
                .build());
        }
        pod.setVolumes(volumes);

        metadata.setLabels(withEntry(metadata.getLabels(), COVERAGE_LABEL, "true"));
        metadata.setAnnotations(withEntry(metadata.getAnnotations(), PORTS_ANNOTATION, String.join(",", ports)));
        pod.setMetadata(metadata);
        template.setPod(pod);
        entityOperator.setTemplate(template);
    }

    /**
     * Dumps the coverage data of all instrumented Pods in the whole cluster.
     *
     * @param reason    why the dump is done (only for logging)
     */
    public static void dumpAll(String reason) {
        if (!ENABLED) {
            return;
        }

        try {
            List<Pod> pods = client().pods().inAnyNamespace().withLabel(COVERAGE_LABEL, "true").list().getItems();
            LOGGER.info("Coverage: dumping {} instrumented Pod(s) ({})", pods.size(), reason);
            pods.forEach(CoverageUtils::dumpPod);
        } catch (Exception e) {
            LOGGER.warn("Coverage: failed to list instrumented Pods ({})", reason, e);
        }
    }

    /**
     * Dumps the coverage data of all instrumented Pods in the Namespace. Use it before a test deletes or restarts
     * the Cluster Operator.
     *
     * @param namespaceName     Namespace with the instrumented Pods
     * @param reason            why the dump is done (only for logging)
     */
    public static void dumpNamespace(String namespaceName, String reason) {
        if (!ENABLED) {
            return;
        }

        try {
            List<Pod> pods = client().pods().inNamespace(namespaceName).withLabel(COVERAGE_LABEL, "true").list().getItems();
            LOGGER.info("Coverage: dumping {} instrumented Pod(s) in Namespace {} ({})", pods.size(), namespaceName, reason);
            pods.forEach(CoverageUtils::dumpPod);
        } catch (Exception e) {
            LOGGER.warn("Coverage: failed to list instrumented Pods in Namespace {} ({})", namespaceName, reason, e);
        }
    }

    /**
     * Dumps the coverage data of the Entity Operator Pod of the Kafka cluster.
     *
     * @param namespaceName     Namespace of the Kafka cluster
     * @param clusterName       Name of the Kafka cluster
     * @param reason            why the dump is done (only for logging)
     */
    public static void dumpEntityOperator(String namespaceName, String clusterName, String reason) {
        if (!ENABLED) {
            return;
        }

        try {
            List<Pod> pods = client().pods().inNamespace(namespaceName)
                .withLabel(COVERAGE_LABEL, "true")
                .withLabel(Labels.STRIMZI_NAME_LABEL, KafkaResources.entityOperatorDeploymentName(clusterName))
                .list().getItems();
            LOGGER.info("Coverage: dumping Entity Operator of Kafka {}/{} ({})", namespaceName, clusterName, reason);
            pods.forEach(CoverageUtils::dumpPod);
        } catch (Exception e) {
            LOGGER.warn("Coverage: failed to list Entity Operator Pods of Kafka {}/{} ({})", namespaceName, clusterName, reason, e);
        }
    }

    ////////////////////
    // Instrumentation
    ////////////////////

    private static String agentOption(int port) {
        return "-javaagent:" + MOUNT_PATH + "/" + AGENT_JAR_NAME + "=output=tcpserver,address=127.0.0.1,port=" + port + ",includes=io.strimzi.*";
    }

    private static List<EnvVar> withAgentInJavaOpts(List<EnvVar> env, int port) {
        List<EnvVar> result = new ArrayList<>(Optional.ofNullable(env).orElse(List.of()));
        Optional<EnvVar> javaOpts = result.stream().filter(envVar -> JAVA_OPTS.equals(envVar.getName())).findFirst();

        if (javaOpts.isEmpty()) {
            result.add(new EnvVar(JAVA_OPTS, agentOption(port), null));
        } else if (javaOpts.get().getValue() != null && !javaOpts.get().getValue().contains(AGENT_JAR_NAME)) {
            javaOpts.get().setValue(javaOpts.get().getValue() + " " + agentOption(port));
        }

        return result;
    }

    private static List<VolumeMount> withAgentVolumeMount(List<VolumeMount> volumeMounts) {
        List<VolumeMount> result = new ArrayList<>(Optional.ofNullable(volumeMounts).orElse(List.of()));

        if (result.stream().noneMatch(volumeMount -> VOLUME_NAME.equals(volumeMount.getName()))) {
            result.add(new VolumeMountBuilder()
                .withName(VOLUME_NAME)
                .withMountPath(MOUNT_PATH)
                .withReadOnly(true)
                .build());
        }

        return result;
    }

    private static ContainerTemplate withAgent(ContainerTemplate containerTemplate, int port) {
        ContainerTemplate result = Optional.ofNullable(containerTemplate).orElseGet(ContainerTemplate::new);

        List<ContainerEnvVar> env = new ArrayList<>(Optional.ofNullable(result.getEnv()).orElse(List.of()));
        Optional<ContainerEnvVar> javaOpts = env.stream().filter(envVar -> JAVA_OPTS.equals(envVar.getName())).findFirst();

        if (javaOpts.isEmpty()) {
            env.add(new ContainerEnvVarBuilder().withName(JAVA_OPTS).withValue(agentOption(port)).build());
        } else if (javaOpts.get().getValue() != null && !javaOpts.get().getValue().contains(AGENT_JAR_NAME)) {
            javaOpts.get().setValue(javaOpts.get().getValue() + " " + agentOption(port));
        }

        result.setEnv(env);
        result.setVolumeMounts(withAgentVolumeMount(result.getVolumeMounts()));

        return result;
    }

    private static Map<String, String> withEntry(Map<String, String> map, String key, String value) {
        Map<String, String> result = new LinkedHashMap<>(Optional.ofNullable(map).orElse(Map.of()));
        result.put(key, value);
        return result;
    }

    private static synchronized byte[] agentJar() throws IOException {
        if (agentJar == null) {
            try (InputStream is = AgentJar.getResourceAsStream()) {
                agentJar = is.readAllBytes();
            }
        }

        return agentJar;
    }

    /**
     * @return  true when the ConfigMap exists, false otherwise. Without the ConfigMap the instrumented Pods would never
     *          start (missing volume), so the instrumentation has to be skipped.
     */
    private static boolean ensureAgentConfigMap(String namespaceName) {
        try {
            ConfigMap configMap = new ConfigMapBuilder()
                .withNewMetadata()
                    .withName(CONFIG_MAP_NAME)
                    .withNamespace(namespaceName)
                .endMetadata()
                .addToBinaryData(AGENT_JAR_NAME, Base64.getEncoder().encodeToString(agentJar()))
                .build();

            // Not tracked by the KubeResourceManager on purpose: it can be called while the KubeResourceManager is
            // creating another resource. It is removed together with the Namespace.
            client().configMaps().inNamespace(namespaceName).resource(configMap).createOr(NonDeletingOperation::update);
            return true;
        } catch (IOException | RuntimeException e) {
            LOGGER.warn("Coverage: failed to create the JaCoCo agent ConfigMap in Namespace {}, the operators there will not be instrumented", namespaceName, e);
            return false;
        }
    }

    ////////////////////
    // Dumping
    ////////////////////

    private static void dumpPod(Pod pod) {
        String namespaceName = pod.getMetadata().getNamespace();
        String podName = pod.getMetadata().getName();

        try {
            Map<String, Integer> ports = parsePorts(Optional.ofNullable(pod.getMetadata().getAnnotations()).orElse(Map.of()).get(PORTS_ANNOTATION));

            if (pod.getStatus() == null || pod.getStatus().getContainerStatuses() == null) {
                return;
            }

            for (ContainerStatus status : pod.getStatus().getContainerStatuses()) {
                Integer port = ports.get(status.getName());

                if (port != null && status.getState() != null && status.getState().getRunning() != null) {
                    dumpContainer(namespaceName, podName, status, port);
                }
            }
        } catch (Exception e) {
            LOGGER.warn("Coverage: failed to dump Pod {}/{}", namespaceName, podName, e);
        }
    }

    private static Map<String, Integer> parsePorts(String annotation) {
        if (annotation == null || annotation.isBlank()) {
            return Map.of();
        }

        return Arrays.stream(annotation.split(","))
            .map(String::trim)
            .filter(pair -> pair.contains("="))
            .collect(Collectors.toMap(pair -> pair.substring(0, pair.indexOf('=')), pair -> Integer.parseInt(pair.substring(pair.indexOf('=') + 1)), (a, b) -> a));
    }

    private static void dumpContainer(String namespaceName, String podName, ContainerStatus status, int port) {
        String containerName = status.getName();

        try {
            boolean underTest = isImageUnderTest(namespaceName, podName, status);
            Path dir = coverageDir().resolve(underTest ? "exec" : "exec-other-images");
            Files.createDirectories(dir);
            Path file = dir.resolve(String.format("%s-%s-%s-%d-%d.exec", testName(), podName, containerName, System.currentTimeMillis(), DUMP_SEQUENCE.incrementAndGet()));

            try (LocalPortForward portForward = client().pods().inNamespace(namespaceName).withName(podName).portForward(port)) {
                JacocoDumpClient.dumpToFile(portForward.getLocalPort(), file);
            }

            LOGGER.info("Coverage: dumped {}/{}/{} to {}", namespaceName, podName, containerName, file);
        } catch (IOException | RuntimeException e) {
            LOGGER.warn("Coverage: failed to dump {}/{}/{}: {}", namespaceName, podName, containerName, e.getMessage());
        }
    }

    private static String testName() {
        try {
            ExtensionContext context = KubeResourceManager.get().getTestContext();

            if (context != null) {
                String className = context.getTestClass().map(Class::getSimpleName).orElse("unknown");
                return context.getTestMethod().map(method -> className + "." + method.getName()).orElse(className);
            }
        } catch (Exception e) {
            LOGGER.debug("Coverage: failed to get the test name", e);
        }

        return "unknown";
    }

    private static Path coverageDir() {
        return Paths.get(System.getProperty(DIR_PROPERTY, Environment.TEST_LOG_DIR + "/coverage")).toAbsolutePath();
    }

    ////////////////////
    // Class files
    ////////////////////

    private static String imageDigest(ContainerStatus status) {
        String imageId = Optional.ofNullable(status.getImageID()).orElse(status.getImage());
        int at = imageId.lastIndexOf('@');
        return at >= 0 ? imageId.substring(at + 1) : imageId;
    }

    /**
     * Checks whether the container runs the image under test. The first time an image runs the operator jars of the
     * version under test, its jars are copied to the classes directory and the image becomes the image under test.
     */
    private static boolean isImageUnderTest(String namespaceName, String podName, ContainerStatus status) {
        String digest = imageDigest(status);

        synchronized (IMAGE_LOCK) {
            Boolean known = IMAGES.get(digest);
            if (known != null) {
                return known;
            }

            if (classesImageDigest != null) {
                LOGGER.warn("Coverage: {}/{}/{} runs image {} ({}) which is not the image the class files were copied from ({}). Its coverage is stored apart.",
                    namespaceName, podName, status.getName(), status.getImage(), digest, classesImageDigest);
                IMAGES.put(digest, false);
                return false;
            }

            Map<String, String> jars = listOperatorJars(namespaceName, podName, status.getName());
            if (jars == null) {
                // Listing failed, try again with the next dump
                return false;
            }

            String expectedVersion = System.getProperty(VERSION_PROPERTY);
            if (jars.isEmpty() || (expectedVersion != null && !jars.values().stream().allMatch(expectedVersion::equals))) {
                LOGGER.warn("Coverage: {}/{}/{} runs image {} with operator jars {} which do not match the version under test {}. Its coverage is stored apart.",
                    namespaceName, podName, status.getName(), status.getImage(), jars, expectedVersion);
                IMAGES.put(digest, false);
                return false;
            }

            if (copyOperatorJars(namespaceName, podName, status.getName(), jars)) {
                classesImageDigest = digest;
                IMAGES.put(digest, true);
                writeImageInfo(status);
                return true;
            }

            return false;
        }
    }

    /**
     * @return  map of module name to version of the operator jars in the container, or null when the listing failed
     */
    private static Map<String, String> listOperatorJars(String namespaceName, String podName, String containerName) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        try (ExecWatch watch = client().pods().inNamespace(namespaceName).withName(podName).inContainer(containerName)
                .writingOutput(out)
                .exec("ls", "-1", OPERATOR_LIB_DIR)) {
            Integer exitCode = watch.exitCode().get(60, TimeUnit.SECONDS);
            if (exitCode == null || exitCode != 0) {
                LOGGER.warn("Coverage: listing {} in {}/{}/{} failed with exit code {}", OPERATOR_LIB_DIR, namespaceName, podName, containerName, exitCode);
                return null;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Coverage: listing {} in {}/{}/{} was interrupted", OPERATOR_LIB_DIR, namespaceName, podName, containerName);
            return null;
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            LOGGER.warn("Coverage: listing {} in {}/{}/{} failed: {}", OPERATOR_LIB_DIR, namespaceName, podName, containerName, e.getMessage());
            return null;
        }

        Map<String, String> jars = new LinkedHashMap<>();
        for (String line : out.toString(StandardCharsets.UTF_8).split("\\R")) {
            Matcher matcher = MODULE_JAR.matcher(line.trim());
            if (matcher.matches()) {
                jars.put(matcher.group(1), matcher.group(2));
            }
        }

        return jars;
    }

    private static boolean copyOperatorJars(String namespaceName, String podName, String containerName, Map<String, String> jars) {
        Path classesDir = coverageDir().resolve("classes");

        try {
            Files.createDirectories(classesDir);

            for (Map.Entry<String, String> jar : jars.entrySet()) {
                String source = OPERATOR_LIB_DIR + "/io.strimzi." + jar.getKey() + "-" + jar.getValue() + ".jar";
                // Stored without the version, so the report can refer to them by the module name
                Path target = classesDir.resolve(jar.getKey() + ".jar");

                try (InputStream is = client().pods().inNamespace(namespaceName).withName(podName).inContainer(containerName).file(source).read()) {
                    Files.copy(is, target, StandardCopyOption.REPLACE_EXISTING);
                }

                // A truncated jar would break the whole report, so check it is a complete archive with classes
                try (ZipFile zip = new ZipFile(target.toFile())) {
                    if (zip.stream().noneMatch(entry -> entry.getName().endsWith(".class"))) {
                        throw new IOException("Copied file " + source + " contains no classes");
                    }
                }
            }

            LOGGER.info("Coverage: copied operator jars {} from {}/{}/{} to {}", jars.keySet(), namespaceName, podName, containerName, classesDir);
            return true;
        } catch (IOException | RuntimeException e) {
            LOGGER.warn("Coverage: failed to copy operator jars from {}/{}/{}: {}", namespaceName, podName, containerName, e.getMessage());
            return false;
        }
    }

    private static void writeImageInfo(ContainerStatus status) {
        try {
            Files.writeString(coverageDir().resolve("classes").resolve("image.txt"),
                "image=" + status.getImage() + System.lineSeparator() + "imageID=" + status.getImageID() + System.lineSeparator(),
                StandardCharsets.UTF_8);
        } catch (IOException e) {
            LOGGER.warn("Coverage: failed to write the image info", e);
        }
    }

    private static KubernetesClient client() {
        return KubeResourceManager.get().kubeClient().getClient();
    }
}
