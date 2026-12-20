/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.security;

import io.fabric8.kubernetes.api.model.LabelSelector;
import io.fabric8.kubernetes.api.model.LabelSelectorBuilder;
import io.fabric8.kubernetes.client.dsl.base.PatchContext;
import io.fabric8.kubernetes.client.dsl.base.PatchType;
import io.skodjob.annotations.Desc;
import io.skodjob.annotations.Label;
import io.skodjob.annotations.Step;
import io.skodjob.annotations.SuiteDoc;
import io.skodjob.annotations.TestDoc;
import io.skodjob.kubetest4j.resources.KubeResourceManager;
import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaBuilder;
import io.strimzi.api.kafka.model.kafka.KafkaResources;
import io.strimzi.api.kafka.model.kafka.clustersecurity.ClusterSecurityAuthenticationType;
import io.strimzi.api.kafka.model.kafka.clustersecurity.ClusterSecurityEncryptionType;
import io.strimzi.api.kafka.model.kafka.exporter.KafkaExporterResources;
import io.strimzi.api.kafka.model.kafka.extrametrics.ExtraMetricsResources;
import io.strimzi.api.kafka.model.kafka.listener.GenericKafkaListenerBuilder;
import io.strimzi.api.kafka.model.kafka.listener.KafkaListenerType;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalanceState;
import io.strimzi.api.kafka.model.user.acl.StrimziAclOperation;
import io.strimzi.operator.common.Annotations;
import io.strimzi.operator.common.model.Labels;
import io.strimzi.systemtest.AbstractST;
import io.strimzi.systemtest.TestConstants;
import io.strimzi.systemtest.annotations.RequiresSharedNamespace;
import io.strimzi.systemtest.docs.TestDocsLabels;
import io.strimzi.systemtest.enums.CustomResourceStatus;
import io.strimzi.systemtest.kafkaclients.ClientsAuthentication;
import io.strimzi.systemtest.metrics.ExtraMetricsMetricsComponent;
import io.strimzi.systemtest.metrics.KafkaExporterMetricsComponent;
import io.strimzi.systemtest.performance.gather.collectors.BaseMetricsCollector;
import io.strimzi.systemtest.resources.CrdClients;
import io.strimzi.systemtest.resources.operator.SetupClusterOperator;
import io.strimzi.systemtest.storage.TestStorage;
import io.strimzi.systemtest.templates.crd.KafkaNodePoolTemplates;
import io.strimzi.systemtest.templates.crd.KafkaRebalanceTemplates;
import io.strimzi.systemtest.templates.crd.KafkaTemplates;
import io.strimzi.systemtest.templates.crd.KafkaTopicTemplates;
import io.strimzi.systemtest.templates.crd.KafkaUserTemplates;
import io.strimzi.systemtest.templates.specific.ScraperTemplates;
import io.strimzi.systemtest.utils.ClientUtils;
import io.strimzi.systemtest.utils.RollingUpdateUtils;
import io.strimzi.systemtest.utils.kafkaUtils.KafkaRebalanceUtils;
import io.strimzi.systemtest.utils.kafkaUtils.KafkaUtils;
import io.strimzi.systemtest.utils.kubeUtils.controllers.DeploymentUtils;
import io.strimzi.systemtest.utils.kubeUtils.objects.PodUtils;
import io.strimzi.systemtest.utils.specific.ClusterSecuritySTUtils;
import io.strimzi.systemtest.utils.specific.MetricsUtils;
import io.strimzi.testclients.clients.kafka.KafkaProducerConsumer;
import io.strimzi.testclients.clients.kafka.KafkaProducerConsumerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static io.strimzi.systemtest.TestTags.CRUISE_CONTROL;
import static io.strimzi.systemtest.TestTags.DYNAMIC_CONFIGURATION;
import static io.strimzi.systemtest.TestTags.REGRESSION;
import static io.strimzi.systemtest.TestTags.ROLLING_UPDATE;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;

@Tag(REGRESSION)
@SuiteDoc(
    description = @Desc("Test suite for verifying configurable security of the Kafka cluster's internal communication."),
    labels = {
        @Label(value = TestDocsLabels.SECURITY),
        @Label(value = TestDocsLabels.KAFKA)
    }
)
@RequiresSharedNamespace
class ClusterSecurityST extends AbstractST {
    private static final int BROKER_REPLICAS = 3;
    private static final int CONTROLLER_REPLICAS = 3;

    /**
     * Generates the combinations of encryption and authentication types for testing.
     *
     * @return  A stream of arguments containing encryption and authentication type combinations.
     */
    private Stream<Arguments> securityConfigurationCombos() {
        return Stream.of(
                Arguments.of(ClusterSecurityEncryptionType.TLS, ClusterSecurityAuthenticationType.NONE),
                Arguments.of(ClusterSecurityEncryptionType.NONE, ClusterSecurityAuthenticationType.NONE),
                Arguments.of(ClusterSecurityEncryptionType.TLS, ClusterSecurityAuthenticationType.SERVICE_ACCOUNT),
                Arguments.of(ClusterSecurityEncryptionType.NONE, ClusterSecurityAuthenticationType.SERVICE_ACCOUNT)
        );
    }

    @Tag(CRUISE_CONTROL)
    @Tag(DYNAMIC_CONFIGURATION)
    @Tag(ROLLING_UPDATE)
    @TestDoc(
        description = @Desc("Test a Kafka cluster that uses different combinations of authentication and encryption for internal communication."),
        steps = {
            @Step(value = "Deploy Kafka with specified encryption and authentication (including Entity Operator, Cruise Control, Kafka Exporter and Extra Metrics).", expected = "The cluster is ready with the requested security configuration."),
            @Step(value = "Verify that Kafka Exporter connects to Kafka using the requested security configuration.", expected = "The Kafka Exporter Deployment is ready and Kafka Exporter reports the Kafka brokers."),
            @Step(value = "Verify that Extra Metrics connects to Kafka using the requested security configuration.", expected = "The Extra Metrics Deployment is ready and Extra Metrics reports a successful collection from Kafka."),
            @Step(value = "Create a TLS user with ACLs and send and consume messages over mTLS.", expected = "The messages are authorized, sent, and consumed successfully."),
            @Step(value = "Change dynamic Kafka configuration.", expected = "The configuration is applied without rolling the Kafka pods."),
            @Step(value = "Change read-only Kafka configuration.", expected = "The Kafka controllers and brokers roll and remain functional."),
            @Step(value = "Run a Kafka rebalance.", expected = "Cruise Control completes the rebalance.")
        },
        labels = {
            @Label(value = TestDocsLabels.SECURITY),
            @Label(value = TestDocsLabels.KAFKA),
            @Label(value = TestDocsLabels.CRUISE_CONTROL)
        }
    )
    @ParameterizedTest(name = "Encryption: {0}; Authentication: {1}")
    @MethodSource("securityConfigurationCombos")
    void testClusterSecurityConfiguration(ClusterSecurityEncryptionType encryption, ClusterSecurityAuthenticationType authentication) {
        final TestStorage testStorage = new TestStorage(KubeResourceManager.get().getTestContext());

        KubeResourceManager.get().createResourceWithWait(
                KafkaNodePoolTemplates.brokerPool(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(),
                        testStorage.getClusterName(), BROKER_REPLICAS).build(),
                KafkaNodePoolTemplates.controllerPool(testStorage.getNamespaceName(), testStorage.getControllerPoolName(),
                        testStorage.getClusterName(), CONTROLLER_REPLICAS).build()
        );
        KubeResourceManager.get().createResourceWithWait(KafkaTemplates.kafkaWithCruiseControlTunedForFastModelGeneration(testStorage.getNamespaceName(), testStorage.getClusterName(), BROKER_REPLICAS)
                        .editMetadata()
                            .addToAnnotations(ClusterSecuritySTUtils.INTERNAL_CLUSTER_SECURITY_ANNOTATION, ClusterSecuritySTUtils.clusterSecurityAnnotation(encryption, authentication))
                        .endMetadata()
                        .editSpec()
                            .withNewExtraMetrics()
                                .withNewPrometheusEndpoint()
                                .endPrometheusEndpoint()
                            .endExtraMetrics()
                            .withNewKafkaExporter()
                            .endKafkaExporter()
                            .editKafka()
                                .withNewKafkaAuthorizationSimple()
                                    // Internal components use the anonymous principal when internal authentication is disabled.
                                    .withSuperUsers(authentication == ClusterSecurityAuthenticationType.NONE ? List.of("ANONYMOUS") : List.of())
                                .endKafkaAuthorizationSimple()
                                .withListeners(
                                    new GenericKafkaListenerBuilder()
                                        .withName(TestConstants.PLAIN_LISTENER_DEFAULT_NAME)
                                        .withPort(9092)
                                        .withType(KafkaListenerType.INTERNAL)
                                        .withTls(false)
                                        .build(),
                                    new GenericKafkaListenerBuilder()
                                        .withName(TestConstants.TLS_LISTENER_DEFAULT_NAME)
                                        .withPort(9093)
                                        .withType(KafkaListenerType.INTERNAL)
                                        .withTls(true)
                                        .withNewKafkaListenerAuthenticationTlsAuth()
                                        .endKafkaListenerAuthenticationTlsAuth()
                                        .build())
                            .endKafka()
                        .endSpec()
                        .build());
        KubeResourceManager.get().createResourceWithWait(
                KafkaUserTemplates.tlsUser(testStorage.getNamespaceName(), testStorage.getScraperName(), testStorage.getClusterName())
                    .editSpec()
                        .withNewKafkaUserAuthorizationSimple()
                            .addNewAcl()
                                .withNewAclRuleClusterResource().endAclRuleClusterResource()
                                .withOperations(StrimziAclOperation.DESCRIBECONFIGS)
                            .endAcl()
                        .endKafkaUserAuthorizationSimple()
                    .endSpec().build(),
                KafkaUserTemplates.tlsUserWithAuthorization(testStorage).build(),
                KafkaTopicTemplates.topic(testStorage.getNamespaceName(), testStorage.getTopicName(), testStorage.getClusterName(), 3, 3, 2).build()
        );
        KubeResourceManager.get().createResourceWithWait(ScraperTemplates.tlsScraperPod(testStorage.getNamespaceName(),
                testStorage.getScraperName(), testStorage.getClusterName(), testStorage.getScraperName()).build());

        // Assert security status
        ClusterSecuritySTUtils.assertClusterSecurityStatus(testStorage, encryption, authentication);

        // Kafka Exporter reports the brokers only when it successfully connects to Kafka
        DeploymentUtils.waitForDeploymentAndPodsReady(testStorage.getNamespaceName(), KafkaExporterResources.componentName(testStorage.getClusterName()), 1);
        BaseMetricsCollector kafkaExporterCollector = new BaseMetricsCollector.Builder()
            .withScraperPodName(PodUtils.getPodNameByPrefix(testStorage.getNamespaceName(), testStorage.getScraperName()))
            .withNamespaceName(testStorage.getNamespaceName())
            .withComponent(KafkaExporterMetricsComponent.create(testStorage.getNamespaceName(), testStorage.getClusterName()))
            .build();
        MetricsUtils.assertMetricValue(kafkaExporterCollector, "kafka_brokers", BROKER_REPLICAS);

        // Extra Metrics is Ready as soon as its HTTP server is up. Only a successful collection from Kafka verifies the whole
        // security setup (config provider, Role, certificates, token)
        DeploymentUtils.waitForDeploymentAndPodsReady(testStorage.getNamespaceName(), ExtraMetricsResources.componentName(testStorage.getClusterName()), 1);
        BaseMetricsCollector extraMetricsCollector = new BaseMetricsCollector.Builder()
            .withScraperPodName(PodUtils.getPodNameByPrefix(testStorage.getNamespaceName(), testStorage.getScraperName()))
            .withNamespaceName(testStorage.getNamespaceName())
            .withComponent(ExtraMetricsMetricsComponent.create(testStorage.getNamespaceName(), testStorage.getClusterName()))
            .build();
        MetricsUtils.waitForExtraMetricsSuccessfulCollection(extraMetricsCollector);

        // Test message producing and consuming
        KafkaProducerConsumer clients = new KafkaProducerConsumerBuilder()
                .withProducerName(testStorage.getProducerName())
                .withConsumerName(testStorage.getConsumerName())
                .withNamespaceName(testStorage.getNamespaceName())
                .withTopicName(testStorage.getTopicName())
                .withConsumerGroup(ClientUtils.generateRandomConsumerGroup())
                .withBootstrapAddress(KafkaResources.tlsBootstrapAddress(testStorage.getClusterName()))
                .withMessageCount(testStorage.getMessageCount())
                .withAuthentication(ClientsAuthentication.configureTls(testStorage.getClusterName(), testStorage.getUsername()))
                .build();

        KubeResourceManager.get().createResourceWithWait(clients.getProducer().getJob(), clients.getConsumer().getJob());
        ClientUtils.waitForClientsSuccess(testStorage.getNamespaceName(), testStorage.getConsumerName(), testStorage.getProducerName(), testStorage.getMessageCount());

        // Check dynamic configuration update
        Map<String, String> controllerPods = PodUtils.podSnapshot(testStorage.getNamespaceName(), testStorage.getControllerSelector());
        Map<String, String> brokerPods = PodUtils.podSnapshot(testStorage.getNamespaceName(), testStorage.getBrokerSelector());

        KafkaUtils.updateConfigurationWithStabilityWait(testStorage.getNamespaceName(), testStorage.getClusterName(),
                "log.message.timestamp.type", "LogAppendTime");
        assertThat(KafkaUtils.verifyCrDynamicConfiguration(testStorage.getNamespaceName(), testStorage.getClusterName(),
                "log.message.timestamp.type", "LogAppendTime"), is(true));
        KafkaUtils.waitForClusterWideConfiguration(testStorage.getNamespaceName(),
                PodUtils.getPodNameByPrefix(testStorage.getNamespaceName(), testStorage.getScraperName()),
                KafkaResources.tlsBootstrapAddress(testStorage.getClusterName()), "log.message.timestamp.type", "LogAppendTime",
                "--command-config", ScraperTemplates.TLS_CLIENT_CONFIG);
        assertThat("Controller pods rolled after a dynamic configuration update",
                PodUtils.podSnapshot(testStorage.getNamespaceName(), testStorage.getControllerSelector()), is(controllerPods));
        assertThat("Broker pods rolled after a dynamic configuration update",
                PodUtils.podSnapshot(testStorage.getNamespaceName(), testStorage.getBrokerSelector()), is(brokerPods));

        // Check configuration updates through rolling updates
        KafkaUtils.updateSpecificConfiguration(testStorage.getNamespaceName(), testStorage.getClusterName(), "auto.create.topics.enable", false);
        RollingUpdateUtils.waitTillComponentHasRolledAndPodsReady(testStorage.getNamespaceName(), testStorage.getControllerSelector(),
                CONTROLLER_REPLICAS, controllerPods);
        RollingUpdateUtils.waitTillComponentHasRolledAndPodsReady(testStorage.getNamespaceName(), testStorage.getBrokerSelector(),
                BROKER_REPLICAS, brokerPods);

        // Test message consumption
        clients.setConsumerGroup(ClientUtils.generateRandomConsumerGroup());
        KubeResourceManager.get().createResourceWithWait(clients.getConsumer().getJob());
        ClientUtils.waitForClientSuccess(testStorage.getNamespaceName(), testStorage.getConsumerName(), testStorage.getMessageCount());

        // Test Cruise Control
        KubeResourceManager.get().createResourceWithWait(
                KafkaRebalanceTemplates.kafkaRebalance(testStorage.getNamespaceName(), testStorage.getClusterName()).build()
        );
        KafkaRebalanceUtils.waitForKafkaRebalanceCustomResourceState(testStorage.getNamespaceName(), testStorage.getClusterName(),
                KafkaRebalanceState.ProposalReady);
        KafkaRebalanceUtils.doRebalancingProcess(testStorage.getNamespaceName(), testStorage.getClusterName());
    }

    /**
     * Generates the combinations of encryption and authentication types for migration testing. The test does always
     * a round-trip test.
     *
     * @return  A stream of arguments containing encryption and authentication type combinations.
     */
    private Stream<Arguments> securityConfigurationMigrationCombos() {
        return Stream.of(
                Arguments.of(ClusterSecurityEncryptionType.TLS, ClusterSecurityAuthenticationType.MTLS, ClusterSecurityEncryptionType.NONE, ClusterSecurityAuthenticationType.NONE),
                Arguments.of(ClusterSecurityEncryptionType.TLS, ClusterSecurityAuthenticationType.MTLS, ClusterSecurityEncryptionType.NONE, ClusterSecurityAuthenticationType.SERVICE_ACCOUNT),
                Arguments.of(ClusterSecurityEncryptionType.NONE, ClusterSecurityAuthenticationType.NONE, ClusterSecurityEncryptionType.TLS, ClusterSecurityAuthenticationType.SERVICE_ACCOUNT)
        );
    }

    @TestDoc(
        description = @Desc("Test migrating internal cluster security from the default TLS and mTLS configuration to no security and back."),
        steps = {
            @Step(value = "Deploy a persistent Kafka cluster with authorization and send and consume messages using a TLS user with ACLs.", expected = "The cluster is ready and the messages are authorized and available."),
            @Step(value = "Pause reconciliation, stop all cluster workloads, remove status.clusterSecurity, disable TLS and mTLS, and unpause.", expected = "The cluster restarts without internal encryption or authentication."),
            @Step(value = "Consume the existing messages and send and consume new messages.", expected = "Both the existing and new messages are available."),
            @Step(value = "Repeat the stopped migration and remove the internal security annotation.", expected = "The cluster restarts with the default TLS and mTLS configuration."),
            @Step(value = "Consume all existing messages and send and consume more messages.", expected = "All existing and new messages are available after the round-trip migration.")
        },
        labels = {
            @Label(value = TestDocsLabels.SECURITY),
            @Label(value = TestDocsLabels.KAFKA)
        }
    )
    @ParameterizedTest(name = "EncryptionFrom: {0}; AuthenticationFrom: {1}, EncryptionTo: {2}; AuthenticationTo: {3}")
    @MethodSource("securityConfigurationMigrationCombos")
    void testClusterSecurityMigration(ClusterSecurityEncryptionType encFrom, ClusterSecurityAuthenticationType authFrom, ClusterSecurityEncryptionType encTo, ClusterSecurityAuthenticationType authTo) {
        final TestStorage testStorage = new TestStorage(KubeResourceManager.get().getTestContext());

        // Deploy the initial cluster
        KubeResourceManager.get().createResourceWithWait(
            KafkaNodePoolTemplates.brokerPoolPersistentStorage(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(),
                testStorage.getClusterName(), BROKER_REPLICAS).build(),
            KafkaNodePoolTemplates.controllerPoolPersistentStorage(testStorage.getNamespaceName(), testStorage.getControllerPoolName(),
                testStorage.getClusterName(), CONTROLLER_REPLICAS).build(),
            KafkaTemplates.kafka(testStorage.getNamespaceName(), testStorage.getClusterName(), BROKER_REPLICAS)
                    .editMetadata()
                        .addToAnnotations(ClusterSecuritySTUtils.INTERNAL_CLUSTER_SECURITY_ANNOTATION, ClusterSecuritySTUtils.clusterSecurityAnnotation(encFrom, authFrom))
                    .endMetadata()
                    .editSpec()
                        .editKafka()
                            .withNewKafkaAuthorizationSimple()
                                .addToSuperUsers(ClusterSecurityAuthenticationType.NONE.equals(authFrom) ? new String[] {"ANONYMOUS"} : new String[0]) // None authentication needs ANONYMOUS as superuser
                            .endKafkaAuthorizationSimple()
                            .withListeners(
                                new GenericKafkaListenerBuilder()
                                    .withName(TestConstants.PLAIN_LISTENER_DEFAULT_NAME)
                                    .withPort(9092)
                                    .withType(KafkaListenerType.INTERNAL)
                                    .withTls(false)
                                    .build(),
                                new GenericKafkaListenerBuilder()
                                    .withName(TestConstants.TLS_LISTENER_DEFAULT_NAME)
                                    .withPort(9093)
                                    .withType(KafkaListenerType.INTERNAL)
                                    .withTls(true)
                                    .withNewKafkaListenerAuthenticationTlsAuth()
                                    .endKafkaListenerAuthenticationTlsAuth()
                                    .build())
                        .endKafka()
                    .endSpec()
                    .build()
        );
        KubeResourceManager.get().createResourceWithWait(
                KafkaUserTemplates.tlsUserWithAuthorization(testStorage).build(),
                KafkaTopicTemplates.topic(testStorage.getNamespaceName(), testStorage.getTopicName(), testStorage.getClusterName(), 3, 3, 2).build()
        );

        ClusterSecuritySTUtils.assertClusterSecurityStatus(testStorage, encFrom, authFrom);

        // Test sending and consuming messages works
        KafkaProducerConsumer clients = new KafkaProducerConsumerBuilder()
                .withProducerName(testStorage.getProducerName())
                .withConsumerName(testStorage.getConsumerName())
                .withNamespaceName(testStorage.getNamespaceName())
                .withTopicName(testStorage.getTopicName())
                .withConsumerGroup(ClientUtils.generateRandomConsumerGroup())
                .withBootstrapAddress(KafkaResources.tlsBootstrapAddress(testStorage.getClusterName()))
                .withMessageCount(testStorage.getMessageCount())
                .withAuthentication(ClientsAuthentication.configureTls(testStorage.getClusterName(), testStorage.getUsername()))
                .build();

        KubeResourceManager.get().createResourceWithWait(clients.getProducer().getJob(), clients.getConsumer().getJob());
        ClientUtils.waitForClientsSuccess(testStorage.getNamespaceName(), testStorage.getConsumerName(), testStorage.getProducerName(), testStorage.getMessageCount());

        clients.setConsumerGroup(ClientUtils.generateRandomConsumerGroup());
        KubeResourceManager.get().createResourceWithWait(clients.getConsumer().getJob());
        ClientUtils.waitForClientSuccess(testStorage.getNamespaceName(), testStorage.getConsumerName(), testStorage.getMessageCount());

        // Migrate to different security settings
        migrateClusterSecurity(testStorage, encTo, authTo);
        ClusterSecuritySTUtils.assertClusterSecurityStatus(testStorage, encTo, authTo);

        // Test sending and consuming messages still works
        KubeResourceManager.get().createResourceWithWait(clients.getProducer().getJob());
        ClientUtils.waitForClientSuccess(testStorage.getNamespaceName(), testStorage.getProducerName(), testStorage.getMessageCount());

        clients.setMessageCount(2 * testStorage.getMessageCount());
        clients.setConsumerGroup(ClientUtils.generateRandomConsumerGroup());
        KubeResourceManager.get().createResourceWithWait(clients.getConsumer().getJob());
        ClientUtils.waitForClientSuccess(testStorage.getNamespaceName(), testStorage.getConsumerName(), 2 * testStorage.getMessageCount());

        // Migrate back to the original to close the round trip
        migrateClusterSecurity(testStorage, encFrom, authFrom);
        ClusterSecuritySTUtils.assertClusterSecurityStatus(testStorage, encFrom, authFrom);

        // Test sending and consuming messages still works
        clients.setMessageCount(testStorage.getMessageCount());
        KubeResourceManager.get().createResourceWithWait(clients.getProducer().getJob());
        ClientUtils.waitForClientSuccess(testStorage.getNamespaceName(), testStorage.getProducerName(), testStorage.getMessageCount());

        clients.setMessageCount(3 * testStorage.getMessageCount());
        clients.setConsumerGroup(ClientUtils.generateRandomConsumerGroup());
        KubeResourceManager.get().createResourceWithWait(clients.getConsumer().getJob());
        ClientUtils.waitForClientSuccess(testStorage.getNamespaceName(), testStorage.getConsumerName(), 3 * testStorage.getMessageCount());
    }

    private void migrateClusterSecurity(TestStorage testStorage, ClusterSecurityEncryptionType enc, ClusterSecurityAuthenticationType auth) {
        String namespaceName = testStorage.getNamespaceName();
        String clusterName = testStorage.getClusterName();
        String clusterSecurity = ClusterSecuritySTUtils.clusterSecurityAnnotation(enc, auth);

        // Pause reconciliation
        KafkaUtils.annotateKafka(namespaceName, clusterName,
            Map.of(Annotations.ANNO_STRIMZI_IO_PAUSE_RECONCILIATION, "true"));
        KafkaUtils.waitForKafkaStatus(namespaceName, clusterName, CustomResourceStatus.ReconciliationPaused);

        // Delete the cluster
        String selector = Labels.STRIMZI_CLUSTER_LABEL + "=" + clusterName + "," + Labels.STRIMZI_KIND_LABEL + "=" + Kafka.RESOURCE_KIND;
        KubeResourceManager.get().kubeCmdClient().inNamespace(namespaceName).exec(
            "delete", "strimzipodsets,deployments", "-l", selector, "--cascade=foreground");

        LabelSelector clusterPodSelector = new LabelSelectorBuilder()
            .addToMatchLabels(Labels.STRIMZI_CLUSTER_LABEL, clusterName)
            .addToMatchLabels(Labels.STRIMZI_KIND_LABEL, Kafka.RESOURCE_KIND)
            .build();
        PodUtils.waitForPodsReady(namespaceName, clusterPodSelector, 0, true);

        // Reconfigure the Kafka cluster for the new configuration
        CrdClients.kafkaClient()
            .inNamespace(namespaceName)
            .withName(clusterName)
            .subresource("status")
            .patch(PatchContext.of(PatchType.JSON_MERGE), "{\"status\":{\"clusterSecurity\":null}}");

        KafkaUtils.annotateKafka(namespaceName, clusterName, Map.of(ClusterSecuritySTUtils.INTERNAL_CLUSTER_SECURITY_ANNOTATION, clusterSecurity));

        // Update the super users if needed
        if (ClusterSecurityAuthenticationType.NONE.equals(auth))   {
            CrdClients.kafkaClient()
                    .inNamespace(namespaceName)
                    .withName(clusterName)
                    .edit(kafka -> new KafkaBuilder(kafka)
                            .editSpec()
                                .editKafka()
                                    .withNewKafkaAuthorizationSimple()
                                        .withSuperUsers("ANONYMOUS") // None authentication needs ANONYMOUS as superuser
                                    .endKafkaAuthorizationSimple()
                                .endKafka()
                            .endSpec()
                            .build());
        } else {
            CrdClients.kafkaClient()
                    .inNamespace(namespaceName)
                    .withName(clusterName)
                    .edit(kafka -> new KafkaBuilder(kafka)
                            .editSpec()
                                .editKafka()
                                    .withNewKafkaAuthorizationSimple()
                                        .withSuperUsers(List.of()) // Authentication is used => no need for any super users
                                    .endKafkaAuthorizationSimple()
                                .endKafka()
                            .endSpec()
                            .build());
        }

        // Unpause the reconciliation and wait for the cluster to get back online
        KafkaUtils.annotateKafka(namespaceName, clusterName,
            Map.of(Annotations.ANNO_STRIMZI_IO_PAUSE_RECONCILIATION, "false"));

        PodUtils.waitForPodsReady(namespaceName, testStorage.getControllerSelector(), CONTROLLER_REPLICAS, true);
        PodUtils.waitForPodsReady(namespaceName, testStorage.getBrokerSelector(), BROKER_REPLICAS, true);
        KafkaUtils.waitForKafkaReady(namespaceName, clusterName);
    }

    @BeforeAll
    void setup() {
        SetupClusterOperator
            .getInstance()
            .withDefaultConfiguration()
            .install();
    }
}
