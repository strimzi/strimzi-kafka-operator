/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.resources.types;

import io.fabric8.kubernetes.api.model.DeletionPropagation;
import io.fabric8.kubernetes.api.model.LabelSelectorBuilder;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.NonNamespaceOperation;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.skodjob.kubetest4j.interfaces.ResourceType;
import io.skodjob.kubetest4j.resources.KubeResourceManager;
import io.strimzi.api.kafka.Crds;
import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaList;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePool;
import io.strimzi.operator.common.model.Labels;
import io.strimzi.systemtest.resources.CrdClients;
import io.strimzi.systemtest.resources.ResourceConditions;
import io.strimzi.systemtest.resources.ResourceOperation;
import io.strimzi.systemtest.utils.CoverageUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.platform.commons.util.Preconditions;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;

public class KafkaType implements ResourceType<Kafka> {

    private final MixedOperation<Kafka, KafkaList, Resource<Kafka>> client;
    private static final Logger LOGGER = LogManager.getLogger(KafkaType.class);
    private static final Predicate<Kafka> HAS_CRUISE_CONTROL_SUPPORT = resource -> resource.getSpec().getCruiseControl() != null;

    public KafkaType() {
        client = Crds.kafkaOperation(KubeResourceManager.get().kubeClient().getClient());
    }

    public static MixedOperation<Kafka, KafkaList, Resource<Kafka>> kafkaClient() {
        return Crds.kafkaOperation(KubeResourceManager.get().kubeClient().getClient());
    }

    @Override
    public Long getTimeoutForResourceReadiness() {
        return ResourceOperation.getTimeoutForResourceReadiness(Kafka.RESOURCE_KIND);
    }

    @Override
    public NonNamespaceOperation<?, ?, ?> getClient() {
        return client;
    }

    @Override
    public String getKind() {
        return Kafka.RESOURCE_KIND;
    }

    @Override
    public void create(Kafka kafka) {
        // No-op unless the coverage collection is enabled
        CoverageUtils.instrumentKafka(kafka);
        client.inNamespace(kafka.getMetadata().getNamespace()).resource(kafka).create();
    }

    @Override
    public void update(Kafka kafka) {
        if (CoverageUtils.isEnabled()) {
            CoverageUtils.instrumentKafka(kafka);

            // A change of the Entity Operator configuration rolls its Pod, so its coverage has to be dumped before
            Kafka current = client.inNamespace(kafka.getMetadata().getNamespace()).withName(kafka.getMetadata().getName()).get();
            if (current != null && current.getSpec() != null && kafka.getSpec() != null
                    && !Objects.equals(current.getSpec().getEntityOperator(), kafka.getSpec().getEntityOperator())) {
                CoverageUtils.dumpEntityOperator(kafka.getMetadata().getNamespace(), kafka.getMetadata().getName(), "before Entity Operator change");
            }
        }

        client.inNamespace(kafka.getMetadata().getNamespace()).resource(kafka).update();
    }

    @Override
    public void delete(Kafka kafka) {
        final String namespaceName = kafka.getMetadata().getNamespace();
        final String clusterName = kafka.getMetadata().getName();

        Preconditions.notNull(namespaceName, "Kafka Namespace name is null!");
        Preconditions.notNull(clusterName, "Kafka cluster name is null!");

        // No-op unless the coverage collection is enabled
        CoverageUtils.dumpEntityOperator(namespaceName, clusterName, "before Kafka deletion");

        // important: contract that if one wants to delete Kafka cluster with CruiseControl it also trigger
        // deletion of all KafkaTopics
        if (HAS_CRUISE_CONTROL_SUPPORT.test(kafka)) {
            LOGGER.info("Explicit deletion of KafkaTopics in Namespace: {}, for CruiseControl Kafka cluster {}", namespaceName, clusterName);
            CrdClients.kafkaTopicClient().inNamespace(namespaceName).list()
                .getItems().stream()
                .parallel()
                .filter(kt -> kt.getMetadata().getLabels().get(Labels.STRIMZI_CLUSTER_LABEL).equals(clusterName))
                .map(kt -> CrdClients.kafkaTopicClient().inNamespace(namespaceName).withName(kt.getMetadata().getName()).withPropagationPolicy(DeletionPropagation.FOREGROUND).delete())
                // check that all topic was successfully deleted
                .allMatch(result -> true);
        }

        // Delete KNPs attached to this Kafka cluster first, to prevent issues with hanging PVCs
        List<KafkaNodePool> nodePools = CrdClients.kafkaNodePoolClient().inNamespace(namespaceName)
            .withLabelSelector(
                new LabelSelectorBuilder()
                    .withMatchLabels(Map.of(Labels.STRIMZI_CLUSTER_LABEL, kafka.getMetadata().getName()))
                    .build()
            )
            .list()
            .getItems();

        if (!nodePools.isEmpty()) {
            List<String> nodePoolNames = nodePools.stream().map(nodePool -> nodePool.getMetadata().getName()).toList();
            LOGGER.info("Deleting KafkaNodePools - {} - related to Kafka {}/{}", nodePoolNames, namespaceName, clusterName);
            KubeResourceManager.get().deleteResourceWithWait(nodePools.toArray(new KafkaNodePool[0]));
        }

        // get current Kafka
        Kafka currentKafka = client.inNamespace(namespaceName)
            .withName(kafka.getMetadata().getName()).get();

        // proceed only if kafka is still present as Kafka is purposefully deleted in some test cases
        if (currentKafka != null) {
            client.inNamespace(namespaceName).withName(
                kafka.getMetadata().getName()).withPropagationPolicy(DeletionPropagation.BACKGROUND).delete();
        }
    }

    @Override
    public void replace(Kafka kafka, Consumer<Kafka> consumer) {
        Kafka toBeReplaced = client.inNamespace(kafka.getMetadata().getNamespace()).withName(kafka.getMetadata().getName()).get();
        consumer.accept(toBeReplaced);
        update(toBeReplaced);
    }

    @Override
    public boolean isReady(Kafka kafka) {
        return ResourceConditions.resourceIsReady().predicate().test(kafka);
    }

    @Override
    public boolean isDeleted(Kafka kafka) {
        return kafka == null;
    }
}