/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.gatekeeper;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaBuilder;
import io.strimzi.api.kafka.model.kafka.KafkaStatus;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePool;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePoolBuilder;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePoolStatus;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaEntryContextImpl;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaExitContextImpl;
import io.strimzi.operator.cluster.operator.VertxUtil;
import io.strimzi.operator.common.InvalidConfigurationException;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.Util;
import io.strimzi.plugin.gatekeeper.KafkaAndKafkaNodePools;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;

import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Utilities for surrounding the Kafka reconciliation with the Gatekeeper plugin phases. Unlike the operands handled by
 * {@link GatekeeperReconciliationUtils}, the Kafka reconciliation works with multiple custom resources: the Kafka
 * resource and its KafkaNodePool resources.
 */
public class GatekeeperKafkaReconciliationUtils {
    private GatekeeperKafkaReconciliationUtils() { }

    /**
     * Runs a create-or-update reconciliation of a Kafka cluster surrounded by the Gatekeeper entry and exit phases. The
     * plugins receive copies of the resources in the entry phase. They can modify the Kafka resource and its node pools,
     * but they cannot change their names or namespaces and they cannot add or remove node pools.
     * <p>
     * The exit phase is run only for the Kafka resource and receives the resources as they were reconciled, or the
     * original resources when the entry phase was rejected. The exit phase for the node pools is run by the
     * reconciliation when it updates their statuses.
     *
     * @param reconciliation    Reconciliation marker
     * @param kafka             The Kafka custom resource being reconciled
     * @param nodePools         The KafkaNodePool resources belonging to the Kafka cluster
     * @param reconcile         The actual reconciliation logic. It receives the resources returned by the entry phase and
     *                          returns the computed status. On failure it should fail with a {@link ReconciliationException}
     *                          carrying the status which should be persisted.
     * @param entryRejected     Creates the {@link ReconciliationException} with the status which should be persisted when
     *                          the entry phase fails
     *
     * @return  Future that completes with the status after it passed through the exit phase
     */
    public static Future<KafkaStatus> createOrUpdateWrapper(
            Reconciliation reconciliation,
            Kafka kafka,
            List<KafkaNodePool> nodePools,
            BiFunction<Kafka, List<KafkaNodePool>, Future<KafkaStatus>> reconcile,
            Function<Throwable, ReconciliationException> entryRejected
    ) {
        Kafka kafkaCopy = new KafkaBuilder(kafka).build();
        List<KafkaNodePool> nodePoolCopies = nodePools.stream().map(pool -> new KafkaNodePoolBuilder(pool).build()).toList();

        return VertxUtil.toFuture(ClusterOperatorGatekeeperPluginInvoker.kafkaEntry(new GatekeeperKafkaEntryContextImpl(), kafkaCopy, nodePoolCopies))
                .map(resources -> {
                    validateIdentityUnchanged(kafka, nodePools, resources);
                    return resources;
                })
                .transform(entryResult -> {
                    if (entryResult.succeeded()) {
                        KafkaAndKafkaNodePools resources = entryResult.result();
                        return reconcile.apply(resources.kafka(), resources.kafkaNodePools())
                                .transform(result -> kafkaExit(reconciliation, resources.kafka(), resources.kafkaNodePools(), result));
                    } else {
                        // The plugin chain might wrap the error in a CompletionException, so it is unwrapped to report the
                        // actual error.
                        ReconciliationException rejection = entryRejected.apply(Util.maybeUnwrapCompletionException(entryResult.cause()));
                        return kafkaExit(reconciliation, kafka, nodePools, Future.failedFuture(rejection));
                    }
                });
    }

    /**
     * Runs the exit phase for the Kafka resource. When the reconciliation failed, the returned Future fails with the same
     * error and with the status returned by the exit phase.
     */
    private static Future<KafkaStatus> kafkaExit(Reconciliation reconciliation, Kafka kafka, List<KafkaNodePool> nodePools, AsyncResult<KafkaStatus> result) {
        BiFunction<Kafka, KafkaStatus, CompletionStage<KafkaStatus>> exit = (resource, status) ->
                ClusterOperatorGatekeeperPluginInvoker.kafkaExit(new GatekeeperKafkaExitContextImpl(), resource, nodePools, status);

        if (result.succeeded()) {
            return GatekeeperReconciliationUtils.runExit(reconciliation, kafka, result.result(), exit);
        } else if (result.cause() instanceof ReconciliationException e) {
            return GatekeeperReconciliationUtils.runExit(reconciliation, kafka, (KafkaStatus) e.getStatus(), exit)
                    .compose(status -> Future.failedFuture(new ReconciliationException(status, e.getCause())));
        } else {
            return Future.failedFuture(result.cause());
        }
    }

    /**
     * Runs the exit phase for a single KafkaNodePool. If it fails, the failure is logged and the status computed before the
     * exit phase is used. The plugins receive copies of the resources, because this phase runs in the middle of the
     * reconciliation which still uses them.
     *
     * @param reconciliation    Reconciliation marker
     * @param kafka             The Kafka custom resource being reconciled
     * @param nodePool          The KafkaNodePool resource whose status is being updated
     * @param status            The status computed for the KafkaNodePool resource
     *
     * @return  Future that completes with the KafkaNodePool status after it passed through the exit phase
     */
    public static Future<KafkaNodePoolStatus> kafkaNodePoolExit(Reconciliation reconciliation, Kafka kafka, KafkaNodePool nodePool, KafkaNodePoolStatus status) {
        return GatekeeperReconciliationUtils.runExit(
                reconciliation,
                new KafkaNodePoolBuilder(nodePool).build(),
                status,
                (resource, newStatus) -> ClusterOperatorGatekeeperPluginInvoker.kafkaNodePoolExit(new GatekeeperKafkaExitContextImpl(), new KafkaBuilder(kafka).build(), resource, newStatus));
    }

    /**
     * Checks that the plugins did not change the name or namespace of the Kafka resource and that they did not add, remove,
     * rename, or move any node pools. Otherwise, the operator would for example delete the Pods of a removed node pool or
     * update the status of a different resource.
     */
    private static void validateIdentityUnchanged(Kafka kafka, List<KafkaNodePool> nodePools, KafkaAndKafkaNodePools current) {
        String kafkaId = namespaceAndName(kafka);
        String currentKafkaId = namespaceAndName(current.kafka());

        if (!kafkaId.equals(currentKafkaId)) {
            throw new InvalidConfigurationException("Gatekeeper plugins cannot change the name or namespace of the Kafka resource (expected: " + kafkaId + ", returned by the plugins: " + currentKafkaId + ")");
        }

        List<String> nodePoolIds = nodePools.stream().map(GatekeeperKafkaReconciliationUtils::namespaceAndName).sorted().toList();
        List<String> currentNodePoolIds = current.kafkaNodePools().stream().map(GatekeeperKafkaReconciliationUtils::namespaceAndName).sorted().toList();

        if (!nodePoolIds.equals(currentNodePoolIds)) {
            throw new InvalidConfigurationException("Gatekeeper plugins cannot add, remove, or rename KafkaNodePools or change their namespace (expected: " + nodePoolIds + ", returned by the plugins: " + currentNodePoolIds + ")");
        }
    }

    private static String namespaceAndName(HasMetadata resource) {
        return resource.getMetadata().getNamespace() + "/" + resource.getMetadata().getName();
    }
}
