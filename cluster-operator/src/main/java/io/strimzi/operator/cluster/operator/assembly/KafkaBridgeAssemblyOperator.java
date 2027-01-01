/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ServiceAccount;
import io.fabric8.kubernetes.api.model.rbac.ClusterRoleBinding;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.strimzi.api.kafka.model.bridge.KafkaBridge;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeList;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeResources;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeSpec;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeStatus;
import io.strimzi.api.kafka.model.common.authentication.KafkaClientAuthentication;
import io.strimzi.certs.CertIssuer;
import io.strimzi.operator.cluster.ClusterOperatorConfig;
import io.strimzi.operator.cluster.PlatformFeaturesAvailability;
import io.strimzi.operator.cluster.gatekeeper.ClusterOperatorGatekeeperPluginInvoker;
import io.strimzi.operator.cluster.gatekeeper.GatekeeperReconciliationUtils;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaBridgeDeletionContextImpl;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaBridgeEntryContextImpl;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaBridgeExitContextImpl;
import io.strimzi.operator.cluster.model.KafkaBridgeCluster;
import io.strimzi.operator.cluster.model.SharedEnvironmentProvider;
import io.strimzi.operator.cluster.operator.VertxUtil;
import io.strimzi.operator.cluster.operator.resource.ResourceOperatorSupplier;
import io.strimzi.operator.cluster.operator.resource.kubernetes.DeploymentOperator;
import io.strimzi.operator.cluster.operator.resource.kubernetes.RoleBindingOperator;
import io.strimzi.operator.cluster.operator.resource.kubernetes.RoleOperator;
import io.strimzi.operator.common.Annotations;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.Util;
import io.strimzi.operator.common.model.PasswordGenerator;
import io.strimzi.operator.common.model.StatusUtils;
import io.strimzi.operator.common.operator.resource.ReconcileResult;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * <p>Assembly operator for a "Kafka Bridge" assembly, which manages:</p>
 * <ul>
 *     <li>A Kafka Bridge Deployment and related Services</li>
 * </ul>
 */
public class KafkaBridgeAssemblyOperator extends AbstractAssemblyOperator<KubernetesClient, KafkaBridge, KafkaBridgeList, Resource<KafkaBridge>, KafkaBridgeSpec, KafkaBridgeStatus> {
    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(KafkaBridgeAssemblyOperator.class.getName());

    private final DeploymentOperator deploymentOperations;
    private final SharedEnvironmentProvider sharedEnvironmentProvider;
    private final boolean isPodDisruptionBudgetGeneration;
    private final RoleOperator roleOperations;
    private final RoleBindingOperator roleBindingOperations;

    /**
     * Constructs a new KafkaBridgeAssemblyOperator.
     *
     * @param vertx The Vertx instance
     * @param pfa Platform features availability properties
     * @param certIssuer Certificate issuer
     * @param passwordGenerator Password generator
     * @param supplier Supplies the operators for different resources
     * @param config ClusterOperator configuration. Used to get the user-configured image pull policy and the secrets.
     */
    public KafkaBridgeAssemblyOperator(Vertx vertx, PlatformFeaturesAvailability pfa,
                                       CertIssuer certIssuer, PasswordGenerator passwordGenerator,
                                       ResourceOperatorSupplier supplier,
                                       ClusterOperatorConfig config) {
        super(vertx, KafkaBridge.RESOURCE_KIND, certIssuer, passwordGenerator, supplier.kafkaBridgeOperator, supplier, config);
        this.deploymentOperations = supplier.deploymentOperations;
        this.sharedEnvironmentProvider = supplier.sharedEnvironmentProvider;
        this.isPodDisruptionBudgetGeneration = config.isPodDisruptionBudgetGeneration();
        this.roleOperations = supplier.roleOperations;
        this.roleBindingOperations = supplier.roleBindingOperations;
    }

    @Override
    protected Future<KafkaBridgeStatus> createOrUpdate(Reconciliation reconciliation, KafkaBridge assemblyResource) {
        return GatekeeperReconciliationUtils.createOrUpdateWrapper(
                reconciliation,
                assemblyResource,
                KafkaBridgeStatus::new,
                resource -> ClusterOperatorGatekeeperPluginInvoker.kafkaBridgeEntry(new GatekeeperKafkaBridgeEntryContextImpl(), resource),
                resource -> createOrUpdateBridge(reconciliation, resource),
                (resource, status) -> ClusterOperatorGatekeeperPluginInvoker.kafkaBridgeExit(new GatekeeperKafkaBridgeExitContextImpl(), resource, status)
        );
    }

    /**
     * Creates or updates the KafkaBridge operand. It is called with the custom resource that already passed through the
     * entry phase of the Gatekeeper plugins. The resource might have been modified by the plugins, so it should never be
     * written back to the Kubernetes API.
     *
     * @param reconciliation    Reconciliation marker
     * @param assemblyResource  The KafkaBridge resource returned by the Gatekeeper plugins
     *
     * @return  Future which completes with the new status of the KafkaBridge resource
     */
    private Future<KafkaBridgeStatus> createOrUpdateBridge(Reconciliation reconciliation, KafkaBridge assemblyResource) {
        KafkaBridgeStatus kafkaBridgeStatus = new KafkaBridgeStatus();

        String namespace = reconciliation.namespace();
        KafkaBridgeCluster bridge;

        Map<String, String> podAnnotations = new HashMap<>();

        try {
            bridge = KafkaBridgeCluster.fromCrd(reconciliation, assemblyResource, sharedEnvironmentProvider);
        } catch (Exception e) {
            LOGGER.warnCr(reconciliation, e);
            StatusUtils.setStatusConditionAndObservedGeneration(assemblyResource, kafkaBridgeStatus, e);
            return Future.failedFuture(new ReconciliationException(kafkaBridgeStatus, e));
        }
        KafkaClientAuthentication auth = assemblyResource.getSpec().getAuthentication();

        Promise<KafkaBridgeStatus> createOrUpdatePromise = Promise.promise();

        boolean bridgeHasZeroReplicas = bridge.getReplicas() == 0;

        String initCrbName = KafkaBridgeResources.initContainerClusterRoleBindingName(bridge.getCluster(), namespace);
        ClusterRoleBinding initCrb = bridge.generateClusterRoleBinding();

        LOGGER.debugCr(reconciliation, "Updating Kafka Bridge cluster");
        kafkaBridgeServiceAccount(reconciliation, namespace, bridge)
            .compose(i -> bridgeInitClusterRoleBinding(reconciliation, initCrbName, initCrb))
            .compose(i -> bridgeRole(reconciliation, namespace, bridge))
            .compose(i -> bridgeRoleBinding(reconciliation, namespace, bridge))
            .compose(i -> VertxUtil.toFuture(deploymentOperations.scaleDown(reconciliation, namespace, bridge.getComponentName(), bridge.getReplicas(), operationTimeoutMs)))
            .compose(scale -> VertxUtil.toFuture(serviceOperations.reconcile(reconciliation, namespace, KafkaBridgeResources.serviceName(bridge.getCluster()), bridge.generateService())))
            .compose(i -> tlsTrustedCertsSecret(reconciliation, namespace, bridge))
            .compose(certs -> VertxUtil.toFuture(ReconcilerUtils.authTlsHash(secretOperations, namespace, auth, certs)))
            .compose(authTlsHash -> {
                podAnnotations.put(Annotations.ANNO_STRIMZI_AUTH_HASH, Integer.toString(authTlsHash));
                return Future.succeededFuture();
            })
            .compose(i -> VertxUtil.toFuture(MetricsAndLoggingUtils.metricsAndLogging(reconciliation, configMapOperations, bridge.logging(), bridge.metrics())))
            .compose(metricsAndLogging -> {
                ConfigMap configMap = bridge.generateBridgeConfigMap(metricsAndLogging);
                podAnnotations.put(Annotations.ANNO_STRIMZI_IO_CONFIGURATION_HASH, Util.hashStub(configMap.getData().get(KafkaBridgeCluster.BRIDGE_CONFIGURATION_FILENAME)));
                return VertxUtil.toFuture(configMapOperations.reconcile(reconciliation, namespace, KafkaBridgeResources.configMapName(reconciliation.name()), configMap));
            })
            .compose(i -> isPodDisruptionBudgetGeneration ? VertxUtil.toFuture(podDisruptionBudgetOperator.reconcile(reconciliation, namespace, bridge.getComponentName(), bridge.generatePodDisruptionBudget())) : Future.succeededFuture())
            .compose(i -> VertxUtil.toFuture(deploymentOperations.reconcile(reconciliation, namespace, bridge.getComponentName(), bridge.generateDeployment(podAnnotations, imagePullPolicy, imagePullSecrets))))
            .compose(i -> VertxUtil.toFuture(deploymentOperations.scaleUp(reconciliation, namespace, bridge.getComponentName(), bridge.getReplicas(), operationTimeoutMs)))
            .compose(i -> VertxUtil.toFuture(deploymentOperations.waitForObserved(reconciliation, namespace, bridge.getComponentName(), 1_000, operationTimeoutMs)))
            .compose(i -> bridgeHasZeroReplicas ? Future.succeededFuture() : VertxUtil.toFuture(deploymentOperations.readiness(reconciliation, namespace, bridge.getComponentName(), 1_000, operationTimeoutMs)))
            .onComplete(reconciliationResult -> {
                StatusUtils.setStatusConditionAndObservedGeneration(assemblyResource, kafkaBridgeStatus, reconciliationResult.mapEmpty().cause());
                if (!bridgeHasZeroReplicas) {
                    int port = KafkaBridgeCluster.DEFAULT_REST_API_PORT;
                    if (bridge.getHttp() != null) {
                        port = bridge.getHttp().getPort();
                    }
                    kafkaBridgeStatus.setUrl(KafkaBridgeResources.url(bridge.getCluster(), namespace, port));
                }

                kafkaBridgeStatus.setReplicas(bridge.getReplicas());
                kafkaBridgeStatus.setLabelSelector(bridge.getSelectorLabels().toSelectorString());

                if (reconciliationResult.succeeded()) {
                    createOrUpdatePromise.complete(kafkaBridgeStatus);
                } else {
                    createOrUpdatePromise.fail(new ReconciliationException(kafkaBridgeStatus, reconciliationResult.cause()));
                }
            });

        return createOrUpdatePromise.future();
    }

    /**
     * Generates or reconciles the secret that combines secrets and certificates
     * provided for Kafka Bridge truststore if TLS is enabled.
     *
     * @return  Future which completes when the reconciliation is done
     */
    private Future<Collection<String>> tlsTrustedCertsSecret(Reconciliation reconciliation, String namespace, KafkaBridgeCluster bridge) {
        if (bridge.getTls() != null) {
            return VertxUtil.toFuture(ReconcilerUtils.trustedCertificates(reconciliation, secretOperations, bridge.getTls().getTrustedCertificates()))
                    .compose(certificates -> {
                        if (certificates != null) {
                            return VertxUtil.toFuture(secretOperations.reconcile(
                                            reconciliation,
                                            namespace,
                                            KafkaBridgeResources.internalTlsTrustedCertsSecretName(bridge.getCluster()),
                                            bridge.generateTlsTrustedCertsSecret(Map.of("ca.crt", Util.encodeToBase64(String.join("\n", certificates))), KafkaBridgeResources.internalTlsTrustedCertsSecretName(bridge.getCluster()))))
                                .map(certificates);
                        } else {
                            return Future.succeededFuture();
                        }
                    });
        } else {
            return Future.succeededFuture();
        }
    }


    /**
     * Deletes the ClusterRoleBinding which as a cluster-scoped resource cannot be deleted by the ownerReference and
     * invokes the Gatekeeper deletion hooks. The custom resource is already gone at this point and the deletion will not be
     * retried. So the ClusterRoleBinding is always deleted, and a failing hook only fails the reconciliation.
     *
     * @param reconciliation The Reconciliation identification
     * @return Future indicating the result of the deletion
     */
    @Override
    protected Future<Boolean> delete(Reconciliation reconciliation) {
        return super.delete(reconciliation)
                    .compose(i -> Future.join(
                            VertxUtil.toFuture(ReconcilerUtils.withIgnoreRbacError(reconciliation, clusterRoleBindingOperations.reconcile(reconciliation, KafkaBridgeResources.initContainerClusterRoleBindingName(reconciliation.name(), reconciliation.namespace()), null), null)),
                            VertxUtil.toFuture(ClusterOperatorGatekeeperPluginInvoker.kafkaBridgeDeletion(new GatekeeperKafkaBridgeDeletionContextImpl(), reconciliation.namespace(), reconciliation.name()))))
                    .map(Boolean.FALSE); // Return FALSE since other resources are still deleted by garbage collection
    }


    @Override
    protected KafkaBridgeStatus createStatus(KafkaBridge ignored) {
        return new KafkaBridgeStatus();
    }

    Future<ReconcileResult<ServiceAccount>> kafkaBridgeServiceAccount(Reconciliation reconciliation, String namespace, KafkaBridgeCluster bridge) {
        return VertxUtil.toFuture(serviceAccountOperations.reconcile(reconciliation, namespace,
                KafkaBridgeResources.serviceAccountName(bridge.getCluster()),
                bridge.generateServiceAccount()));
    }

    protected Future<ReconcileResult<ClusterRoleBinding>> bridgeInitClusterRoleBinding(Reconciliation reconciliation, String crbName, ClusterRoleBinding crb) {
        return VertxUtil.toFuture(ReconcilerUtils.withIgnoreRbacError(reconciliation, clusterRoleBindingOperations.reconcile(reconciliation, crbName, crb), crb));
    }

    private Future<Void> bridgeRole(Reconciliation reconciliation, String namespace, KafkaBridgeCluster bridge) {
        return VertxUtil.toFuture(roleOperations.
                reconcile(
                        reconciliation,
                        namespace,
                        bridge.getComponentName(),
                        bridge.generateRole()
                )).mapEmpty();
    }

    private Future<Void> bridgeRoleBinding(Reconciliation reconciliation, String namespace, KafkaBridgeCluster bridge) {
        return VertxUtil.toFuture(roleBindingOperations
                .reconcile(
                        reconciliation,
                        namespace,
                        bridge.getRoleBindingName(),
                        bridge.generateRoleBindingForRole()
                )).mapEmpty();
    }
}
