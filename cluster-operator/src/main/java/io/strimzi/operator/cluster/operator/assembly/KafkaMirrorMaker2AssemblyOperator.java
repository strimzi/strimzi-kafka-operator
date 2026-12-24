/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.rbac.ClusterRoleBinding;
import io.fabric8.kubernetes.client.CustomResource;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.strimzi.api.kafka.model.common.Condition;
import io.strimzi.api.kafka.model.connect.KafkaConnectResources;
import io.strimzi.api.kafka.model.connector.AutoRestartStatus;
import io.strimzi.api.kafka.model.connector.KafkaConnector;
import io.strimzi.api.kafka.model.connector.KafkaConnectorSpec;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2Builder;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2ClusterSpec;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2List;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2Resources;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2Spec;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2Status;
import io.strimzi.operator.cluster.ClusterOperatorConfig;
import io.strimzi.operator.cluster.PlatformFeaturesAvailability;
import io.strimzi.operator.cluster.gatekeeper.ClusterOperatorGatekeeperPluginInvoker;
import io.strimzi.operator.cluster.gatekeeper.GatekeeperReconciliationUtils;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaMirrorMaker2DeletionContextImpl;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaMirrorMaker2EntryContextImpl;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaMirrorMaker2ExitContextImpl;
import io.strimzi.operator.cluster.model.KafkaConnectCluster;
import io.strimzi.operator.cluster.model.KafkaConnectorOffsetsAnnotation;
import io.strimzi.operator.cluster.model.KafkaMirrorMaker2Cluster;
import io.strimzi.operator.cluster.operator.VertxUtil;
import io.strimzi.operator.cluster.operator.resource.ResourceOperatorSupplier;
import io.strimzi.operator.common.Annotations;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.Util;
import io.strimzi.operator.common.model.InvalidResourceException;
import io.strimzi.operator.common.model.StatusUtils;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.stream.Collectors;

import static io.strimzi.api.ResourceAnnotations.ANNO_STRIMZI_IO_CONNECTOR_OFFSETS;
import static io.strimzi.api.ResourceAnnotations.ANNO_STRIMZI_IO_MIRRORMAKER_CONNECTOR;
import static io.strimzi.operator.common.Annotations.ANNO_STRIMZI_IO_RESTART_CONNECTOR;
import static io.strimzi.operator.common.Annotations.ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK;
import static io.strimzi.operator.common.Annotations.ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK_PATTERN;
import static io.strimzi.operator.common.Annotations.ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK_PATTERN_CONNECTOR;
import static io.strimzi.operator.common.Annotations.ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK_PATTERN_TASK;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;

/**
 * <p>Assembly operator for a "Kafka MirrorMaker 2" assembly, which manages:</p>
 * <ul>
 *     <li>A Kafka Connect Deployment and related Services</li>
 *     <li>A set of MirrorMaker 2 connectors</li>
 * </ul>
 */
public class KafkaMirrorMaker2AssemblyOperator extends AbstractConnectOperator<KubernetesClient, KafkaMirrorMaker2, KafkaMirrorMaker2List, KafkaMirrorMaker2Spec, KafkaMirrorMaker2Status> {
    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(KafkaMirrorMaker2AssemblyOperator.class.getName());

    /**
     * Constructor
     *
     * @param vertx     The Vertx instance
     * @param pfa       Platform features availability properties
     * @param supplier  Supplies the operators for different resources
     * @param config    ClusterOperator configuration. Used to get the user-configured image pull policy and the secrets.
     */
    public KafkaMirrorMaker2AssemblyOperator(Vertx vertx, PlatformFeaturesAvailability pfa,
                                        ResourceOperatorSupplier supplier,
                                        ClusterOperatorConfig config) {
        this(vertx, pfa, supplier, config, connect -> new KafkaConnectApiImpl());
    }

    /**
     * Constructor used for tests
     *
     * @param vertx                     The Vertx instance
     * @param pfa                       Platform features availability properties
     * @param supplier                  Supplies the operators for different resources
     * @param config                    ClusterOperator configuration. Used to get the user-configured image pull policy and the secrets.
     * @param connectClientProvider     Connect REST APi client provider
     */
    protected KafkaMirrorMaker2AssemblyOperator(Vertx vertx, PlatformFeaturesAvailability pfa,
                                        ResourceOperatorSupplier supplier,
                                        ClusterOperatorConfig config,
                                        Function<Vertx, KafkaConnectApi> connectClientProvider) {
        super(vertx, pfa, KafkaMirrorMaker2.RESOURCE_KIND, supplier.mirrorMaker2Operator, supplier, config, connectClientProvider, KafkaConnectCluster.REST_API_PORT);
    }

    @Override
    protected Future<KafkaMirrorMaker2Status> createOrUpdate(Reconciliation reconciliation, KafkaMirrorMaker2 kafkaMirrorMaker2) {
        return GatekeeperReconciliationUtils.createOrUpdateWrapper(
                reconciliation,
                kafkaMirrorMaker2,
                KafkaMirrorMaker2Status::new,
                resource -> ClusterOperatorGatekeeperPluginInvoker.kafkaMirrorMaker2Entry(new GatekeeperKafkaMirrorMaker2EntryContextImpl(), resource),
                resource -> createOrUpdateMirrorMaker2(reconciliation, resource),
                (resource, status) -> ClusterOperatorGatekeeperPluginInvoker.kafkaMirrorMaker2Exit(new GatekeeperKafkaMirrorMaker2ExitContextImpl(), resource, status)
        );
    }

    /**
     * Creates or updates the KafkaMirrorMaker2 operand. It is called with the custom resource that already passed through the
     * entry phase of the Gatekeeper plugins. The resource might have been modified by the plugins, so it should never be
     * written back to the Kubernetes API.
     *
     * @param reconciliation    Reconciliation marker
     * @param kafkaMirrorMaker2 The KafkaMirrorMaker2 resource returned by the Gatekeeper plugins
     *
     * @return  Future which completes with the new status of the KafkaMirrorMaker2 resource
     */
    private Future<KafkaMirrorMaker2Status> createOrUpdateMirrorMaker2(Reconciliation reconciliation, KafkaMirrorMaker2 kafkaMirrorMaker2) {
        KafkaMirrorMaker2Cluster mirrorMaker2Cluster;
        KafkaMirrorMaker2Status kafkaMirrorMaker2Status = new KafkaMirrorMaker2Status();
        try {
            mirrorMaker2Cluster = KafkaMirrorMaker2Cluster.fromCrd(reconciliation, kafkaMirrorMaker2, versions, sharedEnvironmentProvider);
        } catch (Exception e) {
            LOGGER.warnCr(reconciliation, e);
            StatusUtils.setStatusConditionAndObservedGeneration(kafkaMirrorMaker2, kafkaMirrorMaker2Status, e);
            return Future.failedFuture(new ReconciliationException(kafkaMirrorMaker2Status, e));
        }

        Promise<KafkaMirrorMaker2Status> createOrUpdatePromise = Promise.promise();
        String namespace = reconciliation.namespace();

        Map<String, String> podAnnotations = new HashMap<>(1);

        boolean hasZeroReplicas = mirrorMaker2Cluster.getReplicas() == 0;
        String initCrbName = KafkaMirrorMaker2Resources.initContainerClusterRoleBindingName(kafkaMirrorMaker2.getMetadata().getName(), namespace);
        ClusterRoleBinding initCrb = mirrorMaker2Cluster.generateClusterRoleBinding();

        LOGGER.debugCr(reconciliation, "Updating Kafka MirrorMaker 2 cluster");

        connectServiceAccount(reconciliation, namespace, KafkaMirrorMaker2Resources.serviceAccountName(mirrorMaker2Cluster.getCluster()), mirrorMaker2Cluster)
                .compose(i -> connectInitClusterRoleBinding(reconciliation, initCrbName, initCrb))
                .compose(i -> connectRole(reconciliation, namespace, mirrorMaker2Cluster))
                .compose(i -> connectRoleBinding(reconciliation, namespace, mirrorMaker2Cluster))
                .compose(i -> connectNetworkPolicy(reconciliation, namespace, mirrorMaker2Cluster, true))
                .compose(i -> manualRollingUpdate(reconciliation, mirrorMaker2Cluster))
                .compose(i -> VertxUtil.toFuture(serviceOperations.reconcile(reconciliation, namespace, mirrorMaker2Cluster.getServiceName(), mirrorMaker2Cluster.generateService())))
                .compose(i -> VertxUtil.toFuture(serviceOperations.reconcile(reconciliation, namespace, mirrorMaker2Cluster.getComponentName(), mirrorMaker2Cluster.generateHeadlessService())))
                .compose(i -> tlsTrustedCertsSecret(reconciliation, namespace, mirrorMaker2Cluster))
                .compose(certs -> generateAuthHash(namespace, mirrorMaker2Cluster, certs))
                .compose(hash -> {
                    podAnnotations.put(Annotations.ANNO_STRIMZI_AUTH_HASH, Integer.toString(hash));
                    return Future.succeededFuture();
                })
                .compose(i -> generateMetricsAndLoggingConfigMap(reconciliation, mirrorMaker2Cluster))
                .compose(logAndMetricsConfigMap -> {
                    podAnnotations.put(Annotations.ANNO_STRIMZI_IO_CONFIGURATION_HASH, Util.hashStub(logAndMetricsConfigMap.getData().get(KafkaMirrorMaker2Cluster.KAFKA_CONNECT_CONFIGURATION_FILENAME)));
                    return VertxUtil.toFuture(configMapOperations.reconcile(reconciliation, namespace, logAndMetricsConfigMap.getMetadata().getName(), logAndMetricsConfigMap));
                })
                .compose(i -> VertxUtil.toFuture(ReconcilerUtils.reconcileJmxSecret(reconciliation, secretOperations, mirrorMaker2Cluster)))
                .compose(i -> connectPodDisruptionBudget(reconciliation, namespace, mirrorMaker2Cluster))
                .compose(i -> reconcilePodSet(reconciliation, mirrorMaker2Cluster, podAnnotations, null, null))
                .compose(i -> hasZeroReplicas ? Future.succeededFuture() : reconcileConnectors(reconciliation, kafkaMirrorMaker2, mirrorMaker2Cluster, kafkaMirrorMaker2Status))
                .map((Void) null)
                .onComplete(reconciliationResult -> {
                    // Extract warning conditions from reconciliation
                    List<Condition> warningConditions = kafkaMirrorMaker2Status.getConditions();
                    StatusUtils.setStatusConditionAndObservedGeneration(kafkaMirrorMaker2, kafkaMirrorMaker2Status, reconciliationResult.cause());
                    if (warningConditions != null && !warningConditions.isEmpty()) {
                        kafkaMirrorMaker2Status.addConditions(warningConditions);
                    }
                    if (!hasZeroReplicas) {
                        kafkaMirrorMaker2Status.setUrl(KafkaMirrorMaker2Resources.url(mirrorMaker2Cluster.getCluster(), namespace, KafkaMirrorMaker2Cluster.REST_API_PORT));
                    }
                    kafkaMirrorMaker2Status.setReplicas(mirrorMaker2Cluster.getReplicas());
                    kafkaMirrorMaker2Status.setLabelSelector(mirrorMaker2Cluster.getSelectorLabels().toSelectorString());

                    if (reconciliationResult.succeeded())   {
                        createOrUpdatePromise.complete(kafkaMirrorMaker2Status);
                    } else {
                        createOrUpdatePromise.fail(new ReconciliationException(kafkaMirrorMaker2Status, reconciliationResult.cause()));
                    }
                });

        return createOrUpdatePromise.future();
    }

    @Override
    protected KafkaMirrorMaker2Status createStatus(KafkaMirrorMaker2 ignored) {
        return new KafkaMirrorMaker2Status();
    }

    /**
     * Deletes the ClusterRoleBinding which as a cluster-scoped resource cannot be deleted by the ownerReference and
     * invokes the Gatekeeper deletion hooks. The custom resource is already gone at this point and the deletion will not be
     * retried. So the ClusterRoleBinding is always deleted, and a failing hook only fails the reconciliation.
     *
     * @param reconciliation    The Reconciliation identification
     * @return                  Future indicating the result of the deletion
     */
    @Override
    protected Future<Boolean> delete(Reconciliation reconciliation) {
        return Future.join(
                        VertxUtil.toFuture(ReconcilerUtils.withIgnoreRbacError(reconciliation, clusterRoleBindingOperations.reconcile(reconciliation, KafkaMirrorMaker2Resources.initContainerClusterRoleBindingName(reconciliation.name(), reconciliation.namespace()), null), null)),
                        VertxUtil.toFuture(ClusterOperatorGatekeeperPluginInvoker.kafkaMirrorMaker2Deletion(new GatekeeperKafkaMirrorMaker2DeletionContextImpl(), reconciliation.namespace(), reconciliation.name())))
                .map(Boolean.FALSE); // Return FALSE since other resources are still deleted by garbage collection
    }

    /**
     * Collects trusted certificates from ALL clusters (target + source)
     * and consolidates them into a single internal secret with cluster-specific keys
     *
     * @param reconciliation            Reconciliation marker
     * @param namespace                 Namespace where the secret will be created
     * @param mirrorMaker2Cluster       The MirrorMaker2 cluster model
     * @return  Future which completes when the reconciliation is done
     */
    @Override
    protected Future<Collection<String>> tlsTrustedCertsSecret(Reconciliation reconciliation, String namespace, KafkaConnectCluster mirrorMaker2Cluster) {
        Map<String, Future<List<String>>> certificatesFutures = new HashMap<>();

        if (mirrorMaker2Cluster.getTls() != null && mirrorMaker2Cluster.getTls().getTrustedCertificates() != null) {
            certificatesFutures.put(
                    KafkaConnectCluster.KAFKA_CONNECT_CERTIFICATES_KEY,
                    VertxUtil.toFuture(ReconcilerUtils.trustedCertificates(reconciliation, secretOperations, mirrorMaker2Cluster.getTls().getTrustedCertificates()))
            );
        }

        if (mirrorMaker2Cluster instanceof KafkaMirrorMaker2Cluster mm2Cluster) {
            for (KafkaMirrorMaker2ClusterSpec cluster : mm2Cluster.clusters()) {
                if (cluster.getTls() != null && cluster.getTls().getTrustedCertificates() != null) {
                    certificatesFutures.put(
                            KafkaMirrorMaker2Cluster.tlsCertificateKey(cluster.getAlias()),
                            VertxUtil.toFuture(ReconcilerUtils.trustedCertificates(reconciliation, secretOperations, cluster.getTls().getTrustedCertificates()))
                    );
                }
            }
        }

        if (certificatesFutures.isEmpty()) {
            // No TLS configured - delete the secret
            return VertxUtil.toFuture(secretOperations.reconcile(
                            reconciliation,
                            namespace,
                            KafkaConnectResources.internalTlsTrustedCertsSecretName(mirrorMaker2Cluster.getCluster()),
                            null))
                    .map(emptyList());
        }

        return Future.join(new ArrayList<>(certificatesFutures.values()))
                .compose(i -> {
                    Map<String, String> secretData = new HashMap<>();
                    // This will be used to calculate auth hash. Hence, a unique collection
                    // is required for the hash function.
                    Set<String> certs = new HashSet<>();
                    for (Map.Entry<String, Future<List<String>>> entry : certificatesFutures.entrySet()) {
                        Collection<String> certificates = entry.getValue().result();
                        if (certificates != null && !certificates.isEmpty()) {
                            secretData.put(entry.getKey(), Util.encodeToBase64(String.join("\n", certificates)));
                            certs.addAll(certificates);
                        }
                    }

                    return VertxUtil.toFuture(secretOperations.reconcile(
                                    reconciliation,
                                    namespace,
                                    KafkaConnectResources.internalTlsTrustedCertsSecretName(mirrorMaker2Cluster.getCluster()),
                                    mirrorMaker2Cluster.generateTlsTrustedCertsSecret(
                                            secretData,
                                            KafkaConnectResources.internalTlsTrustedCertsSecretName(mirrorMaker2Cluster.getCluster())
                                    )))
                            .map(ignore -> certs);
                });
    }

    /**
     * Generates a hash from the trusted TLS certificates that can be used to spot if it has changed.
     *
     * @param namespace               Namespace of the MirrorMaker2 cluster
     * @param mirrorMaker2Cluster     KafkaMirrorMaker2 cluster model
     * @param certs                   certificate Strings to calculate hash for
     *
     * @return                        Future for tracking the asynchronous result of generating the TLS auth hash
     */
    private Future<Integer> generateAuthHash(String namespace, KafkaMirrorMaker2Cluster mirrorMaker2Cluster, Collection<String> certs) {
        Promise<Integer> authHash = Promise.promise();

        int certsHash = certs.stream().mapToInt(String::hashCode).sum();

        Future.join(mirrorMaker2Cluster
                        .clusters()
                        .stream()
                        .map(cluster -> VertxUtil.toFuture(ReconcilerUtils.authTlsHash(secretOperations, namespace, cluster.getAuthentication(), emptyList())))
                        .collect(Collectors.toList())
                )
                .onSuccess(hashes -> {
                    int authsHash = hashes.<Integer>list()
                        .stream()
                        .mapToInt(i -> i)
                        .sum();
                    authHash.complete(authsHash + certsHash);
                }).onFailure(authHash::fail);

        return authHash.future();
    }

    /**
     * Reconcile all the MirrorMaker 2 connectors selected by the given MirrorMaker 2 instance.
     *
     * @param reconciliation        Reconciliation marker
     * @param kafkaMirrorMaker2     KafkaMirrorMaker2 custom resource
     * @param mirrorMaker2Cluster   The Mirror Maker 2 model class
     * @param mirrorMaker2Status    The status of the Mirror Maker 2 custom resource that will store the connector states
     *
     * @return A future, failed if any of the connectors could not be reconciled.
     */
    /* test */ Future<Void> reconcileConnectors(Reconciliation reconciliation, KafkaMirrorMaker2 kafkaMirrorMaker2, KafkaMirrorMaker2Cluster mirrorMaker2Cluster, KafkaMirrorMaker2Status mirrorMaker2Status) {
        String host = KafkaMirrorMaker2Resources.qualifiedServiceName(mirrorMaker2Cluster.getCluster(), reconciliation.namespace());
        KafkaConnectApi apiClient = connectClientProvider.apply(vertx);
        List<KafkaConnector> desiredConnectors = mirrorMaker2Cluster.connectors().generateConnectorDefinitions();

        return Future.fromCompletionStage(apiClient.list(reconciliation, host, port)).compose(currentConnectors -> {
            currentConnectors.removeAll(desiredConnectors.stream().map(c -> c.getMetadata().getName()).collect(Collectors.toSet()));

            Future<Void> deletionFuture = deleteConnectors(reconciliation, host, apiClient, currentConnectors);
            Future<Void> createOrUpdateFuture = createOrUpdateConnectors(reconciliation, host, apiClient, kafkaMirrorMaker2, desiredConnectors, mirrorMaker2Status);

            return Future.join(deletionFuture, createOrUpdateFuture).mapEmpty();
        });
    }

    private Future<Void> deleteConnectors(Reconciliation reconciliation, String host, KafkaConnectApi apiClient, List<String> connectorsForDeletion) {
        return Future.join(connectorsForDeletion.stream()
                        .map(connectorName -> {
                            LOGGER.debugCr(reconciliation, "Deleting connector {}", connectorName);
                            return Future.fromCompletionStage(apiClient.delete(reconciliation, host, port, connectorName));
                        })
                        .collect(Collectors.toList()))
                .mapEmpty();
    }

    private Future<Void> createOrUpdateConnectors(Reconciliation reconciliation, String host, KafkaConnectApi apiClient, KafkaMirrorMaker2 mirrorMaker2, List<KafkaConnector> connectors, KafkaMirrorMaker2Status mirrorMaker2Status) {
        return Future.join(connectors.stream()
                        .map(connector -> {
                            LOGGER.debugCr(reconciliation, "Creating / updating connector {}", connector.getMetadata().getName());
                            return createOrUpdateMirrorMaker2Connector(reconciliation, mirrorMaker2, apiClient, host, connector.getMetadata().getName(), connector.getSpec(), mirrorMaker2Status);
                        })
                        .collect(Collectors.toList()))
                .compose(i -> {
                    boolean failedConnector = mirrorMaker2Status.getConnectors().stream()
                            .anyMatch(connector -> {
                                @SuppressWarnings({ "rawtypes" })
                                Object state = ((Map) connector.getOrDefault("connector", emptyMap())).get("state");
                                return "FAILED".equalsIgnoreCase(state.toString());
                            });
                    if (failedConnector) {
                        return Future.failedFuture("One or more connectors are in FAILED state");
                    } else {
                        return Future.succeededFuture();
                    }
                })
                .mapEmpty();
    }

    private Future<Void> createOrUpdateMirrorMaker2Connector(Reconciliation reconciliation, KafkaMirrorMaker2 mirrorMaker2, KafkaConnectApi apiClient, String host, String connectorName, KafkaConnectorSpec connectorSpec, KafkaMirrorMaker2Status mirrorMaker2Status) {
        return maybeCreateOrUpdateConnector(reconciliation, host, apiClient, connectorName, connectorSpec, mirrorMaker2)
                .onComplete(result -> {
                    if (result.succeeded()) {
                        mirrorMaker2Status.addConditions(result.result().conditions);
                        mirrorMaker2Status.addConnector(result.result().statusResult);

                        AutoRestartStatus autoRestart = result.result().autoRestart;
                        if (autoRestart != null) {
                            autoRestart.setConnectorName(connectorName);
                            mirrorMaker2Status.addAutoRestartStatus(autoRestart);
                        }
                    } else {
                        maybeUpdateMirrorMaker2Status(reconciliation, mirrorMaker2, result.cause());
                    }
                }).mapEmpty();
    }

    private Future<Void> maybeUpdateMirrorMaker2Status(Reconciliation reconciliation, KafkaMirrorMaker2 mirrorMaker2, Throwable error) {
        KafkaMirrorMaker2Status status = new KafkaMirrorMaker2Status();
        if (error != null) {
            LOGGER.warnCr(reconciliation, "Error reconciling MirrorMaker 2 {}", mirrorMaker2.getMetadata().getName(), error);
        }
        StatusUtils.setStatusConditionAndObservedGeneration(mirrorMaker2, status, error);
        return maybeUpdateStatusCommon(resourceOperator, mirrorMaker2, reconciliation, status,
            (mirror1, status2) -> new KafkaMirrorMaker2Builder(mirror1).withStatus(status2).build());
    }

    // Methods for working with connector restarts

    /**
     * Checks whether the provided KafkaMirrorMaker2 resource has the strimzi.io/restart-connector annotation, and
     * whether it's value matches the supplied connectorName
     *
     * @param resource          KafkaMirrorMaker2 resource instance to check
     * @param connectorName     Connector name of the MM2 connector to check
     *
     * @return  True if the provided resource instance has the strimzi.io/restart-connector annotation. False otherwise.
     */
    @Override
    protected boolean hasRestartAnnotation(HasMetadata resource, String connectorName) {
        String restartAnnotationConnectorName = Annotations.stringAnnotation(resource, ANNO_STRIMZI_IO_RESTART_CONNECTOR, null);
        return restartAnnotationConnectorName != null && restartAnnotationConnectorName.contains(connectorName);
    }

    /**
     * Checks if restart annotation value has valid combination of values. These are valid and not valid combinations:
     * strimzi.io/restart-connector=mirrormaker_connector_name:includeTasks,onlyFailed # restart with args: includeTasks=true and onlyFailed=true
     * strimzi.io/restart-connector=mirrormaker_connector_name:includeTasks # restart with args: includeTasks=true and onlyFailed=false
     * strimzi.io/restart-connector=mirrormaker_connector_name:onlyFailed # restart with args: includeTasks=false and onlyFailed=true
     * strimzi.io/restart-connector=mirrormaker_connector_name # restart with args: includeTasks=false and onlyFailed=false
     * strimzi.io/restart-connector=includeTasks,onlyFailed # do not restart, fail and log error because connector name is required
     *
     * @param resource          Resource instance to check
     *
     * @return True if the provided resource has valid restart annotation. False otherwise.
     * */
    protected boolean restartAnnotationIsValid(HasMetadata resource, String connectorName) {
        String restartValue = Annotations.stringAnnotation(resource, ANNO_STRIMZI_IO_RESTART_CONNECTOR, "");
        String[] values = restartValue.split(":");

        // invalid format, more than one ':' character
        if (values.length != 1 && values.length != 2) {
            return false;
        }

        // check if connector name is present and valid
        if (!values[0].equalsIgnoreCase(connectorName)) {
            return false;
        }

        // we expect that second item in array contains a list of arguments to be used
        if (values.length == 2) {
            String[] argValues = values[1].split(",");

            for (String arg : argValues) {
                if (!STRIMZI_IO_RESTART_INCLUDE_TASKS_ARG.equalsIgnoreCase(arg.trim()) && !STRIMZI_IO_RESTART_ONLY_FAILED_ARG.equalsIgnoreCase(arg.trim())) {
                    // invalid argument found
                    return false;
                }
            }
        }

        return true;
    }

    /**
     * Checks whether the provided resource instance (a KafkaConnector or KafkaMirrorMaker2) has argument includeTasks in restart annotation.
     *
     * @param resource          Resource instance to check
     *
     * @return True if the provided resource has argument includeTasks in restart annotation. False otherwise.
     */
    @Override
    protected boolean restartAnnotationHasIncludeTasksArg(HasMetadata resource) {
        return Annotations.stringAnnotation(resource, ANNO_STRIMZI_IO_RESTART_CONNECTOR, "")
                .contains(STRIMZI_IO_RESTART_INCLUDE_TASKS_ARG);
    }


    /**
     * Checks whether the provided resource instance (a KafkaConnector or KafkaMirrorMaker2) has argument onlyFailedTasks in restart annotation.
     *
     * @param resource          Resource instance to check
     *
     * @return True if the provided resource has argument onlyFailedTasks in restart annotation. False otherwise.
     */
    @Override
    protected boolean restartAnnotationHasOnlyFailedTasksArg(HasMetadata resource) {
        return Annotations.stringAnnotation(resource, ANNO_STRIMZI_IO_RESTART_CONNECTOR, "")
                .contains(STRIMZI_IO_RESTART_ONLY_FAILED_ARG);
    }

    /**
     * Return the ID of the connector task to be restarted if the provided resource instance has the strimzi.io/restart-connector-task annotation
     *
     * @param resource          KafkaMirrorMaker2 resource instance to check
     * @param connectorName     Connector name of the MM2 connector to check
     *
     * @return  The ID of the task to be restarted if the provided KafkaMirrorMaker2 resource instance has the strimzi.io/restart-connector-task annotation or -1 otherwise.
     */
    @SuppressWarnings({ "rawtypes" })
    @Override
    protected int getRestartTaskAnnotationTaskID(CustomResource resource, String connectorName) {
        int taskID = -1;
        String connectorTask = Annotations.stringAnnotation(resource, ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK, "").trim();
        Matcher connectorTaskMatcher = ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK_PATTERN.matcher(connectorTask);
        if (connectorTaskMatcher.matches() && connectorTaskMatcher.group(ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK_PATTERN_CONNECTOR).equals(connectorName)) {
            taskID = Integer.parseInt(connectorTaskMatcher.group(ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK_PATTERN_TASK));
        }
        return taskID;
    }

    /**
     * Patches the custom resource to remove the restart annotation
     *
     * @param reconciliation    Reconciliation marker
     * @param resource          KafkaMirrorMaker2 resource from which the annotation should be removed
     *
     * @return  Future that indicates the operation completion
     */
    @SuppressWarnings({ "rawtypes" })
    @Override
    protected Future<Void> removeRestartAnnotation(Reconciliation reconciliation, CustomResource resource) {
        return removeAnnotation(reconciliation, (KafkaMirrorMaker2) resource, ANNO_STRIMZI_IO_RESTART_CONNECTOR);
    }


    /**
     * Patches the custom resource to remove the restart task annotation
     *
     * @param reconciliation    Reconciliation marker
     * @param resource          KafkaMirrorMaker2 resource from which the annotation should be removed
     *
     * @return  Future that indicates the operation completion
     */
    @SuppressWarnings({ "rawtypes" })
    @Override
    protected Future<Void> removeRestartTaskAnnotation(Reconciliation reconciliation, CustomResource resource) {
        return removeAnnotation(reconciliation, (KafkaMirrorMaker2) resource, ANNO_STRIMZI_IO_RESTART_CONNECTOR_TASK);
    }

    /**
     * Patches the KafkaMirrorMaker2 CR to remove the supplied annotation.
     *
     * @param reconciliation    Reconciliation marker
     * @param resource          KafkaMirrorMaker2 resource from which the annotation should be removed
     * @param annotationKey     Annotation that should be removed
     *
     * @return  Future that indicates the operation completion
     */
    private Future<Void> removeAnnotation(Reconciliation reconciliation, KafkaMirrorMaker2 resource, String annotationKey) {
        return removeAnnotations(reconciliation, resource, List.of(annotationKey));
    }

    /**
     * Patches the KafkaMirrorMaker2 CR to remove the supplied annotations. The resource used in the reconciliation might
     * have been modified by the Gatekeeper plugins and these modifications should never be stored in the Kubernetes API.
     * So the annotations are removed from the latest version of the resource fetched from the Kubernetes API.
     *
     * @param reconciliation    Reconciliation marker
     * @param resource          KafkaMirrorMaker2 resource from which the annotations should be removed
     * @param annotationKeys     List of Annotations that should be removed
     *
     * @return  Future that indicates the operation completion
     */
    private Future<Void> removeAnnotations(Reconciliation reconciliation, KafkaMirrorMaker2 resource, List<String> annotationKeys) {
        LOGGER.debugCr(reconciliation, "Removing annotations {}", annotationKeys);
        Map<String, String> annotationsToRemove = annotationKeys.stream().collect(Collectors.toMap(key -> key, key -> ""));

        return VertxUtil.toFuture(resourceOperator.getAsync(resource.getMetadata().getNamespace(), resource.getMetadata().getName()))
                .compose(currentResource -> {
                    if (currentResource == null) {
                        LOGGER.warnCr(reconciliation, "Current KafkaMirrorMaker2 resource not found, skipping removal of annotations {}", annotationKeys);
                        return Future.succeededFuture();
                    }

                    KafkaMirrorMaker2 patchedKafkaMirrorMaker2 = new KafkaMirrorMaker2Builder(currentResource)
                            .editMetadata()
                                .removeFromAnnotations(annotationsToRemove)
                            .endMetadata()
                            .build();
                    return VertxUtil.toFuture(resourceOperator.patchAsync(reconciliation, patchedKafkaMirrorMaker2))
                            .mapEmpty();
                });
    }

    /**
     * Returns the previous auto-restart status with the information about the previous restarts (number of restarts and
     * last restart timestamp). For Mirror Maker 2, this information is gathered from the KafkaMirrorMaker2 resource
     * passed to this method.
     *
     * @param reconciliation    Reconciliation marker
     * @param connectorName     Name of the connector for which the restart should be returned
     * @param resource          The KafkaMirrorMaker2 custom resource that configures the connector
     *
     * @return  The previous auto-restart status
     */
    @SuppressWarnings({ "rawtypes" })
    @Override
    protected Future<AutoRestartStatus> previousAutoRestartStatus(Reconciliation reconciliation, String connectorName, CustomResource resource)  {
        if (resource instanceof KafkaMirrorMaker2 kafkaMirrorMaker2)    {
            if (kafkaMirrorMaker2.getStatus() != null
                    && kafkaMirrorMaker2.getStatus().getAutoRestartStatuses() != null)    {
                AutoRestartStatus ars = kafkaMirrorMaker2.getStatus().getAutoRestartStatuses().stream().filter(c -> connectorName.equals(c.getConnectorName())).findFirst().orElse(null);
                return Future.succeededFuture(ars);
            } else {
                // The status does not exist yet or has no auto-restarts stored
                return Future.succeededFuture(null);
            }
        } else {
            // Something went wrong, and we return null as the auto-restart status
            LOGGER.warnCr(reconciliation, "The Kafka Mirror Maker 2 resource is missing or has a wrong type.", reconciliation.namespace(), reconciliation.name());
            return Future.succeededFuture(null);
        }
    }

    // Methods for working with connector offsets

    /**
     * Returns the operation to perform for connector offsets of the provided custom resource.
     * For KafkaMirrorMaker2 returns the value of strimzi.io/connector-offsets annotation on the provided KafkaMirrorMaker2.
     * Also verifies the strimzi.io/mirrormaker-connector annotation is present on the resource and references the connector being reconciled.
     * If both annotations are present, but the mirrormaker-connector annotation references a different connector,
     * the value 'none' is returned.
     *
     * @param resource          KafkaMirrorMaker2 resource instance to check
     * @param connectorName     Name of the connector being reconciled
     *
     * @return  The operation to perform for connector offsets of the connector being reconciled as part of the provided KafkaMirrorMaker2.
     * @throws InvalidResourceException if one of strimzi.io/connector-offsets or strimzi.io/mirrormaker-connector is missing.
     */
    @SuppressWarnings({ "rawtypes" })
    @Override
    protected KafkaConnectorOffsetsAnnotation getConnectorOffsetsOperation(CustomResource resource, String connectorName) {
        boolean offsetsAnnotationPresent = Annotations.hasAnnotation(resource, ANNO_STRIMZI_IO_CONNECTOR_OFFSETS);
        boolean connectorAnnotationPresent = Annotations.hasAnnotation(resource, ANNO_STRIMZI_IO_MIRRORMAKER_CONNECTOR);
        if (offsetsAnnotationPresent && !connectorAnnotationPresent) {
            throw new InvalidResourceException(String.format("KafkaMirrorMaker2 resource %s/%s is missing annotation strimzi.io/mirrormaker-connector", resource.getMetadata().getNamespace(), resource.getMetadata().getName()));
        }
        if (!offsetsAnnotationPresent && connectorAnnotationPresent) {
            throw new InvalidResourceException(String.format("KafkaMirrorMaker2 resource %s/%s is missing annotation strimzi.io/connector-offsets", resource.getMetadata().getNamespace(), resource.getMetadata().getName()));
        }
        String annotation = connectorName.equals(Annotations.stringAnnotation(resource, ANNO_STRIMZI_IO_MIRRORMAKER_CONNECTOR, "")) ?
                Annotations.stringAnnotation(resource, ANNO_STRIMZI_IO_CONNECTOR_OFFSETS, KafkaConnectorOffsetsAnnotation.none.toString()) :
                KafkaConnectorOffsetsAnnotation.none.toString();
        return KafkaConnectorOffsetsAnnotation.valueOf(annotation);
    }

    /**
     * Patches the custom resource to remove the connector-offsets annotation
     *
     * @param reconciliation    Reconciliation marker
     * @param resource          KafkaMirrorMaker2 resource from which the annotation should be removed
     *
     * @return  Future that indicates the operation completion
     */
    @SuppressWarnings({ "rawtypes" })
    @Override
    protected Future<Void> removeConnectorOffsetsAnnotations(Reconciliation reconciliation, CustomResource resource) {
        return removeAnnotations(reconciliation, (KafkaMirrorMaker2) resource, List.of(ANNO_STRIMZI_IO_CONNECTOR_OFFSETS, ANNO_STRIMZI_IO_MIRRORMAKER_CONNECTOR));
    }

    /**
     * Returns the key to use for either writing connector offsets to a ConfigMap or fetching connector offsets
     * from a ConfigMap.
     *
     * @param connectorName Name of the connector that is being managed.
     *
     * @return The String to use when interacting with ConfigMap resources.
     */
    @Override
    protected String getConnectorOffsetsConfigMapEntryKey(String connectorName) {
        return connectorName.replace("->", "--") + ".json";
    }
}
