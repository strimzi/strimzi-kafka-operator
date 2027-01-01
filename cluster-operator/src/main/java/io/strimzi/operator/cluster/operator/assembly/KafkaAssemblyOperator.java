/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.Watcher;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.strimzi.api.kafka.model.common.Condition;
import io.strimzi.api.kafka.model.common.ConditionBuilder;
import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaBuilder;
import io.strimzi.api.kafka.model.kafka.KafkaList;
import io.strimzi.api.kafka.model.kafka.KafkaResources;
import io.strimzi.api.kafka.model.kafka.KafkaSpec;
import io.strimzi.api.kafka.model.kafka.KafkaStatus;
import io.strimzi.api.kafka.model.kafka.KafkaStatusBuilder;
import io.strimzi.api.kafka.model.kafka.Storage;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePool;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePoolList;
import io.strimzi.api.kafka.model.podset.StrimziPodSet;
import io.strimzi.certs.CertIssuer;
import io.strimzi.operator.cluster.ClusterOperatorConfig;
import io.strimzi.operator.cluster.PlatformFeaturesAvailability;
import io.strimzi.operator.cluster.gatekeeper.ClusterOperatorGatekeeperPluginInvoker;
import io.strimzi.operator.cluster.gatekeeper.GatekeeperKafkaReconciliationUtils;
import io.strimzi.operator.cluster.gatekeeper.impl.GatekeeperKafkaDeletionContextImpl;
import io.strimzi.operator.cluster.model.KafkaCluster;
import io.strimzi.operator.cluster.model.KafkaVersionChange;
import io.strimzi.operator.cluster.model.ModelUtils;
import io.strimzi.operator.cluster.model.NodeRef;
import io.strimzi.operator.cluster.model.clustersecurity.kafka.KafkaClusterSecurityContext;
import io.strimzi.operator.cluster.operator.VertxUtil;
import io.strimzi.operator.cluster.operator.resource.ResourceOperatorSupplier;
import io.strimzi.operator.cluster.operator.resource.kubernetes.StrimziPodSetOperator;
import io.strimzi.operator.common.Annotations;
import io.strimzi.operator.common.InvalidConfigurationException;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.ca.Ca;
import io.strimzi.operator.common.config.ConfigParameter;
import io.strimzi.operator.common.model.InvalidResourceException;
import io.strimzi.operator.common.model.Labels;
import io.strimzi.operator.common.model.NamespaceAndName;
import io.strimzi.operator.common.model.PasswordGenerator;
import io.strimzi.operator.common.model.StatusDiff;
import io.strimzi.operator.common.model.StatusUtils;
import io.strimzi.operator.common.operator.resource.kubernetes.CrdOperator;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;

import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Assembly operator for the Kafka custom resource. It manages the following components:
 *   - Kafka cluster
 *   - Entity operator
 *   - Cruise Control
 *   - Kafka Exporter
 */
public class KafkaAssemblyOperator extends AbstractAssemblyOperator<KubernetesClient, Kafka, KafkaList, Resource<Kafka>, KafkaSpec, KafkaStatus> {
    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(KafkaAssemblyOperator.class.getName());

    private static final Properties PROPERTIES = new Properties();
    /**
     * Version of the Strimzi operator (based on project version from the pom.xml)
     */
    /* test */ static final String OPERATOR_VERSION;

    static {
        InputStream propertiesFile = KafkaAssemblyOperator.class.getResourceAsStream("/.properties");
        try {
            try {
                PROPERTIES.load(propertiesFile);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        } finally {
            try {
                propertiesFile.close();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
        OPERATOR_VERSION = PROPERTIES.getProperty("version");
    }

    /**
     * Intentionally shadowing inherited field to make it in specific implementation dedicated for the Kafka assembly
     */
    private final KafkaAssemblyOperatorMetricsHolder metrics;

    private final PlatformFeaturesAvailability pfa;
    /* test */ final ClusterOperatorConfig config;
    /* test */ final ResourceOperatorSupplier supplier;

    private final CrdOperator<KubernetesClient, Kafka, KafkaList> kafkaOperator;
    private final StrimziPodSetOperator strimziPodSetOperator;
    private final CrdOperator<KubernetesClient, KafkaNodePool, KafkaNodePoolList> nodePoolOperator;
    protected Clock clock;

    /**
     * Constructs a new KafkaAssemblyOperator.
     *
     * @param vertx The Vertx instance
     * @param pfa Platform features availability properties
     * @param certIssuer Certificate issuer
     * @param passwordGenerator Password generator
     * @param supplier Supplies the operators for different resources
     * @param config ClusterOperator configuration. Used to get the user-configured image pull policy and the secrets.
     */
    public KafkaAssemblyOperator(Vertx vertx, PlatformFeaturesAvailability pfa,
                                 CertIssuer certIssuer, PasswordGenerator passwordGenerator,
                                 ResourceOperatorSupplier supplier, ClusterOperatorConfig config) {
        super(vertx, Kafka.RESOURCE_KIND, certIssuer, passwordGenerator, supplier.kafkaOperator, supplier, config);
        this.pfa = pfa;
        this.config = config;
        this.supplier = supplier;

        this.operationTimeoutMs = config.getOperationTimeoutMs();
        this.kafkaOperator = supplier.kafkaOperator;
        this.nodePoolOperator = supplier.kafkaNodePoolOperator;
        this.strimziPodSetOperator = supplier.strimziPodSetOperator;
        this.metrics = new KafkaAssemblyOperatorMetricsHolder(Kafka.RESOURCE_KIND, config.getCustomResourceSelector(), supplier.metricsProvider);
        this.clock = Clock.systemUTC();
    }

    @Override
    public void reconcileThese(String trigger, Set<NamespaceAndName> desiredNames, String namespace, Handler<AsyncResult<Void>> handler) {
        super.reconcileThese(trigger, desiredNames, namespace, ignore -> {
            VertxUtil.toFuture(nodePoolOperator.listAsync(namespace, selector()))
                    .onComplete(ar -> {
                        if (ar.succeeded()) {
                            metrics.resetNodePoolCounters(namespace);
                            ar.result().forEach(nodePool ->
                                    metrics.nodePoolResourceCounter(nodePool.getMetadata().getNamespace()).incrementAndGet());
                            handler.handle(Future.succeededFuture());
                        } else {
                            handler.handle(ar.map((Void) null));
                        }
                    });
        });
    }

    @Override
    public Future<KafkaStatus> createOrUpdate(Reconciliation reconciliation, Kafka kafkaAssembly) {
        return VertxUtil.toFuture(nodePoolOperator.listAsync(reconciliation.namespace(), Labels.fromMap(Map.of(Labels.STRIMZI_CLUSTER_LABEL, reconciliation.name()))))
                .recover(error -> {
                    LOGGER.errorCr(reconciliation, "Failed to get the KafkaNodePool resources", error);
                    return Future.failedFuture(reconciliationFailed(kafkaAssembly, new KafkaStatus(), error));
                })
                .compose(nodePools -> GatekeeperKafkaReconciliationUtils.createOrUpdateWrapper(
                        reconciliation,
                        kafkaAssembly,
                        nodePools,
                        (kafka, pools) -> createOrUpdateKafka(reconciliation, kafka, pools),
                        error -> reconciliationFailed(kafkaAssembly, new KafkaStatus(), error)
                ));
    }

    /**
     * Creates or updates the Kafka cluster. It is called with the custom resources that already passed through the entry
     * phase of the Gatekeeper plugins. The resources might have been modified by the plugins, so apart from their status,
     * they should never be written back to the Kubernetes API.
     *
     * @param reconciliation    Reconciliation marker
     * @param kafkaAssembly     The Kafka resource returned by the Gatekeeper plugins
     * @param nodePools         The KafkaNodePool resources returned by the Gatekeeper plugins
     *
     * @return  Future which completes with the new status of the Kafka resource
     */
    private Future<KafkaStatus> createOrUpdateKafka(Reconciliation reconciliation, Kafka kafkaAssembly, List<KafkaNodePool> nodePools) {
        ReconciliationState reconcileState = createReconciliationState(reconciliation, kafkaAssembly, nodePools);

        return reconcile(reconcileState)
                .map(i -> reconciliationSucceeded(kafkaAssembly, reconcileState.kafkaStatus))
                .recover(error -> Future.failedFuture(reconciliationFailed(kafkaAssembly, reconcileState.kafkaStatus, error)));
    }

    /**
     * Completes the status after a successful reconciliation.
     *
     * @param kafkaAssembly     The Kafka custom resource
     * @param status            The status created during the reconciliation
     *
     * @return  The completed status
     */
    private KafkaStatus reconciliationSucceeded(Kafka kafkaAssembly, KafkaStatus status) {
        copyFromPreviousStatus(kafkaAssembly, status);

        // successful reconcile, write operator version to successful reconcile field
        status.setOperatorLastSuccessfulVersion(OPERATOR_VERSION);
        status.addCondition(new ConditionBuilder()
                .withLastTransitionTime(StatusUtils.iso8601(clock.instant()))
                .withType("Ready")
                .withStatus("True")
                .build());

        return status;
    }

    /**
     * Completes the status after a failed reconciliation and wraps it into an exception.
     *
     * @param kafkaAssembly     The Kafka custom resource
     * @param status            The status created during the reconciliation
     * @param error             The error that caused the reconciliation to fail
     *
     * @return  The exception with the completed status and the original error
     */
    private ReconciliationException reconciliationFailed(Kafka kafkaAssembly, KafkaStatus status, Throwable error) {
        copyFromPreviousStatus(kafkaAssembly, status);

        status.addCondition(new ConditionBuilder()
                .withLastTransitionTime(StatusUtils.iso8601(clock.instant()))
                .withType("NotReady")
                .withStatus("True")
                .withReason(error.getClass().getSimpleName())
                .withMessage(error.getMessage())
                .build());

        return new ReconciliationException(status, error);
    }

    /**
     * Sets the observed generation in the new status. And when some of the fields are not set in the new status (for
     * example because the reconciliation failed), but the existing resource has them set in its status, copies them over.
     *
     * @param kafkaAssembly     The Kafka custom resource with the previous status
     * @param status            The new status
     */
    private static void copyFromPreviousStatus(Kafka kafkaAssembly, KafkaStatus status) {
        if (kafkaAssembly.getMetadata().getGeneration() != null)    {
            status.setObservedGeneration(kafkaAssembly.getMetadata().getGeneration());
        }

        if (kafkaAssembly.getStatus() != null)  {
            if (status.getClusterId() == null
                    && kafkaAssembly.getStatus().getClusterId() != null)  {
                // Copy the Cluster ID if needed
                status.setClusterId(kafkaAssembly.getStatus().getClusterId());
            }

            if (kafkaAssembly.getStatus().getOperatorLastSuccessfulVersion() != null)  {
                // Copy the last successful operator version if needed
                status.setOperatorLastSuccessfulVersion(kafkaAssembly.getStatus().getOperatorLastSuccessfulVersion());
            }

            if (status.getKafkaVersion() == null
                    && kafkaAssembly.getStatus().getKafkaVersion() != null)  {
                // Copy the Kafka version if needed
                status.setKafkaVersion(kafkaAssembly.getStatus().getKafkaVersion());
            }

            if (status.getKafkaMetadataVersion() == null
                    && kafkaAssembly.getStatus().getKafkaMetadataVersion() != null)  {
                // Copy the metadata version if needed
                status.setKafkaMetadataVersion(kafkaAssembly.getStatus().getKafkaMetadataVersion());
            }

            if (status.getAutoRebalance() == null
                    && kafkaAssembly.getStatus().getAutoRebalance() != null
                    && isAutoRebalancingEnabled(kafkaAssembly)) {
                // Copy the auto-rebalance state if needed (i.e. reconciliation failed) but only if
                // the auto-rebalance is enabled otherwise I could reset it to null if needed
                status.setAutoRebalance(kafkaAssembly.getStatus().getAutoRebalance());
            }

            if (status.getClusterSecurity() == null)    {
                // Copy the cluster security state if needed
                status.setClusterSecurity(kafkaAssembly.getStatus().getClusterSecurity());
            }
        }
    }

    /**
     * Checks if autorebalance is enabled in the Cruise Control configuration.
     *
     * @param kafkaAssembly     The Kafka custom resource
     *
     * @return true if the autorebalance is enabled within the Cruise Control configuration, false otherwise
     */
    private static boolean isAutoRebalancingEnabled(Kafka kafkaAssembly) {
        return kafkaAssembly.getSpec().getCruiseControl() != null && kafkaAssembly.getSpec().getCruiseControl().getAutoRebalance() != null;
    }

    Future<Void> reconcile(ReconciliationState reconcileState)  {
        Promise<Void> chainPromise = Promise.promise();

        reconcileState.initialize()
                .compose(state -> state.initialStatus())
                // Preparation steps => prepare cluster descriptions, handle CA creation or changes
                .compose(state -> state.reconcileCas(clock))
                .compose(state -> state.emitCertificateSecretMetrics())
                .compose(state -> state.versionChange())

                // Run reconciliations of the different components
                .compose(state -> state.reconcileKafka(clock))
                .compose(state -> state.reconcileCruiseControl(clock))
                .compose(state -> state.reconcileEntityOperator(clock))
                .compose(state -> state.reconcileKafkaExporter(clock))
                .compose(state -> state.reconcileExtraMetrics(clock))
                .compose(state -> state.reconcileKafkaAutoRebalancing())

                // Finish the reconciliation
                .map((Void) null)
                .onComplete(chainPromise);

        return chainPromise.future();
    }

    ReconciliationState createReconciliationState(Reconciliation reconciliation, Kafka kafkaAssembly, List<KafkaNodePool> nodePools) {
        return new ReconciliationState(reconciliation, kafkaAssembly, nodePools);
    }

    /**
     * Hold the mutable state during a reconciliation
     */
    class ReconciliationState {
        private final String namespace;
        private final String name;
        private final Kafka kafkaAssembly;
        private final List<KafkaNodePool> nodePools;
        private final Reconciliation reconciliation;

        /* test */ KafkaVersionChange versionChange;

        private Ca clusterCa;
        private Ca clientsCa;

        // Needed by Cruise control to configure the cluster, its nodes and their storage and resource configuration
        private Set<NodeRef> kafkaBrokerNodes;
        private Map<String, Storage> kafkaBrokerStorage;
        private Map<String, ResourceRequirements> kafkaBrokerResources;
        // needed to take information for the auto-rebalancing on scaling via Cruise Control
        private Set<Integer> scalingDownBlockedNodes;
        private KafkaClusterSecurityContext securityContext;

        /* test */ KafkaStatus kafkaStatus = new KafkaStatus();

        ReconciliationState(Reconciliation reconciliation, Kafka kafkaAssembly, List<KafkaNodePool> nodePools) {
            this.reconciliation = reconciliation;
            this.kafkaAssembly = kafkaAssembly;
            this.nodePools = nodePools;
            this.namespace = kafkaAssembly.getMetadata().getNamespace();
            this.name = kafkaAssembly.getMetadata().getName();
        }

        /**
         * Initializes the reconciliation state and checks that the node pools exist.
         *
         * @return  Future that returns when the reconciliation state has been initialized
         */
        Future<ReconciliationState> initialize() {
            // Initialize the security context from the Kafka CR and set it in the status.
            try {
                this.securityContext = KafkaClusterSecurityContext.fromCrd(kafkaAssembly, pfa.getOidcDiscovery());
                this.kafkaStatus.setClusterSecurity(securityContext.toStatus());

                // Check that the node pools exist before anything is created or changed. The node pools are validated
                // in detail later when the KafkaCluster model is created.
                if (nodePools.isEmpty()) {
                    throw new InvalidConfigurationException("No KafkaNodePools found for Kafka cluster " + name);
                }

                // NOTE: To correctly propagate any possible errors into the Kafka CR, we have to make sure to fail
                // the Future in case of any errors.
                return Future.succeededFuture(this);
            } catch (InvalidResourceException | InvalidConfigurationException e) {
                return Future.failedFuture(e);
            }
        }

        /**
         * Updates the Status field of the Kafka CR. It diffs the desired status against the current status and calls
         * the update only when there is any difference in non-timestamp fields.
         *
         * @param desiredStatus The KafkaStatus which should be set
         *
         * @return  Future which completes when the status subresource is updated
         */
        Future<Void> updateStatus(KafkaStatus desiredStatus) {
            Promise<Void> updateStatusPromise = Promise.promise();

            VertxUtil.toFuture(kafkaOperator.getAsync(namespace, name)).onComplete(getRes -> {
                if (getRes.succeeded())    {
                    Kafka kafka = getRes.result();

                    if (kafka != null) {
                        KafkaStatus currentStatus = kafka.getStatus();

                        StatusDiff ksDiff = new StatusDiff(reconciliation, currentStatus, desiredStatus);

                        if (!ksDiff.isEmpty()) {
                            Kafka resourceWithNewStatus = new KafkaBuilder(kafka).withStatus(desiredStatus).build();

                            VertxUtil.toFuture(kafkaOperator.updateStatusAsync(reconciliation, resourceWithNewStatus)).onComplete(updateRes -> {
                                if (updateRes.succeeded()) {
                                    LOGGER.debugCr(reconciliation, "Completed status update");
                                    updateStatusPromise.complete();
                                } else {
                                    LOGGER.errorCr(reconciliation, "Failed to update status", updateRes.cause());
                                    updateStatusPromise.fail(updateRes.cause());
                                }
                            });
                        } else {
                            LOGGER.debugCr(reconciliation, "Status did not change");
                            updateStatusPromise.complete();
                        }
                    } else {
                        LOGGER.errorCr(reconciliation, "Current Kafka resource not found");
                        updateStatusPromise.fail("Current Kafka resource not found");
                    }
                } else {
                    LOGGER.errorCr(reconciliation, "Failed to get the current Kafka resource and its status", getRes.cause());
                    updateStatusPromise.fail(getRes.cause());
                }
            });

            return updateStatusPromise.future();
        }

        /**
         * Sets the initial status when the Kafka resource is created and the cluster starts deploying.
         *
         * @return  Future which returns when the initial state is set
         */
        Future<ReconciliationState> initialStatus() {
            Promise<ReconciliationState> initialStatusPromise = Promise.promise();

            VertxUtil.toFuture(kafkaOperator.getAsync(namespace, name)).onComplete(getRes -> {
                if (getRes.succeeded())    {
                    Kafka kafka = getRes.result();

                    if (kafka != null && kafka.getStatus() == null) {
                        LOGGER.debugCr(reconciliation, "Setting the initial status for a new resource");

                        Condition deployingCondition = new ConditionBuilder()
                                .withLastTransitionTime(StatusUtils.iso8601(clock.instant()))
                                .withType("NotReady")
                                .withStatus("True")
                                .withReason("Creating")
                                .withMessage("Kafka cluster is being deployed")
                                .build();

                        KafkaStatus initialStatus = new KafkaStatusBuilder()
                                .addToConditions(deployingCondition)
                                .build();

                        updateStatus(initialStatus).map(this).onComplete(initialStatusPromise);
                    } else {
                        LOGGER.debugCr(reconciliation, "Status is already set. No need to set initial status");
                        initialStatusPromise.complete(this);
                    }
                } else {
                    LOGGER.errorCr(reconciliation, "Failed to get the current Kafka resource and its status", getRes.cause());
                    initialStatusPromise.fail(getRes.cause());
                }
            });

            return initialStatusPromise.future();
        }

        private Storage getOldStorage(HasMetadata sts)  {
            Storage storage = null;

            if (sts != null)    {
                String jsonStorage = Annotations.stringAnnotation(sts, Annotations.ANNO_STRIMZI_IO_STORAGE, null);

                if (jsonStorage != null)    {
                    storage = ModelUtils.decodeStorageFromJson(jsonStorage);
                }
            }

            return storage;
        }

        /**
         * Provider method for CaReconciler. Overriding this method can be used to get mocked creator.
         *
         * @return  CaReconciler instance
         */
        CaReconciler caReconciler()   {
            return new CaReconciler(reconciliation, kafkaAssembly, config, supplier, certIssuer, passwordGenerator, pfa, securityContext);
        }

        /**
         * Creates the CaReconciler instance and reconciles the Clients and Cluster CAs. The resulting CAs are stored
         * in the ReconciliationState and used later to reconcile the operands.
         *
         * @param clock     The clock for supplying the reconciler with the time instant of each reconciliation cycle.
         *                  That time is used for checking maintenance windows
         *
         * @return  Future with Reconciliation State
         */
        Future<ReconciliationState> reconcileCas(Clock clock)    {
            return VertxUtil.toFuture(caReconciler()
                    .reconcile(clock, kafkaStatus)
                    .thenApply(cas -> {
                        this.clusterCa = cas.clusterCa();
                        this.clientsCa = cas.clientsCa();
                        return this;
                    }));
        }

        /**
         * Emits the certificate expiration metric for cluster CA and client CA
         *
         * @return  Future with Reconciliation State
         */
        Future<ReconciliationState> emitCertificateSecretMetrics() {
            long serverCertificateExpiration = this.clusterCa.getCertificateExpirationDateEpoch();
            metrics.clusterCaCertificateExpiration(this.name, this.namespace).set(serverCertificateExpiration);

            long clientCertificateExpiration = this.clientsCa.getCertificateExpirationDateEpoch();
            metrics.clientCaCertificateExpiration(this.name, this.namespace).set(clientCertificateExpiration);

            return Future.succeededFuture(this);
        }

        /**
         * Provider method for VersionChangeCreator. Overriding this method can be used to get mocked creator.
         *
         * @return  VersionChangeCreator instance
         */
        KRaftVersionChangeCreator versionChangeCreator()   {
            return new KRaftVersionChangeCreator(reconciliation, kafkaAssembly, config, supplier);
        }

        /**
         * Creates the KafkaVersionChange instance describing the version changes in this reconciliation.
         *
         * @return  Future with Reconciliation State
         */
        Future<ReconciliationState> versionChange()    {
            return VertxUtil.toFuture(versionChangeCreator()
                    .reconcile())
                    .compose(versionChange -> {
                        this.versionChange = versionChange;
                        return Future.succeededFuture(this);
                    });
        }

        /**
         * Provider method for Kafka reconciler. Overriding this method can be used to get mocked reconciler. This
         * method expects that the information about current storage and replicas are collected and passed as arguments.
         * Overriding this method can be used to get mocked reconciler.
         *
         * @param kafkaCluster      The KafkaCluster model instance
         *
         * @return  KafkaReconciler instance
         */
        KafkaReconciler kafkaReconciler(KafkaCluster kafkaCluster) {
            return new KafkaReconciler(
                    reconciliation,
                    kafkaAssembly,
                    nodePools,
                    kafkaCluster,
                    clusterCa,
                    clientsCa,
                    config,
                    supplier,
                    pfa,
                    vertx,
                    scalingDownBlockedNodes
            );
        }

        /**
         * Provider method for Kafka reconciler. Overriding this method can be used to get mocked reconciler. This
         * method has to first collect some information about the current Kafka cluster such as current storage
         * configuration or current number of replicas.
         *
         * @return  Future with Kafka reconciler
         */
        Future<KafkaReconciler> kafkaReconciler()   {
            Labels kafkaSelectorLabels = Labels.EMPTY
                    .withStrimziKind(reconciliation.kind())
                    .withStrimziCluster(reconciliation.name())
                    .withStrimziName(KafkaResources.kafkaComponentName(reconciliation.name()));

            return VertxUtil.toFuture(strimziPodSetOperator.listAsync(namespace, kafkaSelectorLabels))
                    .compose(podSets -> {
                        Map<String, Storage> oldStorage = new HashMap<>();

                        if (podSets != null) {
                            // One or more PodSets exist => we go on and use them
                            for (StrimziPodSet podSet : podSets) {
                                oldStorage.put(podSet.getMetadata().getName(), getOldStorage(podSet));
                            }
                        }

                        KafkaClusterCreator kafkaClusterCreator =
                                new KafkaClusterCreator(reconciliation, config, supplier);
                        return VertxUtil.toFuture(kafkaClusterCreator
                                .prepareKafkaCluster(kafkaAssembly, nodePools, oldStorage, versionChange, kafkaStatus, true, securityContext))
                                .compose(kafkaCluster -> {
                                    // We store this for use with Cruise Control later. As these configurations might
                                    // not be exactly the same as in the original custom resource (for example because
                                    // of un-allowed storage changes being reverted) they are passed this way from the
                                    // KafkaCluster object and not from the custom resource.
                                    kafkaBrokerNodes = kafkaCluster.brokerNodes();
                                    kafkaBrokerStorage = kafkaCluster.getStorageByPoolName();
                                    kafkaBrokerResources = kafkaCluster.getBrokerResourceRequirementsByPoolName();
                                    scalingDownBlockedNodes = kafkaClusterCreator.scalingDownBlockedNodes();

                                    return Future.succeededFuture(kafkaReconciler(kafkaCluster));
                                });
                    });
        }

        /**
         * Run the reconciliation pipeline for Kafka
         *
         * @param clock The clock for supplying the reconciler with the time instant of each reconciliation cycle.
         *              That time is used for checking maintenance windows
         *
         * @return      Future with Reconciliation State
         */
        Future<ReconciliationState> reconcileKafka(Clock clock)    {
            return kafkaReconciler()
                    .compose(reconciler -> reconciler.reconcile(kafkaStatus, clock))
                    .map(this);
        }

        /**
         * Provider method for Kafka Exporter reconciler. Overriding this method can be used to get mocked reconciler.
         *
         * @return  Kafka Exporter reconciler
         */
        KafkaExporterReconciler kafkaExporterReconciler()   {
            return new KafkaExporterReconciler(
                    reconciliation,
                    config,
                    supplier,
                    kafkaAssembly,
                    versions,
                    clusterCa,
                    securityContext);
        }

        /**
         * Run the reconciliation pipeline for the Kafka Exporter
         *
         * @param clock The clock for supplying the reconciler with the time instant of each reconciliation cycle.
         *              That time is used for checking maintenance windows
         *
         * @return      Future with Reconciliation State
         */
        Future<ReconciliationState> reconcileKafkaExporter(Clock clock)    {
            return VertxUtil.toFuture(kafkaExporterReconciler()
                    .reconcile(imagePullPolicy, imagePullSecrets, clock))
                    .map(this);
        }

        /**
         * Provider method for Extra Metrics reconciler. Overriding this method can be used to get mocked reconciler.
         *
         * @return  Extra Metrics reconciler
         */
        ExtraMetricsReconciler extraMetricsReconciler()   {
            return new ExtraMetricsReconciler(
                    reconciliation,
                    config,
                    supplier,
                    kafkaAssembly,
                    versions,
                    clusterCa,
                    securityContext);
        }

        /**
         * Run the reconciliation pipeline for Extra Metrics
         *
         * @param clock The clock for supplying the reconciler with the time instant of each reconciliation cycle.
         *              That time is used for checking maintenance windows
         *
         * @return      Future with Reconciliation State
         */
        Future<ReconciliationState> reconcileExtraMetrics(Clock clock)    {
            return VertxUtil.toFuture(extraMetricsReconciler()
                    .reconcile(pfa.isOpenshift(), imagePullPolicy, imagePullSecrets, clock))
                    .map(this);
        }

        /**
         * Provider method for Cruise Control reconciler. Overriding this method can be used to get mocked reconciler.
         *
         * @return  Cruise Control reconciler
         */
        CruiseControlReconciler cruiseControlReconciler()   {
            return new CruiseControlReconciler(
                    reconciliation,
                    config,
                    supplier,
                    passwordGenerator,
                    kafkaAssembly,
                    versions,
                    kafkaBrokerNodes,
                    kafkaBrokerStorage,
                    kafkaBrokerResources,
                    clusterCa,
                    securityContext);
        }

        /**
         * Run the reconciliation pipeline for the Cruise Control
         *
         * @param clock The clock for supplying the reconciler with the time instant of each reconciliation cycle.
         *              That time is used for checking maintenance windows
         *
         * @return      Future with Reconciliation State
         */
        Future<ReconciliationState> reconcileCruiseControl(Clock clock)    {
            return VertxUtil.toFuture(cruiseControlReconciler()
                            .reconcile(imagePullPolicy, imagePullSecrets, clock))
                    .map(this);
        }

        /**
         * Provider method for Entity Operator reconciler. Overriding this method can be used to get mocked reconciler.
         *
         * @return  Entity Operator reconciler
         */
        EntityOperatorReconciler entityOperatorReconciler()   {
            return new EntityOperatorReconciler(
                    reconciliation,
                    config,
                    supplier,
                    kafkaAssembly,
                    clusterCa,
                    securityContext);
        }

        /**
         * Provider method for the Kafka auto-rebalancing reconciler. Overriding this method can be used to get mocked reconciler.
         *
         * @return Kafka auto-rebalancing reconciler
         */
        KafkaAutoRebalancingReconciler kafkaAutoRebalancingReconciler() {
            return new KafkaAutoRebalancingReconciler(reconciliation, kafkaAssembly, supplier, scalingDownBlockedNodes, metrics);
        }

        /**
         * Based on the autorebalance being enabled or not within Cruise Control configuration:
         * - run the reconciliation pipeline for Kafka auto-rebalancing ...
         * - ... create the auto-rebalance status on Idle if the cluster is still in the creation phase (no auto-rebalancing to run yet) or ...
         * - ... reset to null the auto-rebalance status because the auto-rebalance was disabled
         *
         * @return  Future with Reconciliation State
         */
        Future<ReconciliationState> reconcileKafkaAutoRebalancing() {
            if (isAutoRebalancingEnabled(kafkaAssembly)) {
                return VertxUtil.toFuture(kafkaAutoRebalancingReconciler()
                        .reconcile(kafkaStatus))
                        .map(this);
            } else {
                LOGGER.debugCr(reconciliation, "Cruise Control or inner autorebalance field not defined in the Kafka custom resource, no auto-rebalancing to reconcile");
                // enforce no auto-rebalance status, if we are disabling Cruise Control and/or auto-rebalance from its configuration
                kafkaStatus.setAutoRebalance(null);
                return Future.succeededFuture(this);
            }
        }

        /**
         * Run the reconciliation pipeline for the Entity Operator
         *
         * @param clock The clock for supplying the reconciler with the time instant of each reconciliation cycle.
         *              That time is used for checking maintenance windows
         *
         * @return      Future with Reconciliation State
         */
        Future<ReconciliationState> reconcileEntityOperator(Clock clock)    {
            return VertxUtil.toFuture(entityOperatorReconciler()
                            .reconcile(imagePullPolicy, imagePullSecrets, clock))
                    .map(this);
        }
    }

    @Override
    protected KafkaStatus createStatus(Kafka kafka) {
        KafkaStatus status = new KafkaStatus();

        // We copy the cluster ID if set
        if (kafka.getStatus() != null && kafka.getStatus().getClusterId() != null)  {
            status.setClusterId(kafka.getStatus().getClusterId());
        }

        // We copy the cluster security if set
        if (kafka.getStatus() != null && kafka.getStatus().getClusterSecurity() != null)  {
            status.setClusterSecurity(kafka.getStatus().getClusterSecurity());
        }

        return status;
    }

    /**
     * Deletes the ClusterRoleBinding which as a cluster-scoped resource cannot be deleted by the ownerReference
     *
     * @param reconciliation    The Reconciliation identification
     * @return                  Future indicating the result of the deletion
     */
    @Override
    protected Future<Boolean> delete(Reconciliation reconciliation) {
        return Future.join(
                        VertxUtil.toFuture(ReconcilerUtils.withIgnoreRbacError(reconciliation, clusterRoleBindingOperations.reconcile(reconciliation, KafkaResources.initContainerClusterRoleBindingName(reconciliation.name(), reconciliation.namespace()), null), null)),
                        VertxUtil.toFuture(ClusterOperatorGatekeeperPluginInvoker.kafkaDeletion(new GatekeeperKafkaDeletionContextImpl(), reconciliation.namespace(), reconciliation.name())))
                .map(Boolean.FALSE); // Return FALSE since other resources are still deleted by garbage collection
    }

    /**
     * Remove the metrics specific to the kind implementing it.
     *
     * @param desiredNames  Set of resources which should be reconciled
     * @param namespace     The namespace to reconcile, or {@code *} to reconcile across all namespaces.
     */
    @Override
    public void removeMetrics(Set<NamespaceAndName> desiredNames, String namespace) {
        if (ConfigParameter.ANY_NAMESPACE.equals(namespace)) {
            metrics.removeMetricsForCertificates(key ->
                    // When watching all namespaces, we remove all metrics that do not belong to existing clusters
                    !desiredNames.contains(new NamespaceAndName(key.getNamespace(), key.getClusterName())));
        } else {
            metrics.removeMetricsForCertificates(key ->
                    // When watching only one namespace, we remove all metrics that belong to our namespace but not to an existing cluster
                    // We ignore the metrics from other namespaces
                    namespace.equals(key.getNamespace()) && !desiredNames.contains(new NamespaceAndName(key.getNamespace(), key.getClusterName())));
        }
    }

    /**
     * Create Kubernetes watch for KafkaNodePool resources.
     *
     * @param namespace     Namespace where to watch for the resources
     *
     * @return  A future which completes when the watcher has been created
     */
    public Future<ReconnectingWatcher<KafkaNodePool>> createNodePoolWatch(String namespace) {
        return VertxUtil.async(vertx, () -> new ReconnectingWatcher<>(nodePoolOperator, KafkaNodePool.RESOURCE_KIND, namespace, null, this::nodePoolEventHandler));
    }

    /**
     * Event handler called when the KafkaNodePool watch receives an event.
     *
     * @param action    An Action describing the type of the event
     * @param resource  The resource for which the event was triggered
     */
    /* test */ void nodePoolEventHandler(Watcher.Action action, KafkaNodePool resource) {
        String name = resource.getMetadata().getName();
        String namespace = resource.getMetadata().getNamespace();

        switch (action) {
            case ADDED, DELETED, MODIFIED -> maybeEnqueueReconciliation(action, resource);
            case ERROR -> {
                LOGGER.errorCr(new Reconciliation("watch", resource.getKind(), namespace, name), "Error action: {} {} in namespace {} ", resource.getKind(), namespace, name);
                reconcileAll("watch error", namespace, ignored -> {
                });
            }
            default -> {
                LOGGER.errorCr(new Reconciliation("watch", resource.getKind(), namespace, name), "Unknown action: {} in namespace {}", resource.getKind(), namespace, name);
                reconcileAll("watch unknown", namespace, ignored -> {
                });
            }
        }
    }

    /**
     * Checks the KafkaNodePool resource and decides if a reconciliation should be triggered. This decision is based on
     * whether there is a matching Kafka resource, if it matches the selector etc.
     *
     * @param action    Action describing the event
     * @param resource  KafkaNodePool resource to which the event happened
     */
    private void maybeEnqueueReconciliation(Watcher.Action action, KafkaNodePool resource) {
        if (resource.getMetadata().getLabels() != null
                && resource.getMetadata().getLabels().get(Labels.STRIMZI_CLUSTER_LABEL) != null)    {
            String kafkaName = resource.getMetadata().getLabels().get(Labels.STRIMZI_CLUSTER_LABEL);
            Kafka kafka = kafkaOperator.get(resource.getMetadata().getNamespace(), kafkaName);

            if (kafka != null
                    && ReconcilerUtils.matchesSelector(selector(), kafka)) {
                Reconciliation reconciliation = new Reconciliation("watch", kind(), kafka.getMetadata().getNamespace(), kafkaName);
                LOGGER.infoCr(reconciliation, "{} {} in namespace {} was {}", resource.getKind(), resource.getMetadata().getName(), resource.getMetadata().getNamespace(), action);
                enqueueReconciliation(reconciliation);
            } else if (kafka == null) {
                LOGGER.warnOp("{} {} in namespace {} was {}, but the Kafka cluster {} to which it belongs does not exist", resource.getKind(), resource.getMetadata().getName(), resource.getMetadata().getNamespace(), action, kafkaName);
            } else {
                LOGGER.debugOp("{} {} in namespace {} was {}, but the Kafka cluster {} to which it belongs is not managed by this operator instance", resource.getKind(), resource.getMetadata().getName(), resource.getMetadata().getNamespace(), action, kafkaName);
            }
        } else {
            LOGGER.warnOp("{} {} in namespace {} was {}, but does not contain {} label", resource.getKind(), resource.getMetadata().getName(), resource.getMetadata().getNamespace(), action, Labels.STRIMZI_CLUSTER_LABEL);
        }
    }

    /**
     * Utility method for enqueueing reconciliation from he KafkaNodePool event handler. A separate method is used to allow testing of the enqueue handler.
     *
     * @param reconciliation    Reconciliation marker
     */
    /* test */ void enqueueReconciliation(Reconciliation reconciliation) {
        reconcile(reconciliation);
    }
}
