/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.LocalObjectReference;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaResources;
import io.strimzi.api.kafka.model.kafka.Storage;
import io.strimzi.api.kafka.model.kafka.cruisecontrol.CruiseControlResources;
import io.strimzi.operator.cluster.ClusterOperatorConfig;
import io.strimzi.operator.cluster.model.CertSecretUtils;
import io.strimzi.operator.cluster.model.CruiseControl;
import io.strimzi.operator.cluster.model.ImagePullPolicy;
import io.strimzi.operator.cluster.model.KafkaVersion;
import io.strimzi.operator.cluster.model.NodeRef;
import io.strimzi.operator.cluster.model.clustersecurity.kafka.KafkaClusterSecurityContext;
import io.strimzi.operator.cluster.operator.resource.ResourceOperatorSupplier;
import io.strimzi.operator.cluster.operator.resource.kubernetes.ConfigMapOperator;
import io.strimzi.operator.cluster.operator.resource.kubernetes.DeploymentOperator;
import io.strimzi.operator.cluster.operator.resource.kubernetes.NetworkPolicyOperator;
import io.strimzi.operator.cluster.operator.resource.kubernetes.PodDisruptionBudgetOperator;
import io.strimzi.operator.cluster.operator.resource.kubernetes.ServiceAccountOperator;
import io.strimzi.operator.cluster.operator.resource.kubernetes.ServiceOperator;
import io.strimzi.operator.common.Annotations;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.Util;
import io.strimzi.operator.common.ca.Ca;
import io.strimzi.operator.common.model.Labels;
import io.strimzi.operator.common.model.PasswordGenerator;
import io.strimzi.operator.common.operator.resource.kubernetes.SecretOperator;

import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Class used for reconciliation of Cruise Control. This class contains both the steps of the Cruise Control
 * reconciliation pipeline and is also used to store the state between them.
 */
public class CruiseControlReconciler {
    private final Reconciliation reconciliation;
    private final CruiseControl cruiseControl;
    private final Ca clusterCa;
    private final List<String> maintenanceWindows;
    private final long operationTimeoutMs;
    private final String operatorNamespace;
    private final Labels operatorNamespaceLabels;
    private final boolean isNetworkPolicyGeneration;
    private final boolean isTopicOperatorEnabled;

    private final DeploymentOperator deploymentOperator;
    private final SecretOperator secretOperator;
    private final ServiceAccountOperator serviceAccountOperator;
    private final ServiceOperator serviceOperator;
    private final NetworkPolicyOperator networkPolicyOperator;
    private final ConfigMapOperator configMapOperator;
    private final PasswordGenerator passwordGenerator;
    private final boolean isPodDisruptionBudgetGeneration;
    private final PodDisruptionBudgetOperator podDisruptionBudgetOperator;


    private String certificateHash = "";
    private String serverConfigurationHash = "";
    private String capacityConfigurationHash = "";
    private String apiSecretHash = "";
    
    /**
     * Constructs the Cruise Control reconciler
     *
     * @param reconciliation            Reconciliation marker
     * @param config                    Cluster Operator Configuration
     * @param supplier                  Supplier with Kubernetes Resource Operators
     * @param passwordGenerator         The password generator for API users
     * @param kafkaAssembly             The Kafka custom resource
     * @param versions                  The supported Kafka versions
     * @param kafkaBrokerNodes          List of the broker nodes which are part of the Kafka cluster
     * @param kafkaBrokerStorage        A map with storage configuration used by the Kafka cluster and its broker pools
     * @param kafkaBrokerResources      A map with resource configuration used by the Kafka cluster and its broker pools
     * @param clusterCa                 The Cluster CA instance
     * @param securityContext           Kafka cluster security context
     */
    @SuppressWarnings({"checkstyle:ParameterNumber"})
    public CruiseControlReconciler(
            Reconciliation reconciliation,
            ClusterOperatorConfig config,
            ResourceOperatorSupplier supplier,
            PasswordGenerator passwordGenerator,
            Kafka kafkaAssembly,
            KafkaVersion.Lookup versions,
            Set<NodeRef> kafkaBrokerNodes,
            Map<String, Storage> kafkaBrokerStorage,
            Map<String, ResourceRequirements> kafkaBrokerResources,
            Ca clusterCa,
            KafkaClusterSecurityContext securityContext) {
        this.reconciliation = reconciliation;
        this.cruiseControl = CruiseControl.fromCrd(reconciliation, kafkaAssembly, versions, kafkaBrokerNodes, kafkaBrokerStorage, 
            kafkaBrokerResources, supplier.sharedEnvironmentProvider, securityContext);
        this.clusterCa = clusterCa;
        this.maintenanceWindows = kafkaAssembly.getSpec().getMaintenanceTimeWindows();
        this.operationTimeoutMs = config.getOperationTimeoutMs();
        this.operatorNamespace = config.getOperatorNamespace();
        this.operatorNamespaceLabels = config.getOperatorNamespaceLabels();
        this.isNetworkPolicyGeneration = config.isNetworkPolicyGeneration();
        this.passwordGenerator = passwordGenerator;
        this.isTopicOperatorEnabled = kafkaAssembly.getSpec().getEntityOperator() != null 
            && kafkaAssembly.getSpec().getEntityOperator().getTopicOperator() != null;
        this.deploymentOperator = supplier.deploymentOperations;
        this.secretOperator = supplier.secretOperations;
        this.serviceAccountOperator = supplier.serviceAccountOperations;
        this.serviceOperator = supplier.serviceOperations;
        this.networkPolicyOperator = supplier.networkPolicyOperator;
        this.configMapOperator = supplier.configMapOperations;
        this.isPodDisruptionBudgetGeneration = config.isPodDisruptionBudgetGeneration();
        this.podDisruptionBudgetOperator = supplier.podDisruptionBudgetOperator;
    }

    /**
     * The main reconciliation method which triggers the whole reconciliation pipeline. This is the method which is
     * expected to be called from the outside to trigger the reconciliation.
     *
     * @param imagePullPolicy   Image pull policy
     * @param imagePullSecrets  List of Image pull secrets
     * @param clock             The clock for supplying the reconciler with the time instant of each reconciliation cycle.
     *                          That time is used for checking maintenance windows
     *
     * @return                  CompletionStage which completes when the reconciliation completes
     */
    public CompletionStage<Void> reconcile(ImagePullPolicy imagePullPolicy, List<LocalObjectReference> imagePullSecrets, Clock clock)    {
        return networkPolicy()
                .thenCompose(i -> serviceAccount())
                .thenCompose(i -> configMap())
                .thenCompose(i -> certificatesSecret(clock))
                .thenCompose(i -> topicOperatorCruiseControlApiSecret())
                .thenCompose(i -> apiSecret())
                .thenCompose(i -> service())
                .thenCompose(i -> podDisruptionBudget())
                .thenCompose(i -> deployment(imagePullPolicy, imagePullSecrets))
                .thenCompose(i -> waitForDeploymentReadiness());
    }

    /**
     * Manages the Cruise Control Network Policies.
     *
     * @return  CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> networkPolicy() {
        if (isNetworkPolicyGeneration) {
            return networkPolicyOperator
                    .reconcile(
                            reconciliation,
                            reconciliation.namespace(),
                            CruiseControlResources.networkPolicyName(reconciliation.name()),
                            cruiseControl != null ? cruiseControl.generateNetworkPolicy(
                                operatorNamespace, operatorNamespaceLabels, isTopicOperatorEnabled) : null
                    ).thenApply(i -> null);
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Manages the Cruise Control Service Account.
     *
     * @return  CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> serviceAccount() {
        return serviceAccountOperator
                .reconcile(
                        reconciliation,
                        reconciliation.namespace(),
                        CruiseControlResources.serviceAccountName(reconciliation.name()),
                        cruiseControl != null ? cruiseControl.generateServiceAccount() : null
                ).thenApply(i -> null);
    }
    /**
     * Manages the Cruise Control Pod Disruption Budget
     *
     * @return  CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> podDisruptionBudget() {
        if (isPodDisruptionBudgetGeneration) {
            return podDisruptionBudgetOperator
                    .reconcile(
                            reconciliation,
                            reconciliation.namespace(),
                            CruiseControlResources.componentName(reconciliation.name()),
                            cruiseControl != null ? cruiseControl.generatePodDisruptionBudget() : null
                    ).thenApply(i -> null);
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }
    /**
     * Manages the Cruise Control ConfigMap which contains the following:
     * (1) Cruise Control server configuration
     * (2) Cruise Control broker capacity configuration
     * (3) Cruise Control server logging and metrics configuration
     *
     * @return CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> configMap() {
        if (cruiseControl != null) {
            return MetricsAndLoggingUtils.metricsAndLogging(reconciliation, configMapOperator, cruiseControl.logging(), cruiseControl.metrics())
                    .thenCompose(metricsAndLogging -> {
                        ConfigMap configMap = cruiseControl.generateConfigMap(metricsAndLogging);

                        this.serverConfigurationHash = Util.hashStub(configMap.getData().get(CruiseControl.SERVER_CONFIG_FILENAME));
                        this.capacityConfigurationHash = Util.hashStub(configMap.getData().get(CruiseControl.CAPACITY_CONFIG_FILENAME));

                        return configMapOperator
                                .reconcile(
                                        reconciliation,
                                        reconciliation.namespace(),
                                        CruiseControlResources.configMapName(reconciliation.name()),
                                        configMap
                                ).thenApply(i -> null);
                    });
        } else {
            return configMapOperator.reconcile(reconciliation, reconciliation.namespace(), CruiseControlResources.configMapName(reconciliation.name()), null)
                    .thenApply(i -> null);
        }
    }

    /**
     * Manages the Cruise Control certificates Secret.
     *
     * @param clock The clock for supplying the reconciler with the time instant of each reconciliation cycle.
     *              That time is used for checking maintenance windows
     *
     * @return      CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> certificatesSecret(Clock clock) {
        if (cruiseControl != null) {
            return secretOperator.getAsync(reconciliation.namespace(), CruiseControlResources.secretName(reconciliation.name()))
                    .thenCompose(oldSecret -> cruiseControl.generateCertificatesSecret(clusterCa, oldSecret, Util.isMaintenanceTimeWindowsSatisfied(reconciliation, maintenanceWindows, clock.instant())))
                    .thenCompose(newSecret ->
                            secretOperator.reconcile(reconciliation, reconciliation.namespace(), CruiseControlResources.secretName(reconciliation.name()), newSecret)
                                    .thenApply(i -> {
                                        certificateHash = CertSecretUtils.getCertificateShortThumbprint(newSecret, Ca.SecretEntry.CRT.asKey(CruiseControl.COMPONENT_TYPE));
                                        return null;
                                    })
                    );
        } else {
            return CompletableFuture.allOf(
                    clusterCa.deleteAllCertResourcesForEntity(CruiseControlResources.secretName(reconciliation.name())).toCompletableFuture(),
                    secretOperator.reconcile(reconciliation, reconciliation.namespace(), CruiseControlResources.secretName(reconciliation.name()), null).toCompletableFuture()
            ).thenApply(i -> null);
        }
    }

    /**
     * Manages the Topic Operator Cruise Control API Secret.
     * This secret contains credentials for the Topic Operator to access Cruise Control's REST API.
     * It is generated here so that the secret exists before Cruise Control reads it in {@link #apiSecret()}.
     * The Secret is needed only when the Cruise Control API authentication is enabled. Otherwise, it is deleted.
     *
     * @return  CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> topicOperatorCruiseControlApiSecret() {
        String toApiSecretName = KafkaResources.entityTopicOperatorCcApiSecretName(reconciliation.name());
        if (isTopicOperatorEnabled && cruiseControl != null && cruiseControl.isApiAuthEnabled()) {
            return secretOperator.getAsync(reconciliation.namespace(), toApiSecretName)
                    .thenCompose(oldSecret -> {
                        Secret newSecret = cruiseControl.apiCredentials().generateTopicOperatorApiSecret(oldSecret);
                        return secretOperator.reconcile(reconciliation, reconciliation.namespace(), toApiSecretName, newSecret)
                                .thenApply(i -> null);
                    });
        } else {
            return secretOperator.reconcile(reconciliation, reconciliation.namespace(), toApiSecretName, null)
                    .thenApply(i -> null);
        }
    }

    /**
     * Generates a new centralized Cruise Control API secret containing an authentication file comprising of all
     * REST API credentials, it is generated using the following API secrets:
     *
     *  (1) Previous Cruise Control API secret
     *      The centralized API secret contains passwords for the healthcheck and rebalance operator users as well
     *      the authentication file comprising all REST API credentials.
     *
     *  (2) User-managed API secret
     *      The user-managed API secret contains a custom authentication file and can specify any number of API users.
     *
     *  (3) Topic Operator-managed API secret
     *      The Topic Operator-managed API secret contains a username and password for the Topic Operator user, which
     *      has ADMIN role by default.
     *
     * If there are any changes to the API user content in any of the secrets, the centralized Cruise Control secret is
     * updated with the new changes. Otherwise the content in the centralized Cruise Control secret remains the same.
     *
     * Strimzi maintains a hash of the centralized Cruise Control API secret content to detect changes that require a pod restart.
     *
     * The API secret is needed only when the Cruise Control API authentication is enabled. Otherwise, it is deleted.
     *
     * @return CompletionStage which completes when the reconciliation is done.
     */
    protected CompletionStage<Void> apiSecret() {
        if (cruiseControl != null && cruiseControl.isApiAuthEnabled()) {
            CompletableFuture<Secret> ccApiSecretFuture = secretOperator.getAsync(reconciliation.namespace(), CruiseControlResources.apiSecretName(reconciliation.name())).toCompletableFuture();
            CompletableFuture<Secret> userManagedApiSecretFuture = cruiseControl.apiCredentials().getUserManagedApiSecretName() != null
                    ? secretOperator.getAsync(reconciliation.namespace(), cruiseControl.apiCredentials().getUserManagedApiSecretName()).toCompletableFuture()
                    : CompletableFuture.completedFuture(null);
            CompletableFuture<Secret> topicOperatorManagedApiSecretFuture = isTopicOperatorEnabled
                    ? secretOperator.getAsync(reconciliation.namespace(), KafkaResources.entityTopicOperatorCcApiSecretName(reconciliation.name())).toCompletableFuture()
                    : CompletableFuture.completedFuture(null);
            return CompletableFuture.allOf(ccApiSecretFuture, userManagedApiSecretFuture, topicOperatorManagedApiSecretFuture)
                .thenCompose(
                    v -> {
                        Secret oldCcApiSecret = ccApiSecretFuture.join();
                        Secret userManagedApiSecret = userManagedApiSecretFuture.join();
                        Secret topicOperatorManagedApiSecret = topicOperatorManagedApiSecretFuture.join();

                        Secret newCcApiUsersSecret = cruiseControl.apiCredentials().generateApiSecret(passwordGenerator,
                                oldCcApiSecret, userManagedApiSecret, topicOperatorManagedApiSecret);

                        this.apiSecretHash = ReconcilerUtils.hashSecretContent(newCcApiUsersSecret);
                        return secretOperator.reconcile(reconciliation, reconciliation.namespace(), CruiseControlResources.apiSecretName(reconciliation.name()), newCcApiUsersSecret)
                            .thenApply(i -> null);
                    }
                );
        } else {
            return secretOperator.reconcile(reconciliation, reconciliation.namespace(), CruiseControlResources.apiSecretName(reconciliation.name()), null)
                    .thenApply(i -> null);
        }
    }

    /**
     * Manages the Cruise Control Service.
     *
     * @return  CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> service() {
        return serviceOperator
                .reconcile(
                        reconciliation,
                        reconciliation.namespace(),
                        CruiseControlResources.serviceName(reconciliation.name()),
                        cruiseControl != null ? cruiseControl.generateService() : null
                ).thenApply(i -> null);
    }

    /**
     * Manages the Cruise Control Deployment.
     *
     * @return  CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> deployment(ImagePullPolicy imagePullPolicy, List<LocalObjectReference> imagePullSecrets) {
        if (cruiseControl != null) {
            Map<String, String> podAnnotations = new LinkedHashMap<>();
            podAnnotations.put(Ca.ANNO_STRIMZI_IO_CLUSTER_CA_CERT_GENERATION, String.valueOf(clusterCa.caCertGeneration()));
            podAnnotations.put(Ca.ANNO_STRIMZI_IO_CLUSTER_CA_KEY_GENERATION, String.valueOf(clusterCa.caKeyGeneration()));
            podAnnotations.put(Annotations.ANNO_STRIMZI_IO_CONFIGURATION_HASH, serverConfigurationHash);
            podAnnotations.put(CruiseControl.ANNO_STRIMZI_CAPACITY_CONFIGURATION_HASH, capacityConfigurationHash);
            podAnnotations.put(Annotations.ANNO_STRIMZI_AUTH_HASH, apiSecretHash);
            podAnnotations.put(Annotations.ANNO_STRIMZI_SERVER_CERT_HASH, certificateHash);
            
            Deployment deployment = cruiseControl.generateDeployment(podAnnotations, imagePullPolicy, imagePullSecrets);

            return deploymentOperator
                    .reconcile(reconciliation, reconciliation.namespace(), CruiseControlResources.componentName(reconciliation.name()), deployment)
                    .thenApply(i -> null);
        } else {
            return deploymentOperator.reconcile(reconciliation, reconciliation.namespace(), CruiseControlResources.componentName(reconciliation.name()), null)
                    .thenApply(i -> null);
        }
    }

    /**
     * Waits for the Cruise Control deployment to finish any rolling and get ready.
     *
     * @return  CompletionStage which completes when the reconciliation is done
     */
    protected CompletionStage<Void> waitForDeploymentReadiness() {
        if (cruiseControl != null) {
            return deploymentOperator.waitForObserved(reconciliation, reconciliation.namespace(), CruiseControlResources.componentName(reconciliation.name()), 1_000, operationTimeoutMs)
                    .thenCompose(i -> deploymentOperator.readiness(reconciliation, reconciliation.namespace(), CruiseControlResources.componentName(reconciliation.name()), 1_000, operationTimeoutMs));
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }
}
