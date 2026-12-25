/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.model;

import io.fabric8.kubernetes.api.model.VolumeMount;
import io.strimzi.api.kafka.model.common.CertAndKeySecretSource;
import io.strimzi.api.kafka.model.common.EnvironmentVariableRack;
import io.strimzi.api.kafka.model.common.Rack;
import io.strimzi.api.kafka.model.common.TopologyLabelRack;
import io.strimzi.api.kafka.model.kafka.KafkaAuthorization;
import io.strimzi.api.kafka.model.kafka.KafkaAuthorizationCustom;
import io.strimzi.api.kafka.model.kafka.KafkaAuthorizationSimple;
import io.strimzi.api.kafka.model.kafka.KafkaResources;
import io.strimzi.api.kafka.model.kafka.cruisecontrol.CruiseControlResources;
import io.strimzi.api.kafka.model.kafka.exporter.KafkaExporterResources;
import io.strimzi.api.kafka.model.kafka.extrametrics.ExtraMetricsResources;
import io.strimzi.api.kafka.model.kafka.listener.GenericKafkaListener;
import io.strimzi.api.kafka.model.kafka.listener.GenericKafkaListenerConfiguration;
import io.strimzi.api.kafka.model.kafka.listener.KafkaListenerAuthentication;
import io.strimzi.api.kafka.model.kafka.listener.KafkaListenerAuthenticationCustom;
import io.strimzi.api.kafka.model.kafka.listener.KafkaListenerAuthenticationScramSha512;
import io.strimzi.api.kafka.model.kafka.listener.KafkaListenerAuthenticationTls;
import io.strimzi.api.kafka.model.kafka.quotas.QuotasPlugin;
import io.strimzi.api.kafka.model.kafka.quotas.QuotasPluginKafka;
import io.strimzi.api.kafka.model.kafka.quotas.QuotasPluginStrimzi;
import io.strimzi.api.kafka.model.kafka.tieredstorage.RemoteStorageManager;
import io.strimzi.api.kafka.model.kafka.tieredstorage.TieredStorage;
import io.strimzi.api.kafka.model.kafka.tieredstorage.TieredStorageCustom;
import io.strimzi.operator.cluster.model.clustersecurity.kafka.KafkaClusterSecurityContext;
import io.strimzi.operator.cluster.model.clustersecurity.kafka.MtlsAuthenticationConfiguration;
import io.strimzi.operator.cluster.model.clustersecurity.kafka.ServiceAccountAuthenticationConfiguration;
import io.strimzi.operator.cluster.model.cruisecontrol.CruiseControlMetricsReporter;
import io.strimzi.operator.cluster.model.metrics.MetricsModel;
import io.strimzi.operator.cluster.model.metrics.StrimziMetricsReporterConfig;
import io.strimzi.operator.cluster.model.metrics.StrimziMetricsReporterModel;
import io.strimzi.operator.common.InvalidConfigurationException;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.model.JaasConfigWriter;
import io.strimzi.operator.common.model.OrderedProperties;
import io.strimzi.operator.common.model.PropertiesWriter;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlConfigurationParameters;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * This class is used to generate the broker configuration template. The template is later passed using a config map to
 * the broker pods. The scripts in the container images will fill in the variables in the template and use the
 * configuration file. This class is using the builder pattern to make it easy to test the different parts etc. To
 * generate the configuration file, it is using the PropertiesWriter.
 */
public class KafkaBrokerConfigurationBuilder {
    private final static String CONTROL_PLANE_LISTENER_NAME = "CONTROLPLANE-" + KafkaCluster.CONTROLPLANE_PORT;
    private final static String REPLICATION_LISTENER_NAME = "REPLICATION-" + KafkaCluster.REPLICATION_PORT;
    // the secrets file template: <namespace>/<secret_name>:<secret_key>
    private static final String PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER = "${strimzisecrets:%s/%s:%s}";

    // Role-specific default Strimzi Metrics Reporter allow lists, composed per node from the parts below so each node
    // only exposes the metrics relevant to it. If modifying these, keep the example dashboards compatible.
    private static final List<String> COMMON_DEFAULT_METRICS_ALLOW_LIST = List.of(
            "kafka_network_requestmetrics.*",
            "kafka_network_socketserver_networkprocessoravgidlepercent",
            "kafka_server_app_info.*",
            "kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent",
            "kafka_server_kafkaserver_clusterid",
            "kafka_server_kafkaserver_linux.*",
            "kafka_server_request_queue_size",
            "kafka_server_socket_server.*"
    );
    private static final List<String> BROKER_ONLY_DEFAULT_METRICS_ALLOW_LIST = List.of(
            "kafka_cluster_partition.*",
            "kafka_log_log_size",
            "kafka_server_brokertopicmetrics.*",
            "kafka_server_kafkaserver_brokerstate",
            "kafka_server_replicamanager.*"
    );
    private static final List<String> CONTROLLER_ONLY_DEFAULT_METRICS_ALLOW_LIST = List.of(
            "kafka_controller_kafkacontroller.*",
            "kafka_controller_controllerstats_uncleanleaderelectionspersec",
            "kafka_server_raft.*"
    );

    private final PropertiesWriter writer = new PropertiesWriter();
    private final Reconciliation reconciliation;
    private final NodeRef node;
    private final KafkaClusterSecurityContext securityContext;
    private final KafkaClusterDeployedComponents deployedComponents;

    /**
     * Broker configuration template constructor
     *
     * @param reconciliation        The reconciliation
     * @param node                  NodeRef instance
     * @param securityContext       The Kafka cluster security context
     * @param deployedComponents    Information about which optional components (Topic and User Operators, Kafka
     *                              Exporter, Cruise Control) are deployed and need access to the Kafka cluster
     */
    public KafkaBrokerConfigurationBuilder(Reconciliation reconciliation, NodeRef node, KafkaClusterSecurityContext securityContext, KafkaClusterDeployedComponents deployedComponents) {
        writer.fileHeader("This file is automatically generated by the Strimzi Cluster Operator", "Any changes to this file will be ignored and overwritten!");
        this.reconciliation = reconciliation;
        this.node = node;
        this.securityContext = securityContext;
        this.deployedComponents = deployedComponents;

        // Render the node/broker ID into the config file
        configureNodeOrBrokerId();
    }

    /**
     * Renders the node ID configurations
     */
    private void configureNodeOrBrokerId()   {
        writer.sectionHeader("Node ID");
        writer.option("node.id", node.nodeId());
        writer.emptyLine();
    }

    /**
     * Configures the Cruise Control metric reporter. It is set only if user enabled the Cruise Control.
     *
     * @param clusterName           Name of the Kafka cluster used to build the bootstrap address
     * @param ccMetricsReporter     Cruise Control Metrics Reporter configuration
     * @param isBroker              Flag indicating if this is broker (or controller)
     *
     * @return Returns the builder instance
     */
    @SuppressWarnings("checkstyle:NoFullyQualifiedClassNames") // False positive, fully qualified class name used in a string
    public KafkaBrokerConfigurationBuilder withCruiseControl(String clusterName, CruiseControlMetricsReporter ccMetricsReporter, boolean isBroker)   {
        if (ccMetricsReporter != null && isBroker) {
            writer.sectionHeader("Cruise Control configuration");
            writer.option(CruiseControlConfigurationParameters.METRICS_TOPIC_NAME.getValue(), ccMetricsReporter.topicName());
            writer.option(CruiseControlConfigurationParameters.METRICS_TOPIC_AUTO_CREATE.getValue(), "true");
            // using the brokers service because the Admin client, in the Cruise Control metrics reporter, is not able to connect
            // to the pods behind the bootstrap one when they are not ready during startup.
            writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_BOOTSTRAP_SERVERS.getValue(), KafkaResources.brokersServiceName(clusterName) + ":9091");

            // Security protocol
            writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_SECURITY_PROTOCOL.getValue(), getSecurityProtocol(securityContext.usesTlsEncryption(), securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration));

            // Encryption
            if (securityContext.usesTlsEncryption()) {
                writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_SSL_ENDPOINT_ID_ALGO.getValue(), "HTTPS");
                writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_SSL_TRUSTSTORE_TYPE.getValue(), "PEM");
                writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_SSL_TRUSTSTORE_CERTIFICATES.getValue(), String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), KafkaResources.trustBundleSecretName(clusterName), "cluster-ca.crt"));
            }

            // Authentication
            if (securityContext.authentication() instanceof MtlsAuthenticationConfiguration)  {
                // mTLS can be used only with TLS encryption. But we check that earlier so do not need to check it again.
                writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_SSL_KEYSTORE_TYPE.getValue(), "PEM");
                writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_SSL_KEYSTORE_CERTIFICATE_CHAIN.getValue(), String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".crt"));
                writer.option(CruiseControlConfigurationParameters.METRICS_REPORTER_SSL_KEYSTORE_KEY.getValue(), String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".key"));
            } else if (securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration)  {
                writer.option("cruise.control.metrics.reporter.sasl.mechanism", "OAUTHBEARER");
                writer.option("cruise.control.metrics.reporter.sasl.login.callback.handler.class", "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler");
                writer.option("cruise.control.metrics.reporter.sasl.jaas.config", new JaasConfigWriter("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule")
                        .option("oauth.access.token.location", "/var/run/secrets/strimzi.io/token")
                        .toString());
            }

            if (ccMetricsReporter.numPartitions() != null) {
                writer.option(CruiseControlConfigurationParameters.METRICS_TOPIC_NUM_PARTITIONS.getValue(), ccMetricsReporter.numPartitions());
            }

            if (ccMetricsReporter.replicationFactor() != null) {
                writer.option(CruiseControlConfigurationParameters.METRICS_TOPIC_REPLICATION_FACTOR.getValue(), ccMetricsReporter.replicationFactor());
            }

            if (ccMetricsReporter.minInSyncReplicas() != null) {
                writer.option(CruiseControlConfigurationParameters.METRICS_TOPIC_MIN_ISR.getValue(), ccMetricsReporter.minInSyncReplicas());
            }

            writer.emptyLine();
        }

        return this;
    }

    /**
     * Configures the Strimzi Metrics Reporter. It is set only if user enables Strimzi Metrics Reporter.
     *
     * @param model Strimzi Metrics Reporter configuration
     *
     * @return Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withStrimziMetricsReporter(MetricsModel model) {
        if (model instanceof StrimziMetricsReporterModel reporterModel) {
            writer.sectionHeader("Strimzi Metrics Reporter configuration");
            writer.option(StrimziMetricsReporterConfig.LISTENER_ENABLE, "true");
            writer.option(StrimziMetricsReporterConfig.LISTENER, "http://:" + MetricsModel.METRICS_PORT);
            writer.option(StrimziMetricsReporterConfig.ALLOW_LIST, reporterModel.getAllowListOrDefault(defaultMetricsAllowList()));
            writer.emptyLine();
        }
        return this;
    }

    /**
     * Returns the role-specific default metrics allow list for this node (both parts for mixed-role nodes).
     */
    private List<String> defaultMetricsAllowList() {
        List<String> allowList = new ArrayList<>(COMMON_DEFAULT_METRICS_ALLOW_LIST);
        if (node.broker()) {
            allowList.addAll(BROKER_ONLY_DEFAULT_METRICS_ALLOW_LIST);
        }
        if (node.controller()) {
            allowList.addAll(CONTROLLER_ONLY_DEFAULT_METRICS_ALLOW_LIST);
        }
        return allowList;
    }

    /**
     * Adds the template for the {@code rack.id}. The rack ID will be set in the container based on the value of the
     * rack.id file (if it exists). This file is generated by the init-container used when rack awareness is enabled.
     *
     * @param rack The Rack Awareness configuration from the Kafka CR
     *
     * @return Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withRackId(Rack rack)   {
        if (node.broker())  {
            if (rack instanceof TopologyLabelRack) {
                writer.sectionHeader("Rack ID (Topology label)");
                writer.option("broker.rack", "${strimzidir:/opt/kafka/init:rack.id}");
                writer.emptyLine();
            } else if (rack instanceof EnvironmentVariableRack environmentVariableRack) {
                writer.sectionHeader("Rack ID (Environment variable)");
                writer.option("broker.rack", "${strimzienv:" + environmentVariableRack.getEnvVarName() + "}");
                writer.emptyLine();
            }
        }

        return this;
    }

    /**
     * Adds the KRaft configuration. This includes the roles of the broker, the controller listener name and the list
     * of all controllers for quorum voting.
     *
     * @param clusterName   Name of the cluster (important for the advertised hostnames)
     * @param namespace     Namespace (important for generating the advertised hostname)
     * @param nodes         Set of node references for configuring the KRaft quorum
     *
     * @return Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withKRaft(String clusterName, String namespace, Set<NodeRef> nodes)   {
        writer.sectionHeader("KRaft configuration");

        String roles = "broker,controller";
        if (node.broker() && !node.controller()) {
            roles = "broker";
        } else if (!node.broker()) {
            roles = "controller";
        }
        writer.option("process.roles", roles);

        writer.option("controller.listener.names", CONTROL_PLANE_LISTENER_NAME);

        // Generates the controllers quorum list
        // The list should be sorted to avoid random changes to the generated configuration file
        List<String> quorum = nodes.stream()
                .filter(NodeRef::controller)
                .sorted(Comparator.comparingInt(NodeRef::nodeId))
                .map(node -> String.format("%s@%s:%s", node.nodeId(), DnsNameGenerator.podDnsNameWithoutClusterDomain(namespace, KafkaResources.brokersServiceName(clusterName), node.podName()), KafkaCluster.CONTROLPLANE_PORT))
                .toList();

        writer.option("controller.quorum.voters", String.join(",", quorum));

        writer.emptyLine();

        return this;
    }

    /**
     * Configures the listeners based on the listeners enabled by the users in the Kafka CR. This method is used to
     * generate the per-broker configuration which uses actual broker IDs and addresses instead of just placeholders.
     *
     * @param clusterName                Name of the cluster (important for the advertised hostnames)
     * @param namespace                  Namespace (important for generating the advertised hostname)
     * @param kafkaListeners             The listeners configuration from the Kafka CR
     * @param advertisedHostnameProvider Lambda method which provides the advertised hostname for given listener and
     *                                   broker. This is used to configure the user-configurable listeners.
     * @param advertisedPortProvider     Lambda method which provides the advertised port for given listener and broker.
     *                                   This is used to configure the user-configurable listeners.
     * @return Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withListeners(
            String clusterName,
            String namespace,
            List<GenericKafkaListener> kafkaListeners,
            Function<String, String> advertisedHostnameProvider,
            Function<String, String> advertisedPortProvider
    )  {
        List<String> listeners = new ArrayList<>();
        List<String> advertisedListeners = new ArrayList<>();
        List<String> securityProtocol = new ArrayList<>();

        ////////////////////
        // Listeners that are on all nodes
        ////////////////////

        // Control plane listener is configured for all nodes. Even brokers need to connect and talk to controllers, so
        // they need to know what is the security protocol and security configuration
        securityProtocol.add(CONTROL_PLANE_LISTENER_NAME + ":" + getSecurityProtocol(securityContext.usesTlsEncryption(), securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration));
        configureControlPlaneListener(clusterName);

        ////////////////////
        // Listeners for nodes with controller role
        ////////////////////

        if (node.controller()) {
            listeners.add(String.format("%s://0.0.0.0:%s", CONTROL_PLANE_LISTENER_NAME, KafkaCluster.CONTROLPLANE_PORT));
            advertisedListeners.add(String.format("%s://%s:%s",
                    CONTROL_PLANE_LISTENER_NAME,
                    // Pod name constructed to be templatable for each individual ordinal
                    DnsNameGenerator.podDnsNameWithoutClusterDomain(namespace, KafkaResources.brokersServiceName(clusterName), node.podName()),
                    KafkaCluster.CONTROLPLANE_PORT
            ));
        }

        ////////////////////
        // Listeners for nodes with broker role
        ////////////////////

        if (node.broker()) {
            // Replication Listener to be configured only on brokers
            securityProtocol.add(REPLICATION_LISTENER_NAME + ":" + getSecurityProtocol(securityContext.usesTlsEncryption(), securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration));
            listeners.add(REPLICATION_LISTENER_NAME + "://0.0.0.0:9091");
            advertisedListeners.add(String.format("%s://%s:9091",
                    REPLICATION_LISTENER_NAME,
                    // Pod name constructed to be templatable for each individual ordinal
                    DnsNameGenerator.podDnsNameWithoutClusterDomain(namespace, KafkaResources.brokersServiceName(clusterName), node.podName())
            ));
            configureReplicationListener(clusterName);

            // User-configured listeners
            for (GenericKafkaListener listener : kafkaListeners) {
                int port = listener.getPort();
                String listenerName = ListenersUtils.identifier(listener).toUpperCase(Locale.ENGLISH);
                String envVarListenerName = ListenersUtils.envVarIdentifier(listener);

                writer.sectionHeader("Listener configuration: " + listenerName);

                listeners.add(listenerName + "://0.0.0.0:" + port);
                advertisedListeners.add(String.format("%s://%s:%s", listenerName, advertisedHostnameProvider.apply(envVarListenerName), advertisedPortProvider.apply(envVarListenerName)));
                configureAuthentication(listenerName, securityProtocol, listener.isTls(), listener.getAuth(), clusterName);
                configureUserConfigurableListener(listenerName, listener.getConfiguration());

                if (listener.isTls()) {
                    CertAndKeySecretSource customServerCert = null;
                    if (listener.getConfiguration() != null) {
                        customServerCert = listener.getConfiguration().getBrokerCertChainAndKey();
                    }

                    configureTlsOnListener(listenerName, customServerCert);
                }

                writer.emptyLine();
            }
        }

        ////////////////////
        // Shared configurations with values dependent on all listeners
        ////////////////////

        writer.sectionHeader("Common listener configuration");
        writer.option("listener.security.protocol.map", String.join(",", securityProtocol));
        writer.option("listeners", String.join(",", listeners));

        if (node.broker()) {
            // Inter-broker listener is configured only for nodes with broker role
            writer.option("inter.broker.listener.name", REPLICATION_LISTENER_NAME);
        }

        if (!advertisedListeners.isEmpty()) {
            // Advertised listeners might be empty for controller-only nodes with Kafka versions older than 3.9.0
            writer.option("advertised.listeners", String.join(",", advertisedListeners));
        }

        writer.option("sasl.enabled.mechanisms", "");
        writer.option("ssl.endpoint.identification.algorithm", "HTTPS");

        if (securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration)  {
            writer.option("sasl.mechanism.controller.protocol", "OAUTHBEARER");
            writer.option("sasl.mechanism.inter.broker.protocol", "OAUTHBEARER");
        }

        writer.emptyLine();

        return this;
    }

    /**
     * Internal method which configures the control plane listener. The control plane listener configuration is currently
     * rather static, it always uses TLS with TLS client auth.
     */
    private void configureControlPlaneListener(String clusterName) {
        writer.sectionHeader("Control Plane listener");
        // Only Kafka and CO connect to the control plane listener. So we use KafkaClusterDeployedComponents.NONE here.
        configureReplicationOrControlPlaneListener(CONTROL_PLANE_LISTENER_NAME.toLowerCase(Locale.ENGLISH), clusterName, KafkaClusterDeployedComponents.NONE);
    }

    /**
     * Internal method which configures the replication listener. The replication listener configuration is currently
     * rather static, it always uses TLS with TLS client auth.
     */
    private void configureReplicationListener(String clusterName) {
        writer.sectionHeader("Replication listener");
        configureReplicationOrControlPlaneListener(REPLICATION_LISTENER_NAME.toLowerCase(Locale.ENGLISH), clusterName, deployedComponents);
    }

    /**
     * Creates the principal (username) of a Kubernetes Service Account as used in the sub claim of its tokens
     *
     * @param namespace         Namespace of the Service Account
     * @param serviceAccount    Name of the Service Account
     *
     * @return  Principal of the Service Account
     */
    private static String serviceAccountPrincipal(String namespace, String serviceAccount) {
        return "system:serviceaccount:" + namespace + ":" + serviceAccount;
    }

    /**
     * Returns the principals of the Service Accounts of the internal components which connect to the Kafka cluster.
     * The Kafka nodes and the Cluster Operator are always included. The optional components (Entity Operator, Kafka
     * Exporter, Extra Metrics, and Cruise Control) are included only when they are deployed.
     *
     * @param namespace             Namespace of the Kafka cluster
     * @param clusterName           Name of the Kafka cluster
     * @param deployedComponents    Information about which optional components are deployed
     *
     * @return  List with the Service Account principals
     */
    /* test */ static List<String> serviceAccountPrincipals(String namespace, String clusterName, KafkaClusterDeployedComponents deployedComponents) {
        List<String> principals = new ArrayList<>();
        principals.add(serviceAccountPrincipal(namespace, KafkaResources.kafkaComponentName(clusterName)));
        principals.add(serviceAccountPrincipal(namespace, KafkaResources.clusterOperatorServiceAccount(clusterName)));

        if (deployedComponents.entityOperator()) {
            // The Topic and User Operators share the Entity Operator Service Account
            principals.add(serviceAccountPrincipal(namespace, KafkaResources.entityOperatorDeploymentName(clusterName)));
        }

        if (deployedComponents.kafkaExporter()) {
            principals.add(serviceAccountPrincipal(namespace, KafkaExporterResources.serviceAccountName(clusterName)));
        }

        if (deployedComponents.extraMetrics()) {
            principals.add(serviceAccountPrincipal(namespace, ExtraMetricsResources.serviceAccountName(clusterName)));
        }

        if (deployedComponents.cruiseControl()) {
            principals.add(serviceAccountPrincipal(namespace, CruiseControlResources.serviceAccountName(clusterName)));
        }

        return principals;
    }

    /**
     * Creates the JsonPath filter query used to check the claims of the Service Account tokens. It checks that the
     * token was issued for the right audience and that it belongs to one of the allowed Service Accounts. Tokens which
     * do not match are rejected already during the authentication.
     *
     * @param audience              Expected audience of the token
     * @param allowedPrincipals     Principals of the Service Accounts which are allowed to authenticate
     *
     * @return  JsonPath filter query for the custom claim check
     */
    /* test */ static String serviceAccountClaimCheck(String audience, List<String> allowedPrincipals) {
        return "@.aud anyof ['" + audience + "'] && @.sub in [" + allowedPrincipals.stream().map(p -> "'" + p + "'").collect(Collectors.joining(", ")) + "]";
    }

    /**
     * Internal method which generates the configuration of the internal replication or control plane listener which use
     * the same TLS configuration and differ only on the listener name.
     *
     * @param listenerName          Name of the listener
     * @param clusterName           Name of the Kafka cluster
     * @param deployedComponents    Optional components whose Service Accounts are allowed to authenticate on this
     *                              listener when Service Account authentication is used
     */
    @SuppressWarnings("checkstyle:NoFullyQualifiedClassNames") // False positive, fully qualified class name used in a string
    private void configureReplicationOrControlPlaneListener(String listenerName, String clusterName, KafkaClusterDeployedComponents deployedComponents) {
        // Configure encryption
        if (securityContext.usesTlsEncryption()) {
            writer.option("listener.name." + listenerName + ".ssl.truststore.certificates", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), KafkaResources.trustBundleSecretName(clusterName), "cluster-ca.crt"));
            writer.option("listener.name." + listenerName + ".ssl.truststore.type", "PEM");

            // The keystore acts as both server and client certificate. So we have to configure it even when the listener does not use mTLS
            writer.option("listener.name." + listenerName + ".ssl.keystore.certificate.chain", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".crt"));
            writer.option("listener.name." + listenerName + ".ssl.keystore.key", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".key"));
            writer.option("listener.name." + listenerName + ".ssl.keystore.type", "PEM");
        }

        // Configure authentication
        if (securityContext.authentication() instanceof MtlsAuthenticationConfiguration)  {
            // mTLS can ve used only with TLS encryption. But we check that earlier so do not need to check it again
            writer.option("listener.name." + listenerName + ".ssl.client.auth", "required");
        } else if (securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration saConfig)  {
            // Server part of the configuration
            writer.option("listener.name." + listenerName + ".sasl.enabled.mechanisms", "OAUTHBEARER");
            writer.option("listener.name." + listenerName + ".oauthbearer.sasl.server.callback.handler.class", "io.strimzi.kafka.oauth.server.JaasServerOauthValidatorCallbackHandler");
            writer.option("listener.name." + listenerName + ".oauthbearer.sasl.jaas.config", new JaasConfigWriter("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule")
                    .option("unsecuredLoginStringClaim_sub", "unused")
                    .option("oauth.check.access.token.type", "false")
                    .option("oauth.custom.claim.check", serviceAccountClaimCheck(saConfig.audience(), serviceAccountPrincipals(reconciliation.namespace(), clusterName, deployedComponents)))
                    .option("oauth.valid.issuer.uri", saConfig.issuer())
                    .option("oauth.jwks.endpoint.uri", saConfig.jwksUri())
                    .option("oauth.username.claim", "sub")
                    .option("oauth.ssl.truststore.location", "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
                    .option("oauth.ssl.truststore.type", "PEM")
                    .option("oauth.include.accept.header", "false")
                    .option("oauth.server.bearer.token.location", "/var/run/secrets/kubernetes.io/serviceaccount/token")
                    .option("oauth.access.token.location", "/var/run/secrets/strimzi.io/token")
                    .toString());

            // Client part of the configuration
            writer.option("listener.name." + listenerName + ".oauthbearer.sasl.mechanism", "OAUTHBEARER");
            writer.option("listener.name." + listenerName + ".oauthbearer.sasl.login.callback.handler.class", "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler");
        }

        writer.emptyLine();
    }

    /**
     * Configures the listener. This method is used only internally.
     *
     * @param listenerName  The name of the listener as it is referenced in the Kafka broker configuration file
     * @param configuration The configuration of the listener (null if not specified by the user in the Kafka CR)
     */
    private void configureUserConfigurableListener(String listenerName, GenericKafkaListenerConfiguration configuration) {
        if (configuration != null)  {
            final String listenerNameInProperty = listenerName.toLowerCase(Locale.ENGLISH);

            if (configuration.getMaxConnections() != null)  {
                writer.option(String.format("listener.name.%s.max.connections", listenerNameInProperty), String.format("%d", configuration.getMaxConnections()));
            }

            if (configuration.getMaxConnectionCreationRate() != null)  {
                writer.option(String.format("listener.name.%s.max.connection.creation.rate", listenerNameInProperty), String.format("%d", configuration.getMaxConnectionCreationRate()));
            }
        }
    }

    /**
     * Configures TLS for a specific listener. This method is used only internally.
     *
     * @param listenerName  The name of the listener under which it is used in the Kafka broker configuration file
     * @param customServerCertificate The custom certificate configuration (null if not specified by the user in the Kafka CR)
     */
    private void configureTlsOnListener(String listenerName, CertAndKeySecretSource customServerCertificate) {
        final String listenerNameInProperty = listenerName.toLowerCase(Locale.ENGLISH);

        String certConfigProviderValue;
        String keyConfigProviderValue;
        if (customServerCertificate != null)  {
            certConfigProviderValue = String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), listenerNameInProperty + ".crt");
            keyConfigProviderValue = String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), listenerNameInProperty + ".key");
        } else {
            certConfigProviderValue = String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".crt");
            keyConfigProviderValue = String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".key");
        }
        writer.option(String.format("listener.name.%s.ssl.keystore.certificate.chain", listenerNameInProperty), certConfigProviderValue);
        writer.option(String.format("listener.name.%s.ssl.keystore.key", listenerNameInProperty), keyConfigProviderValue);
        writer.option(String.format("listener.name.%s.ssl.keystore.type", listenerNameInProperty), "PEM");
        writer.emptyLine();
    }

    /**
     * Configures authentication for a Kafka listener. This method is used only internally.
     *
     * @param listenerName  Name of the listener as used in the Kafka broker configuration file.
     * @param securityProtocol  List of security protocols enabled in the broker. The method will add the security
     *                          protocol configuration for this listener to this list (e.g. SASL_PLAINTEXT).
     * @param tls   Flag whether this protocol is using TLS or not
     * @param auth  The authentication configuration from the Kafka CR
     */
    private void configureAuthentication(String listenerName, List<String> securityProtocol, boolean tls, KafkaListenerAuthentication auth, String clusterName)    {
        final String listenerNameInProperty = listenerName.toLowerCase(Locale.ENGLISH);

        if (auth instanceof KafkaListenerAuthenticationScramSha512) {
            securityProtocol.add(String.format("%s:%s", listenerName, getSecurityProtocol(tls, true)));
            writer.option(String.format("listener.name.%s.scram-sha-512.sasl.jaas.config", listenerNameInProperty),
                    new JaasConfigWriter("org.apache.kafka.common.security.scram.ScramLoginModule").toString());
            writer.option(String.format("listener.name.%s.sasl.enabled.mechanisms", listenerNameInProperty), "SCRAM-SHA-512");
            writer.emptyLine();
        } else if (auth instanceof KafkaListenerAuthenticationTls) {
            securityProtocol.add(String.format("%s:%s", listenerName, getSecurityProtocol(tls, false)));

            writer.option(String.format("listener.name.%s.ssl.client.auth", listenerNameInProperty), "required");
            writer.option(String.format("listener.name.%s.ssl.truststore.certificates", listenerNameInProperty), String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), KafkaResources.trustBundleSecretName(clusterName), "clients-ca.crt"));
            writer.option(String.format("listener.name.%s.ssl.truststore.type", listenerNameInProperty), "PEM");
            writer.emptyLine();
        } else if (auth instanceof KafkaListenerAuthenticationCustom customAuth) {
            securityProtocol.add(String.format("%s:%s", listenerName, getSecurityProtocol(tls, customAuth.isSasl())));
            Map<String, Object> listenerConfig = customAuth.getListenerConfig();
            if (listenerConfig == null) {
                listenerConfig = new HashMap<>();
            }
            KafkaListenerCustomAuthConfiguration config = new KafkaListenerCustomAuthConfiguration(reconciliation, listenerConfig.entrySet());
            writer.options("listener.name." + listenerNameInProperty + ".", config.asOrderedProperties());
        } else {
            securityProtocol.add(String.format("%s:%s", listenerName, getSecurityProtocol(tls, false)));
        }
    }

    /**
     * Generates the security protocol
     *
     * @param tls  Flag whether TLS is enabled
     * @param sasl  Flag whether SASL is enabled
     *
     * @return String with the security protocol
     */
    private String getSecurityProtocol(boolean tls, boolean sasl)   {
        String a = tls ? "SSL" : "PLAINTEXT";
        return sasl ? "SASL_" + a : a;
    }

    static void addOptionIfNotNull(PropertiesWriter writer, String name, Object value) {
        if (value != null) {
            writer.option(name, value);
        }
    }

    /**
     * Configures authorization for the Kafka cluster.
     *
     * @param clusterName   The name of the cluster (used to configure the replication super-users)
     * @param authorization The authorization configuration from the Kafka CR
     *
     * @return  Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withAuthorization(String clusterName, KafkaAuthorization authorization)  {
        if (authorization != null) {
            List<String> superUsers = new ArrayList<>();

            if (securityContext.authentication() instanceof MtlsAuthenticationConfiguration) {
                // Superusers for mTLS authentication => they represent the internal components
                superUsers.add(String.format("User:CN=%s,O=io.strimzi", KafkaResources.kafkaComponentName(clusterName)));
                superUsers.add(String.format("User:CN=%s,O=io.strimzi", "cluster-operator"));

                if (deployedComponents.topicOperator()) {
                    superUsers.add(String.format("User:CN=%s-%s,O=io.strimzi", clusterName, "entity-topic-operator"));
                }

                if (deployedComponents.userOperator()) {
                    superUsers.add(String.format("User:CN=%s-%s,O=io.strimzi", clusterName, "entity-user-operator"));
                }

                if (deployedComponents.kafkaExporter()) {
                    superUsers.add(String.format("User:CN=%s,O=io.strimzi", KafkaExporterResources.componentName(clusterName)));
                }

                if (deployedComponents.extraMetrics()) {
                    superUsers.add(String.format("User:CN=%s,O=io.strimzi", ExtraMetricsResources.componentName(clusterName)));
                }

                if (deployedComponents.cruiseControl()) {
                    superUsers.add(String.format("User:CN=%s,O=io.strimzi", CruiseControlResources.componentName(clusterName)));
                }
            } else if (securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration) {
                // Superusers for SA authentication => they represent the internal components
                serviceAccountPrincipals(reconciliation.namespace(), clusterName, deployedComponents).forEach(principal -> superUsers.add("User:" + principal));
            }

            writer.sectionHeader("Authorization");
            configureAuthorization(superUsers, authorization);
            writer.option("super.users", String.join(";", superUsers));
            writer.emptyLine();
        }

        return this;
    }

    /**
     * Configures authorization for the Kafka brokers. This method is used only internally.
     *
     * @param superUsers        Super-users list who have all the rights on the cluster
     * @param authorization     The authorization configuration from the Kafka CR
     */
    private void configureAuthorization(List<String> superUsers, KafkaAuthorization authorization) {
        if (authorization instanceof KafkaAuthorizationSimple simpleAuthz) {
            configureSimpleAuthorization(simpleAuthz, superUsers);
        } else if (authorization instanceof KafkaAuthorizationCustom customAuthz) {
            configureCustomAuthorization(customAuthz, superUsers);
        }
    }

    /**
     * Configures Simple authorization
     *
     * @param authorization     Simple authorization configuration
     * @param superUsers        Super-users list who have all the rights on the cluster
     */
    private void configureSimpleAuthorization(KafkaAuthorizationSimple authorization, List<String> superUsers) {
        writer.option("authorizer.class.name", KafkaAuthorizationSimple.KRAFT_AUTHORIZER_CLASS_NAME);

        // User configured super-users
        if (authorization.getSuperUsers() != null && !authorization.getSuperUsers().isEmpty()) {
            superUsers.addAll(authorization.getSuperUsers().stream().map(e -> String.format("User:%s", e)).toList());
        }
    }

    /**
     * Configures custom authorization
     *
     * @param authorization     Custom authorization configuration
     * @param superUsers        Super-users list who have all the rights on the cluster
     */
    private void configureCustomAuthorization(KafkaAuthorizationCustom authorization, List<String> superUsers) {
        writer.option("authorizer.class.name", authorization.getAuthorizerClass());

        // User configured super-users
        if (authorization.getSuperUsers() != null && !authorization.getSuperUsers().isEmpty()) {
            superUsers.addAll(authorization.getSuperUsers().stream().map(e -> String.format("User:%s", e)).toList());
        }
    }

    /**
     * Configures the Kafka configuration providers
     *
     * @param userConfig    The user configuration to extract the possible user-provided config provider configuration
     *                      from it
     */
    @SuppressWarnings("checkstyle:NoFullyQualifiedClassNames") // False positive, fully qualified class name used in a string
    private void printConfigProviders(KafkaConfiguration userConfig)    {
        writer.sectionHeader("Config providers");
        
        writer.comment("Configuration providers configured by the user and by Strimzi");
        writer.option("config.providers", getConfigProviderAliases(userConfig));

        writer.option("config.providers.strimzienv.class", "org.apache.kafka.common.config.provider.EnvVarConfigProvider");
        writer.option("config.providers.strimzienv.param.allowlist.pattern", ".*");
        writer.option("config.providers.strimzisecrets.class", "io.strimzi.kafka.KubernetesSecretConfigProvider");

        if (node.broker()) {
            // File and Directory providers are used only on broker nodes
            writer.option("config.providers.strimzifile.class", "org.apache.kafka.common.config.provider.FileConfigProvider");
            writer.option("config.providers.strimzifile.param.allowed.paths", "/opt/kafka");
            writer.option("config.providers.strimzidir.class", "org.apache.kafka.common.config.provider.DirectoryConfigProvider");
            writer.option("config.providers.strimzidir.param.allowed.paths", "/opt/kafka");
        }

        writer.emptyLine();
    }
    
    /**
     * Get the Kafka configuration provider aliases, throwing an InvalidConfigurationException if any user provided aliases are found that would overwrite the Strimzi defined configuration providers
     * 
     * @param userConfig                The user configuration to extract the possible user-provided config provider configuration from
     * @return                          The Kafka configuration provider aliases
     */
    private String getConfigProviderAliases(KafkaConfiguration userConfig) {
        Collection<String> strimziAliases = new ArrayList<>();
        strimziAliases.add("strimzienv");
        strimziAliases.add("strimzisecrets");
        if (node.broker()) {
            // File and Directory providers are used only on broker nodes
            strimziAliases.add("strimzifile");
            strimziAliases.add("strimzidir");
        }
        
        if (userConfig != null
                && !userConfig.getConfiguration().isEmpty()
                && userConfig.getConfigOption("config.providers") != null) {
            String userAliases = userConfig.getConfigOption("config.providers");
            
            Arrays.asList(userAliases.split(",")).stream().forEach(userAlias -> {
                if (strimziAliases.contains(userAlias)) {
                    throw new InvalidConfigurationException("config.provider " + userAlias + " not permitted as it reserved for Strimzi. Not permitted aliases: " + strimziAliases); 
                }
            });

            userConfig.removeConfigOption("config.providers");
            return userAliases + "," + String.join(",", strimziAliases);
        } else {
            return String.join(",", strimziAliases);
        }
        
    }

    /**
     * Adds the configurations passed by the user in the Kafka CR, injecting Strimzi configurations when needed.
     *
     * @param userConfig                     The User configuration - Kafka broker configuration options specified by the user in the Kafka custom resource
     * @param injectCcMetricsReporter        Inject the Cruise Control Metrics Reporter into the configuration
     * @param injectKafkaJmxReporter         Flag to indicate if metrics are enabled. If they are we inject the JmxReporter into the configuration
     * @param injectStrimziMetricsReporter   Inject the Strimzi Metrics Reporter into the configuration
     *
     * @return Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withUserConfiguration(KafkaConfiguration userConfig,
                                                                 boolean injectCcMetricsReporter,
                                                                 boolean injectKafkaJmxReporter,
                                                                 boolean injectStrimziMetricsReporter) {
        // we have to create a copy of the configuration before we modify it
        userConfig = userConfig != null
                ? new KafkaConfiguration(userConfig)
                : new KafkaConfiguration(reconciliation, new ArrayList<>());

        printConfigProviders(userConfig);

        printMetricReporters(userConfig, injectCcMetricsReporter, injectKafkaJmxReporter, injectStrimziMetricsReporter);
        printYammerReporters(userConfig, injectStrimziMetricsReporter);

        if (!userConfig.getConfiguration().isEmpty()) {
            writer.sectionHeader("User provided configuration");
            writer.options(userConfig.asOrderedProperties());
            writer.emptyLine();
            writer.emptyLine();
        }

        return this;
    }

    private void printMetricReporters(KafkaConfiguration userConfig,
                                      boolean injectCcMetricsReporter,
                                      boolean injectKafkaJmxReporter,
                                      boolean injectStrimziMetricsReporter) {
        // Build a list of reporters to inject based on flags
        List<String> reportersToInject = new ArrayList<>();
        if (injectCcMetricsReporter) reportersToInject.add(CruiseControlMetricsReporter.CRUISE_CONTROL_METRIC_REPORTER);
        // JmxPrometheusExporter depends on JmxReporter, which needs to be explicitly added when having custom metrics reporters
        if (injectKafkaJmxReporter) reportersToInject.add("org.apache.kafka.common.metrics.JmxReporter");
        if (injectStrimziMetricsReporter) reportersToInject.add(StrimziMetricsReporterConfig.SERVER_KAFKA_CLASS);

        if (!reportersToInject.isEmpty()) {
            String configKey = "metric.reporters";

            if (userConfig != null && !userConfig.getConfiguration().isEmpty() &&
                    userConfig.getConfigOption(configKey) != null) {
                // handle user configuration if present and avoids duplicates
                String configValue = userConfig.getConfigOption(configKey);

                reportersToInject = reportersToInject.stream()
                        .filter(r -> !userConfig.getConfigOption(configKey).contains(r))
                        .toList();

                if (!reportersToInject.isEmpty()) {
                    userConfig.removeConfigOption(configKey);

                    writer.sectionHeader(configKey + " configuration");
                    writer.comment(configKey + " configured by the user and by Strimzi");
                    writer.option(configKey, configValue + "," + String.join(",", reportersToInject));
                    writer.emptyLine();
                }
            } else {
                writer.sectionHeader(configKey + " configuration");
                writer.comment(configKey + " configured by Strimzi");
                writer.option(configKey, String.join(",", reportersToInject));
                writer.emptyLine();
            }
        }
    }

    private void printYammerReporters(KafkaConfiguration userConfig,
                                      boolean injectStrimziMetricsReporter) {
        if (injectStrimziMetricsReporter) {
            String configKey = "kafka.metrics.reporters";

            if (userConfig != null
                    && !userConfig.getConfiguration().isEmpty()
                    && userConfig.getConfigOption(configKey) != null) {
                // handle user configuration if present and avoids duplicates
                String configValue = userConfig.getConfigOption(configKey);

                if (!configValue.contains(StrimziMetricsReporterConfig.SERVER_YAMMER_CLASS)) {
                    userConfig.removeConfigOption(configKey);
                    writer.sectionHeader(configKey + " configuration");
                    writer.comment(configKey + " configured by the user and by Strimzi");
                    writer.option(configKey, configValue + "," + StrimziMetricsReporterConfig.SERVER_YAMMER_CLASS);
                    writer.emptyLine();
                }
            } else {
                writer.sectionHeader(configKey + " configuration");
                writer.comment(configKey + " configured by Strimzi");
                writer.option(configKey, StrimziMetricsReporterConfig.SERVER_YAMMER_CLASS);
                writer.emptyLine();
            }
        }
    }

    /**
     * Configures the log dirs used by the Kafka brokers. The log dirs contain a broker ID in the path. This is passed
     * as template and filled in only in the Kafka container.
     *
     * @param mounts    List of data volume mounts which mount the data volumes into the container
     *
     * @return  Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withLogDirs(List<VolumeMount> mounts)  {
        // We take all the data mount points and add the broker specific path
        String logDirs = mounts.stream()
                .map(volumeMount -> volumeMount.getMountPath() + "/kafka-log" + node.nodeId()).collect(Collectors.joining(","));

        writer.sectionHeader("Kafka message logs configuration");
        writer.option("log.dirs", logDirs);
        writer.emptyLine();

        return this;
    }

    /**
     * Configures the KRaft metadata log directory for storing KRaft metadata
     *
     * @param kraftMetadataLogDir    Path of the log dir to store the KRaft metadata
     *
     * @return  Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withKRaftMetadataLogDir(String kraftMetadataLogDir)  {
        writer.sectionHeader("KRaft metadata log dir configuration");
        writer.option("metadata.log.dir", kraftMetadataLogDir + "/kafka-log" + node.nodeId());
        writer.emptyLine();

        return this;
    }

    /**
     * Configures cordoned log dirs for brokers scheduled for removal during scale-down.
     * When cordoned, the controller will not assign new partitions to this broker.
     *
     * @param cordoned      Whether this broker should be cordoned
     *
     * @return  Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withCordonedLogDirs(boolean cordoned) {
        if (cordoned) {
            writer.sectionHeader("Cordoned log dirs configuration");
            writer.option("cordoned.log.dirs", "*");
            writer.emptyLine();
        }

        return this;
    }

    /**
     * Configure the tiered storage configuration for Kafka brokers.
     *
     * @param clusterName     Name of the cluster
     * @param tieredStorage   TieredStorage configuration.
     *
     * @return  Returns the builder instance
     */
    @SuppressWarnings("checkstyle:NoFullyQualifiedClassNames") // False positive, fully qualified class name used in a string
    public KafkaBrokerConfigurationBuilder withTieredStorage(String clusterName, TieredStorage tieredStorage)  {
        if (tieredStorage == null) {
            return this;
        }

        writer.sectionHeader("Kafka tiered storage configuration");
        writer.comment("RLMM configuration generated by Strimzi");

        writer.option("remote.log.storage.system.enable", "true");
        writer.option("remote.log.metadata.manager.impl.prefix", "rlmm.config.");
        writer.option("remote.log.metadata.manager.class.name", "org.apache.kafka.server.log.remote.metadata.storage.TopicBasedRemoteLogMetadataManager");
        writer.option("remote.log.metadata.manager.listener.name", REPLICATION_LISTENER_NAME);
        writer.option("rlmm.config.remote.log.metadata.common.client.bootstrap.servers", clusterName + "-kafka-brokers:9091");

        // Security protocol
        writer.option("rlmm.config.remote.log.metadata.common.client.security.protocol", getSecurityProtocol(securityContext.usesTlsEncryption(), securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration));

        // Encryption
        if (securityContext.usesTlsEncryption()) {
            writer.option("rlmm.config.remote.log.metadata.common.client.ssl.truststore.certificates", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), KafkaResources.trustBundleSecretName(clusterName), "cluster-ca.crt"));
            writer.option("rlmm.config.remote.log.metadata.common.client.ssl.truststore.type", "PEM");
        }

        // Authentication
        if (securityContext.authentication() instanceof MtlsAuthenticationConfiguration)  {
            // mTLS can ve used only with TLS encryption. But we check that earlier so do not need to check it again.
            writer.option("rlmm.config.remote.log.metadata.common.client.ssl.keystore.certificate.chain", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".crt"));
            writer.option("rlmm.config.remote.log.metadata.common.client.ssl.keystore.key", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".key"));
            writer.option("rlmm.config.remote.log.metadata.common.client.ssl.keystore.type", "PEM");
        } else if (securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration)  {
            writer.option("rlmm.config.remote.log.metadata.common.client.sasl.mechanism", "OAUTHBEARER");
            writer.option("rlmm.config.remote.log.metadata.common.client.sasl.login.callback.handler.class", "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler");
            writer.option("rlmm.config.remote.log.metadata.common.client.sasl.jaas.config", new JaasConfigWriter("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule")
                    .option("oauth.access.token.location", "/var/run/secrets/strimzi.io/token")
                    .toString());
        }

        writer.comment("RSM configs set by the operator and by the user");

        if (tieredStorage instanceof TieredStorageCustom customTieredStorage) {
            RemoteStorageManager rsm = customTieredStorage.getRemoteStorageManager();
            writer.option("remote.log.storage.manager.class.name", String.valueOf(rsm.getClassName()));
            writer.option("remote.log.storage.manager.class.path", String.valueOf(rsm.getClassPath()));
            writer.option("remote.log.storage.manager.impl.prefix", "rsm.config.");

            if (rsm.getConfig() != null) {
                writer.options("rsm.config.", new OrderedProperties().addMapPairs(rsm.getConfig()));
            }
        }

        writer.emptyLine();

        return this;
    }

    /**
     * Configures the quotas based on the type of the plugin - {@link QuotasPluginKafka}, {@link QuotasPluginStrimzi}
     *
     * @param clusterName    Name of the cluster
     * @param quotasPlugin   Configuration of the quotas plugin
     * @return  Returns the builder instance
     */
    public KafkaBrokerConfigurationBuilder withQuotas(String clusterName, QuotasPlugin quotasPlugin) {
        if (quotasPlugin != null) {
            // for the built-in Kafka quotas plugin we don't need to configure anything
            if (quotasPlugin instanceof QuotasPluginStrimzi quotasPluginStrimzi) {
                writer.sectionHeader("Quotas configuration");
                configureQuotasPluginStrimzi(clusterName, quotasPluginStrimzi);
                writer.emptyLine();
            }
        }

        return this;
    }

    /**
     * Configures Strimzi quotas plugin
     *
     * @param clusterName           Name of the cluster
     * @param quotasPluginStrimzi   Strimzi quotas plugin configuration
     */
    @SuppressWarnings("checkstyle:NoFullyQualifiedClassNames") // False positive, fully qualified class name used in a string
    private void configureQuotasPluginStrimzi(String clusterName, QuotasPluginStrimzi quotasPluginStrimzi) {
        // add Kafka broker's and CruiseControl's user to the excluded principals
        List<String> excludedPrincipals = new ArrayList<>();

        writer.option("client.quota.callback.class", "io.strimzi.kafka.quotas.StaticQuotaCallback");

        // configuration of Admin client that will check the cluster
        writer.option("client.quota.callback.static.kafka.admin.bootstrap.servers", KafkaResources.brokersServiceName(clusterName) + ":9091");

        // Security protocol
        writer.option("client.quota.callback.static.kafka.admin.security.protocol", getSecurityProtocol(securityContext.usesTlsEncryption(), securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration));

        // Encryption
        if (securityContext.usesTlsEncryption()) {
            writer.option("client.quota.callback.static.kafka.admin.ssl.truststore.certificates", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), KafkaResources.trustBundleSecretName(clusterName), "cluster-ca.crt"));
            writer.option("client.quota.callback.static.kafka.admin.ssl.truststore.type", "PEM");
        }

        // Authentication
        if (securityContext.authentication() instanceof MtlsAuthenticationConfiguration)  {
            writer.option("client.quota.callback.static.kafka.admin.ssl.keystore.certificate.chain", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".crt"));
            writer.option("client.quota.callback.static.kafka.admin.ssl.keystore.key", String.format(PLACEHOLDER_SECRET_TEMPLATE_KUBE_CONFIG_PROVIDER, reconciliation.namespace(), node.podName(), node.podName() + ".key"));
            writer.option("client.quota.callback.static.kafka.admin.ssl.keystore.type", "PEM");

            excludedPrincipals.addAll(List.of(
                    String.format("User:CN=%s,O=io.strimzi", KafkaResources.kafkaComponentName(clusterName)),
                    String.format("User:CN=%s,O=io.strimzi", CruiseControlResources.componentName(clusterName))
            ));
        } else if (securityContext.authentication() instanceof ServiceAccountAuthenticationConfiguration)  {
            writer.option("client.quota.callback.static.kafka.admin.sasl.mechanism", "OAUTHBEARER");
            writer.option("client.quota.callback.static.kafka.admin.sasl.login.callback.handler.class", "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler");
            writer.option("client.quota.callback.static.kafka.admin.sasl.jaas.config", new JaasConfigWriter("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule")
                    .option("oauth.access.token.location", "/var/run/secrets/strimzi.io/token")
                    .toString());

            excludedPrincipals.addAll(List.of(
                    String.format("User:system:serviceaccount:%s:%s", reconciliation.namespace(), KafkaResources.kafkaComponentName(clusterName)),
                    String.format("User:system:serviceaccount:%s:%s", reconciliation.namespace(), CruiseControlResources.serviceAccountName(clusterName))
            ));
        }

        // configuration of user specified settings
        addOptionIfNotNull(writer, "client.quota.callback.static.produce", quotasPluginStrimzi.getProducerByteRate());
        addOptionIfNotNull(writer, "client.quota.callback.static.fetch", quotasPluginStrimzi.getConsumerByteRate());
        addOptionIfNotNull(writer, "client.quota.callback.static.storage.per.volume.limit.min.available.bytes", quotasPluginStrimzi.getMinAvailableBytesPerVolume());
        addOptionIfNotNull(writer, "client.quota.callback.static.storage.per.volume.limit.min.available.ratio", quotasPluginStrimzi.getMinAvailableRatioPerVolume());

        if (quotasPluginStrimzi.getExcludedPrincipals() != null) {
            excludedPrincipals.addAll(quotasPluginStrimzi.getExcludedPrincipals());
        }

        writer.option("client.quota.callback.static.excluded.principal.name.list", String.join(";", excludedPrincipals));
    }

    /**
     * Generates the configuration template as String
     *
     * @return String with the Kafka broker configuration template
     */
    public String build()  {
        return writer.toString();
    }
}
