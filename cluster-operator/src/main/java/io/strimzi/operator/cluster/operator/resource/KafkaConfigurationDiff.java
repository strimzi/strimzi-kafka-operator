/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.resource;

import io.fabric8.zjsonpatch.JsonDiff;
import io.strimzi.kafka.config.model.ConfigModel;
import io.strimzi.kafka.config.model.Scope;
import io.strimzi.operator.cluster.model.KafkaConfiguration;
import io.strimzi.operator.cluster.model.KafkaVersion;
import io.strimzi.operator.cluster.model.NodeRef;
import io.strimzi.operator.common.InvalidConfigurationException;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.model.AbstractJsonDiff;
import io.strimzi.operator.common.model.OrderedProperties;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import tools.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * The algorithm:
 *  1. Create a map from the supplied desired String
 *  2a. Loop over all entries. If the entry is in IGNORABLE_PROPERTIES or entry.value from desired is equal to entry.value from current, do nothing
 *      else add it to the diff
 *  2b. If entry was removed from desired, add it to the diff with null value.
 *  2c. If custom entry was removed, delete property
 */
public class KafkaConfigurationDiff extends AbstractJsonDiff {
    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(KafkaConfigurationDiff.class);
    private final Reconciliation reconciliation;
    private final Collection<AlterConfigOp> nodeConfigDiff;
    private final Map<String, ConfigModel> configModel;
    private final boolean isController;
    private final boolean isBroker;

    /**
     * These options are skipped from getting updated because they contain placeholders
     */
    public static final Pattern IGNORABLE_PROPERTIES_PATTERN = Pattern.compile(
            "^(broker\\.id"
            + "|advertised\\.listeners"
            + "|broker\\.rack)$");

    /**
     * Controller configuration options to skip for broker only node
     * It excludes all controller related options but not the controller.quorum.voters
     * which needs a broker restart to be applied
     */
    private static final Pattern IGNORABLE_CONTROLLER_PROPERTIES_PATTERN = Pattern.compile("controller\\.quorum\\.(?!voters$).*");

    /**
     *  Configuration options that are relevant to controllers. This list is mutually exclusive with IGNORABLE_PROPERTIES_PATTERN (no overlap).
     */
    private static final Set<String> CONTROLLER_RELEVANT_PROPERTIES = Set.of(
            "alter.config.policy.class.name",
            "authorizer.class.name",
            "auto.create.topics.enable",
            "background.threads",
            "broker.heartbeat.interval.ms",
            "broker.session.timeout.ms",
            "connection.failed.authentication.delay.ms",
            "connections.max.idle.ms",
            "connections.max.reauth.ms",
            "controlled.shutdown.enable",
            "controlled.shutdown.max.retries",
            "controlled.shutdown.retry.backoff.ms",
            "controller.listener.names",
            "controller.quorum.append.linger.ms",
            "controller.quorum.election.backoff.max.ms",
            "controller.quorum.election.timeout.ms",
            "controller.quorum.fetch.timeout.ms",
            "controller.quorum.request.timeout.ms",
            "controller.quorum.retry.backoff.ms",
            "controller.quorum.voters",
            "controller.quota.window.num",
            "controller.quota.window.size.seconds",
            "controller.socket.timeout.ms",
            "create.topic.policy.class.name",
            "default.replication.factor",
            "delete.topic.enable",
            "early.start.listeners",
            "kafka.metrics.polling.interval.secs",
            "kafka.metrics.reporters",
            "leader.imbalance.check.interval.seconds",
            "leader.imbalance.per.broker.percentage",
            "listener.security.protocol.map",
            "listeners",
            "log.dir",
            "log.dirs",
            "min.insync.replicas",
            "max.connection.creation.rate",
            "max.connections.per.ip.overrides",
            "max.connections.per.ip",
            "max.connections",
            "metadata.log.dir",
            "metadata.log.max.record.bytes.between.snapshots",
            "metadata.log.max.snapshot.interval.ms",
            "metadata.log.segment.bytes",
            "metadata.log.segment.min.bytes",
            "metadata.log.segment.ms",
            "metadata.max.idle.interval.ms",
            "metadata.max.retention.bytes",
            "metadata.max.retention.ms",
            "metric.reporters",
            "metrics.num.samples",
            "metrics.recording.level",
            "metrics.sample.window.ms",
            "num.io.threads",
            "num.network.threads",
            "num.partitions",
            "offsets.topic.replication.factor",
            "principal.builder.class",
            "process.roles",
            "replica.selector.class",
            "reserved.broker.max.id",
            "sasl.kerberos.kinit.cmd",
            "sasl.kerberos.min.time.before.relogin",
            "sasl.kerberos.principal.to.local.rules",
            "sasl.kerberos.service.name",
            "sasl.kerberos.ticket.renew.jitter",
            "sasl.kerberos.ticket.renew.window.factor",
            "sasl.login.callback.handler.class",
            "sasl.login.class",
            "sasl.login.connect.timeout.ms",
            "sasl.login.read.timeout.ms",
            "sasl.login.refresh.buffer.seconds",
            "sasl.login.refresh.min.period.seconds",
            "sasl.login.refresh.window.factor",
            "sasl.login.refresh.window.jitter",
            "sasl.login.retry.backoff.max.ms",
            "sasl.login.retry.backoff.ms",
            "sasl.mechanism.controller.protocol",
            "sasl.oauthbearer.clock.skew.seconds",
            "sasl.oauthbearer.expected.audience",
            "sasl.oauthbearer.expected.issuer",
            "sasl.oauthbearer.jwks.endpoint.refresh.ms",
            "sasl.oauthbearer.jwks.endpoint.retry.backoff.max.ms",
            "sasl.oauthbearer.jwks.endpoint.retry.backoff.ms",
            "sasl.oauthbearer.jwks.endpoint.url",
            "sasl.oauthbearer.scope.claim.name",
            "sasl.oauthbearer.sub.claim.name",
            "sasl.oauthbearer.token.endpoint.url",
            "sasl.server.callback.handler.class",
            "sasl.server.max.receive.size",
            "security.providers",
            "server.max.startup.time.ms",
            "socket.connection.setup.timeout.max.ms",
            "socket.connection.setup.timeout.ms",
            "socket.listen.backlog.size",
            "socket.receive.buffer.bytes",
            "socket.request.max.bytes",
            "socket.send.buffer.bytes",
            "ssl.cipher.suites",
            "ssl.client.auth",
            "ssl.enabled.protocols",
            "ssl.endpoint.identification.algorithm",
            "ssl.engine.factory.class",
            "ssl.key.password",
            "ssl.keymanager.algorithm",
            "ssl.keystore.certificate.chain",
            "ssl.keystore.key",
            "ssl.keystore.location",
            "ssl.keystore.password",
            "ssl.keystore.type",
            "ssl.principal.mapping.rules",
            "ssl.protocol",
            "ssl.provider",
            "ssl.secure.random.implementation",
            "ssl.trustmanager.algorithm",
            "ssl.truststore.certificates",
            "ssl.truststore.location",
            "ssl.truststore.password",
            "ssl.truststore.type",
            "super.users",
            "transaction.state.log.min.isr",
            "transaction.state.log.replication.factor",
            "queued.max.requests",
            "queued.max.requests.bytes",
            "unclean.leader.election.enable"
    );

    /**
     * Constructor
     *
     * @param reconciliation    Reconciliation marker
     * @param nodeConfigs       Kafka node configuration from Kafka Admin API
     * @param desired           Desired configuration
     * @param kafkaVersion      Kafka version
     * @param nodeRef           Node reference
     * @param isController      Whether node has a controller role
     * @param isBroker          Whether node has a broker role
     */
    protected KafkaConfigurationDiff(Reconciliation reconciliation, Config nodeConfigs, String desired, KafkaVersion kafkaVersion, NodeRef nodeRef, boolean isController, boolean isBroker) {
        this.reconciliation = reconciliation;
        this.configModel = KafkaConfiguration.readConfigModel(kafkaVersion);
        this.isController = isController;
        this.isBroker = isBroker;
        this.nodeConfigDiff = diff(nodeRef, desired, nodeConfigs, configModel);
    }

    /**
     * Checks if the configuration can be updated dynamically.
     *
     * @return  Returns true if the configuration can be updated dynamically
     */
    protected boolean canBeUpdatedDynamically() {
        boolean result = true;
        for (AlterConfigOp entry : nodeConfigDiff) {
            if (isScope(entry.configEntry(), Scope.READ_ONLY)) {
                result = false;
                LOGGER.infoCr(reconciliation, "Configuration can't be updated dynamically because its scope is read only: {}", entry);
                break;
            } else if (entry.opType() == AlterConfigOp.OpType.DELETE && entry.configEntry().source() == ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG) {
                result = false;
                LOGGER.infoCr(reconciliation, "Configuration can't be removed dynamically because it was applied as a static broker configuration. Removing it requires a restart: {}", entry);
                break;
            }
        }
        return result;
    }

    /**
     * Returns configuration difference
     * @return Collection of AlterConfigOp containing difference between current and desired configuration
     */
    protected Collection<AlterConfigOp> getConfigDiff() {
        return nodeConfigDiff;
    }

    /**
     * Gets the number of broker configs which are different.
     *
     * @return The number of broker configs which are different.
     */
    protected int getDiffSize() {
        return nodeConfigDiff.size();
    }

    private boolean isIgnorableProperty(final String key) {
        if (isController && !isBroker) {
            // Controller only -> a property is ignorable if it is not relevant to controllers
            return !CONTROLLER_RELEVANT_PROPERTIES.contains(key);
        } else if (isController) {
            // Combined -> a property is ignorable if it matches the ignorable pattern
            return IGNORABLE_PROPERTIES_PATTERN.matcher(key).matches();
        } else {
            // Broker only -> a property is ignorable if it matches the ignorable pattern or is a controller property because it's not relevant to brokers
            return IGNORABLE_PROPERTIES_PATTERN.matcher(key).matches() || IGNORABLE_CONTROLLER_PROPERTIES_PATTERN.matcher(key).matches();
        }
    }

    /**
     * Computes diff between two maps. Entries in IGNORABLE_PROPERTIES are skipped
     * @param nodeRef node reference of compared node
     * @param desired desired configuration, may be null if the related ConfigMap does not exist yet or no changes are required
     * @param nodeConfigs current configuration
     * @param configModel default configuration for {@code kafkaVersion} of broker
     * @return Collection of AlterConfigOp containing all entries which were changed from current in desired configuration
     */
    private Collection<AlterConfigOp> diff(NodeRef nodeRef, String desired,
                                                  Config nodeConfigs,
                                                  Map<String, ConfigModel> configModel) {
        if (nodeConfigs == null || desired == null) {
            return Collections.emptyList();
        }
        Map<String, String> currentMap;

        Collection<AlterConfigOp> updatedCE = new ArrayList<>();

        currentMap = nodeConfigs.entries().stream().collect(
            Collectors.toMap(
                ConfigEntry::name,
                configEntry -> configEntry.value() == null ? "null" : configEntry.value()));

        OrderedProperties orderedProperties = new OrderedProperties();
        orderedProperties.addStringPairs(desired);
        Map<String, String> desiredMap = orderedProperties.asMap();

        JsonNode source = PATCH_MAPPER.valueToTree(currentMap);
        JsonNode target = PATCH_MAPPER.valueToTree(desiredMap);
        JsonNode jsonDiff = JsonDiff.asJson(source, target);

        for (JsonNode d : jsonDiff) {
            String pathValue = d.get("path").asString();
            String pathValueWithoutSlash = pathValue.substring(1);

            Optional<ConfigEntry> optEntry = nodeConfigs.entries().stream()
                    .filter(configEntry -> configEntry.name().equals(pathValueWithoutSlash))
                    .findFirst();

            boolean isConfigUpdated = false;
            String op = d.get("op").asString();
            if (optEntry.isPresent()) {
                ConfigEntry entry = optEntry.get();
                if ("remove".equals(op)) {
                    isConfigUpdated = removeProperty(configModel, updatedCE, pathValueWithoutSlash, entry);
                } else if ("replace".equals(op)) {
                    // entry is in the current, desired is updated value
                    isConfigUpdated = updateOrAdd(entry.name(), entry.source(), configModel, desiredMap, currentMap, updatedCE);
                }
            } else {
                if ("add".equals(op)) {
                    // entry is not in the current, it is added
                    isConfigUpdated = updateOrAdd(pathValueWithoutSlash, null, configModel, desiredMap, currentMap, updatedCE);
                }
            }

            // Log only if a config is getting updated, otherwise ignorable and custom configs produces very noisy log output as they always have different desired and current values.
            if (isConfigUpdated) {
                LOGGER.debugCr(reconciliation, "Kafka Broker {} Config Differs : {}", nodeRef.nodeId(), d);
                LOGGER.debugCr(reconciliation, "Current Kafka Broker Config path {} has value {}", pathValueWithoutSlash, lookupPath(source, pathValue));
                LOGGER.debugCr(reconciliation, "Desired Kafka Broker Config path {} has value {}", pathValueWithoutSlash, lookupPath(target, pathValue));
            }
        }

        return updatedCE;
    }

    private boolean updateOrAdd(String propertyName, ConfigEntry.ConfigSource source, Map<String, ConfigModel> configModel, Map<String, String> desiredMap, Map<String, String> currentMap, Collection<AlterConfigOp> updatedCE) {
        if (!isIgnorableProperty(propertyName)) {
            if (KafkaConfiguration.isCustomConfigurationOption(propertyName, configModel)) {
                LOGGER.traceCr(reconciliation, "custom property {} has been updated/added {}", propertyName, desiredMap.get(propertyName));
            } else if (KafkaConfiguration.isDouble(propertyName, configModel) && areDoublesEqual(propertyName, currentMap, desiredMap)) {
                // Double properties get special handling because Kafka might reformat them during serialization
                LOGGER.debugCr(reconciliation, "{} is ignorable because the doubles are equal {}=={}", propertyName, currentMap.get(propertyName), desiredMap.get(propertyName));
            } else {
                LOGGER.traceCr(reconciliation, "property {} has been updated/added {}", propertyName, desiredMap.get(propertyName));
                ConfigEntry configEntry = source != null
                        ? new ConfigEntry(propertyName, desiredMap.get(propertyName), source, false, false, Collections.emptyList(), ConfigEntry.ConfigType.UNKNOWN, null)
                        : new ConfigEntry(propertyName, desiredMap.get(propertyName));
                updatedCE.add(new AlterConfigOp(configEntry, AlterConfigOp.OpType.SET));
                return true;
            }
        } else {
            LOGGER.traceCr(reconciliation, "{} is ignorable, not considering", propertyName);
        }
        return false;
    }

    private boolean removeProperty(Map<String, ConfigModel> configModel, Collection<AlterConfigOp> updatedCE, String pathValueWithoutSlash, ConfigEntry entry) {
        if (KafkaConfiguration.isCustomConfigurationOption(entry.name(), configModel)) {
            // we are deleting custom option
            LOGGER.traceCr(reconciliation, "removing custom property {}", entry.name());
        } else if (entry.isDefault()) {
            // entry is in current, is not in desired, is default -> it uses default value, skip.
            // Some default properties do not have set ConfigEntry.ConfigSource.DEFAULT_CONFIG and thus
            // we are removing property. That might cause redundant RU. To fix this we would have to add defaultValue
            // to the configModel
            LOGGER.traceCr(reconciliation, "{} not set in desired, using default value", entry.name());
        } else {
            // entry is in current, is not in desired, is not default -> it was using non-default value and was removed
            // if the entry was custom, it should be deleted
            if (!isIgnorableProperty(pathValueWithoutSlash)) {
                updatedCE.add(new AlterConfigOp(new ConfigEntry(pathValueWithoutSlash, null, entry.source(), false, false, Collections.emptyList(), ConfigEntry.ConfigType.UNKNOWN, null), AlterConfigOp.OpType.DELETE));
                LOGGER.infoCr(reconciliation, "{} not set in desired, unsetting back to default {}", entry.name(), "deleted entry");
                return true;
            } else {
                LOGGER.traceCr(reconciliation, "{} is ignorable, not considering as removed", entry.name());
            }
        }
        return false;
    }

    /**
     * Checks whether the current config and the desired config are identical.
     *
     * @return whether the current config and the desired config are identical (thus, no update is necessary).
     */
    @Override
    public boolean isEmpty() {
        return nodeConfigDiff.isEmpty();
    }

    /**
     * Checks if the entry matches the specified scope.
     *
     * @param entry tested ConfigEntry
     * @param scope scope to test
     * @return true if the entry matches the scope
     */
    private boolean isScope(ConfigEntry entry, Scope scope) {
        return configModel.get(entry.name()).getScope().equals(scope);
    }

    /**
     * Returns configuration difference only for parameters in the specified scope
     * @return Collection of AlterConfigOp containing difference between current and desired configuration for the specified scope
     */
    protected Collection<AlterConfigOp> getConfigDiff(Scope scope) {
        Collection<AlterConfigOp> configDiff = new ArrayList<>();
        for (AlterConfigOp entry : nodeConfigDiff) {
            if (isScope(entry.configEntry(), scope)) {
                configDiff.add(entry);
            }
        }
        return configDiff;
    }

    /**
     * Checks if two Double properties are equal in the current and desired configuration. This method just converts
     * the values to doubles and compares them without any tolerable difference. This is not optimal because double is
     * not an exact representation. But it is the best we can do.
     *
     * @param optionName    Name of the property to check
     * @param current       The map with the current configuration
     * @param desired       The map with the desired configuration
     *
     * @return  True if the option is set in both current and desired configuration and if they are equal. False otherwise.
     */
    /* test */ static boolean areDoublesEqual(String optionName, Map<String, String> current, Map<String, String> desired) {
        try {
            return current.containsKey(optionName) // Option is missing in current = they are not equal
                    && desired.containsKey(optionName) // Option is missing in desired = they are not equal
                    && Double.parseDouble(current.get(optionName)) == Double.parseDouble(desired.get(optionName));
        } catch (NumberFormatException e) {
            // Note: We validate the input earlier during the reconciliation based on the type. So this exception should
            //   likely never happen. But it is there to cover any edge situations when we fail to validate it properly.
            throw new InvalidConfigurationException("Cannot compare double property '" + optionName + "'", e);
        }
    }
}
