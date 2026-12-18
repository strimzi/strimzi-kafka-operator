/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.strimzi.api.kafka.model.common.Condition;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalanceMode;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalanceSpec;
import io.strimzi.api.kafka.model.rebalance.RebalanceNode;
import io.strimzi.api.kafka.model.rebalance.RebalanceNodeBuilder;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.model.StatusUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Converts the deprecated KafkaRebalance spec fields to the new API design ({@code spec.config} and {@code spec.nodes}).
 * Isolated in a separate class so it can be tested independently and removed when API version v2 drops the deprecated fields.
 */
public class KafkaRebalanceSpecConversion {

    private KafkaRebalanceSpecConversion() {
    }

    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(KafkaRebalanceSpecConversion.class.getName());

    /**
     * Resolves the target nodes from either the new {@code nodes} field or the deprecated
     * {@code brokers}/{@code moveReplicasOffVolumes} fields. The new field takes priority.
     *
     * @param reconciliation Reconciliation
     * @param spec KafkaRebalance spec
     * @param mode Rebalance mode
     * @param warnings List to collect warning conditions
     *
     * @return  Resolved list of target nodes, or null if none specified
     */
    @SuppressWarnings("deprecation")
    public static List<RebalanceNode> resolveNodes(Reconciliation reconciliation, KafkaRebalanceSpec spec, KafkaRebalanceMode mode, List<Condition> warnings) {
        if (spec.getNodes() != null && !spec.getNodes().isEmpty()) {
            if (spec.getBrokers() != null && !spec.getBrokers().isEmpty()) {
                String message = "Both `brokers` and `nodes` are set. Using `nodes` and ignoring the deprecated `brokers` field.";
                LOGGER.warnCr(reconciliation, message);
                warnings.add(StatusUtils.buildWarningCondition("DeprecatedFieldConflict", message));
            }
            if (spec.getMoveReplicasOffVolumes() != null && !spec.getMoveReplicasOffVolumes().isEmpty()) {
                String message = "Both `moveReplicasOffVolumes` and `nodes` are set. Using `nodes` and ignoring the deprecated `moveReplicasOffVolumes` field.";
                LOGGER.warnCr(reconciliation, message);
                warnings.add(StatusUtils.buildWarningCondition("DeprecatedFieldConflict", message));
            }
            return spec.getNodes();
        }

        if (spec.getBrokers() != null && !spec.getBrokers().isEmpty()) {
            String message = "The `brokers` field is deprecated and will be removed in API version v2. Use `spec.nodes` instead.";
            LOGGER.warnCr(reconciliation, message);
            warnings.add(StatusUtils.buildWarningCondition("DeprecatedField", message));

            // Preserve backward compatibility: the deprecated `brokers` field was always
            // ignored in `full` mode, so we continue to ignore it after conversion to `nodes`.
            if (mode == KafkaRebalanceMode.FULL) {
                LOGGER.warnCr(reconciliation, "The `brokers` field is ignored in `full` mode.");
                return null;
            }
            return spec.getBrokers().stream()
                    .map(id -> new RebalanceNodeBuilder().withBrokerId(id).build())
                    .collect(Collectors.toList());
        }

        if (spec.getMoveReplicasOffVolumes() != null && !spec.getMoveReplicasOffVolumes().isEmpty()) {
            String message = "The `moveReplicasOffVolumes` field is deprecated and will be removed in API version v2. Use `spec.nodes` instead.";
            LOGGER.warnCr(reconciliation, message);
            warnings.add(StatusUtils.buildWarningCondition("DeprecatedField", message));
            return spec.getMoveReplicasOffVolumes();
        }

        return null;
    }

    /**
     * Resolves the KafkaRebalance config by merging the new {@code config} field with deprecated fields.
     * The new field takes priority for each key.
     *
     * @param reconciliation Reconciliation
     * @param spec KafkaRebalance spec
     * @param warnings List to collect warning conditions
     *
     * @return  Resolved config map
     */
    @SuppressWarnings("deprecation")
    public static Map<String, String> resolveConfig(Reconciliation reconciliation, KafkaRebalanceSpec spec, List<Condition> warnings) {
        Map<String, String> config = new HashMap<>(Objects.requireNonNullElse(spec.getConfig(), Map.of()));

        resolveConfigKey(reconciliation, config, "goals",
                spec.getGoals() != null && !spec.getGoals().isEmpty() ? String.join(",", spec.getGoals()) : null,
                "goals", warnings);
        resolveConfigKey(reconciliation, config, "skip_hard_goal_check",
                spec.getSkipHardGoalCheck() != null ? String.valueOf(spec.getSkipHardGoalCheck()) : null,
                "skipHardGoalCheck", warnings);
        resolveConfigKey(reconciliation, config, "rebalance_disk",
                spec.getRebalanceDisk() != null ? String.valueOf(spec.getRebalanceDisk()) : null,
                "rebalanceDisk", warnings);
        resolveConfigKey(reconciliation, config, "excluded_topics",
                spec.getExcludedTopics(),
                "excludedTopics", warnings);
        resolveConfigKey(reconciliation, config, "concurrent_partition_movements_per_broker",
                spec.getConcurrentPartitionMovementsPerBroker() != null ? String.valueOf(spec.getConcurrentPartitionMovementsPerBroker()) : null,
                "concurrentPartitionMovementsPerBroker", warnings);
        resolveConfigKey(reconciliation, config, "concurrent_intra_broker_partition_movements",
                spec.getConcurrentIntraBrokerPartitionMovements() != null ? String.valueOf(spec.getConcurrentIntraBrokerPartitionMovements()) : null,
                "concurrentIntraBrokerPartitionMovements", warnings);
        resolveConfigKey(reconciliation, config, "concurrent_leader_movements",
                spec.getConcurrentLeaderMovements() != null ? String.valueOf(spec.getConcurrentLeaderMovements()) : null,
                "concurrentLeaderMovements", warnings);
        resolveConfigKey(reconciliation, config, "replication_throttle",
                spec.getReplicationThrottle() != null ? String.valueOf(spec.getReplicationThrottle()) : null,
                "replicationThrottle", warnings);
        resolveConfigKey(reconciliation, config, "replica_movement_strategies",
                spec.getReplicaMovementStrategies() != null && !spec.getReplicaMovementStrategies().isEmpty() ? String.join(",", spec.getReplicaMovementStrategies()) : null,
                "replicaMovementStrategies", warnings);

        return config;
    }

    /**
     * Sets a KafkaRebalance config key from a deprecated field value if the key is not already present in config.
     */
    private static void resolveConfigKey(Reconciliation reconciliation, Map<String, String> config,
                                  String configKey, String deprecatedValue, String deprecatedFieldName, List<Condition> warnings) {
        if (deprecatedValue != null) {
            if (config.containsKey(configKey)) {
                String message = "Both `" + deprecatedFieldName + "` and `spec.config[" + configKey + "]` are set. Using the value from `spec.config` and ignoring the deprecated field.";
                LOGGER.warnCr(reconciliation, message);
                warnings.add(StatusUtils.buildWarningCondition("DeprecatedFieldConflict", message));
            } else {
                String message = "The `" + deprecatedFieldName + "` field is deprecated and will be removed in API version v2. Use `spec.config` with key `" + configKey + "` instead.";
                LOGGER.warnCr(reconciliation, message);
                warnings.add(StatusUtils.buildWarningCondition("DeprecatedField", message));
                config.put(configKey, deprecatedValue);
            }
        }
    }

}
