/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.strimzi.api.kafka.model.common.Condition;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalance;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalanceMode;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalanceSpec;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalanceSpecBuilder;
import io.strimzi.api.kafka.model.rebalance.RebalanceNode;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlParameters;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class KafkaRebalanceSpecConversionTest {

    private static final String CLUSTER_NAMESPACE = "cruise-control-namespace";
    private static final String RESOURCE_NAME = "my-rebalance";

    private Reconciliation reconciliation() {
        return new Reconciliation("test", KafkaRebalance.RESOURCE_KIND, CLUSTER_NAMESPACE, RESOURCE_NAME);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testDeprecatedFieldsMappedToConfig() {
        KafkaRebalanceSpec spec = new KafkaRebalanceSpecBuilder()
                .withSkipHardGoalCheck(true)
                .withExcludedTopics("my-topic")
                .build();

        Map<String, String> config = KafkaRebalanceSpecConversion.resolveConfig(reconciliation(), spec, new ArrayList<>());

        assertThat(config.get(CruiseControlParameters.SKIP_HARD_GOAL_CHECK.toString()), is("true"));
        assertThat(config.get(CruiseControlParameters.EXCLUDED_TOPICS.toString()), is("my-topic"));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConfigTakesPriorityOverDeprecatedFields() {
        KafkaRebalanceSpec spec = new KafkaRebalanceSpecBuilder()
                .withConfig(Map.of(
                        CruiseControlParameters.SKIP_HARD_GOAL_CHECK.toString(), "false"))
                .withSkipHardGoalCheck(true)
                .build();

        Map<String, String> config = KafkaRebalanceSpecConversion.resolveConfig(reconciliation(), spec, new ArrayList<>());

        assertThat(config.get(CruiseControlParameters.SKIP_HARD_GOAL_CHECK.toString()), is("false"));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testDeprecatedBrokersConvertedToNodes() {
        List<Condition> warnings = new ArrayList<>();
        KafkaRebalanceSpec spec = new KafkaRebalanceSpecBuilder()
                .withMode(KafkaRebalanceMode.ADD_BROKERS)
                .withBrokers(3, 4)
                .build();

        List<RebalanceNode> nodes = KafkaRebalanceSpecConversion.resolveNodes(reconciliation(), spec, KafkaRebalanceMode.ADD_BROKERS, warnings);

        assertThat(nodes, hasSize(2));
        assertThat(nodes.get(0).getBrokerId(), is(3));
        assertThat(nodes.get(1).getBrokerId(), is(4));
        assertThat(nodes.get(0).getVolumeIds(), is(nullValue()));
    }
}
