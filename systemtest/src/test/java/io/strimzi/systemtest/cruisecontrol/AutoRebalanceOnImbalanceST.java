/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.cruisecontrol;

import io.fabric8.kubernetes.api.model.Pod;
import io.skodjob.annotations.Desc;
import io.skodjob.annotations.Label;
import io.skodjob.annotations.Step;
import io.skodjob.annotations.SuiteDoc;
import io.skodjob.annotations.TestDoc;
import io.skodjob.kubetest4j.resources.KubeResourceManager;
import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaResources;
import io.strimzi.api.kafka.model.kafka.cruisecontrol.KafkaAutoRebalanceConfigurationBuilder;
import io.strimzi.api.kafka.model.kafka.cruisecontrol.KafkaAutoRebalanceMode;
import io.strimzi.api.kafka.model.kafka.cruisecontrol.KafkaAutoRebalanceState;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePool;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalance;
import io.strimzi.api.kafka.model.rebalance.KafkaRebalanceState;
import io.strimzi.operator.common.Annotations;
import io.strimzi.systemtest.AbstractST;
import io.strimzi.systemtest.TestConstants;
import io.strimzi.systemtest.annotations.IsolatedTest;
import io.strimzi.systemtest.docs.TestDocsLabels;
import io.strimzi.systemtest.resources.CrdClients;
import io.strimzi.systemtest.resources.operator.SetupClusterOperator;
import io.strimzi.systemtest.storage.TestStorage;
import io.strimzi.systemtest.templates.crd.KafkaNodePoolTemplates;
import io.strimzi.systemtest.templates.crd.KafkaRebalanceTemplates;
import io.strimzi.systemtest.templates.crd.KafkaTemplates;
import io.strimzi.systemtest.templates.crd.KafkaTopicTemplates;
import io.strimzi.systemtest.templates.specific.ScraperTemplates;
import io.strimzi.systemtest.utils.kafkaUtils.KafkaNodePoolUtils;
import io.strimzi.systemtest.utils.kafkaUtils.KafkaRebalanceUtils;
import io.strimzi.systemtest.utils.kafkaUtils.KafkaTopicUtils;
import io.strimzi.systemtest.utils.kafkaUtils.KafkaUtils;
import io.strimzi.systemtest.utils.kubeUtils.controllers.ConfigMapUtils;
import io.strimzi.systemtest.utils.kubeUtils.controllers.DeploymentUtils;
import io.strimzi.systemtest.utils.specific.CruiseControlUtils;
import io.strimzi.test.TestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.strimzi.systemtest.TestTags.CRUISE_CONTROL;
import static io.strimzi.systemtest.TestTags.REGRESSION;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.notNullValue;

@Tag(REGRESSION)
@Tag(CRUISE_CONTROL)
@SuiteDoc(
    description = @Desc("This test suite validates the auto-rebalance on imbalance feature, which triggers an automatic " +
        "rebalancing when Cruise Control detects fixable goal violations in the Kafka cluster."),
    beforeTestSteps = {
        @Step(value = "Deploy Cluster Operator with default installation", expected = "Cluster Operator is deployed and running")
    },
    labels = {
        @Label(value = TestDocsLabels.CRUISE_CONTROL),
    }
)
public class AutoRebalanceOnImbalanceST extends AbstractST {

    private static final Logger LOGGER = LogManager.getLogger(AutoRebalanceOnImbalanceST.class);

    // ReplicaDistributionGoal fires when replicas are unevenly distributed — reliably violated after scale-up
    // when new brokers have zero replicas while old brokers carry all the load.
    private static final String ANOMALY_DETECTION_GOALS =
        "com.linkedin.kafka.cruisecontrol.analyzer.goals.ReplicaDistributionGoal";

    // Short names used in KafkaRebalance spec.goals — must be a superset of anomaly detection goals
    private static final String[] TEMPLATE_GOALS = {
        "ReplicaDistributionGoal"
    };

    @IsolatedTest
    @TestDoc(
        description = @Desc("Test the full lifecycle of auto-rebalance on imbalance: Cruise Control detects a goal violation " +
            "after scaling up the cluster, an auto-rebalancing KafkaRebalance CR is automatically created, " +
            "rebalancing completes, and the auto-rebalance state returns to Idle."),
        steps = {
            @Step(value = "Create broker and controller KafkaNodePools with 3 brokers.", expected = "Both KafkaNodePools are successfully created."),
            @Step(value = "Create KafkaRebalance template for imbalance mode with anomaly detection goals.", expected = "KafkaRebalance template is created."),
            @Step(value = "Deploy Kafka cluster with Cruise Control configured for imbalance auto-rebalance and fast anomaly detection.", expected = "Kafka cluster with Cruise Control is deployed."),
            @Step(value = "Ensure the auto-rebalance state is Idle.", expected = "Auto-rebalance state is Idle."),
            @Step(value = "Scale brokers to 5 without add-brokers auto-rebalance — new brokers get no replicas, creating an imbalance.", expected = "Cluster scaled to 5 brokers; brokers 3 and 4 have no topic replicas."),
            @Step(value = "Cruise Control detects the goal violation and the operator creates the imbalance auto-rebalancing KafkaRebalance CR.", expected = "Auto-rebalance state transitions to RebalanceOnImbalance."),
            @Step(value = "Wait for rebalance to complete.", expected = "Auto-rebalance state returns to Idle and KafkaRebalance CR is deleted.")
        },
        labels = {
            @Label(value = TestDocsLabels.CRUISE_CONTROL),
        }
    )
    void testAutoRebalanceOnImbalanceSuccessful() {
        final TestStorage testStorage = new TestStorage(KubeResourceManager.get().getTestContext());
        final String imbalanceTemplateName = testStorage.getClusterName() + "-imbalance-template";
        final int initialReplicas = 3;
        final int scaledReplicas = 5;

        KubeResourceManager.get().createResourceWithWait(
            KafkaNodePoolTemplates.brokerPool(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(), testStorage.getClusterName(), initialReplicas).build(),
            KafkaNodePoolTemplates.controllerPool(testStorage.getNamespaceName(), testStorage.getControllerPoolName(), testStorage.getClusterName(), initialReplicas).build()
        );

        // Template goals must be a superset of the anomaly detection goals configured in CC
        KubeResourceManager.get().createResourceWithoutWait(
            KafkaRebalanceTemplates.kafkaRebalance(testStorage.getNamespaceName(), testStorage.getClusterName())
                .editMetadata()
                    .addToAnnotations(Annotations.ANNO_STRIMZI_IO_REBALANCE_TEMPLATE, "true")
                    .withName(imbalanceTemplateName)
                .endMetadata()
                .editSpec()
                    .withGoals(TEMPLATE_GOALS)
                    .withSkipHardGoalCheck(true)
                .endSpec()
                .build()
        );

        KubeResourceManager.get().createResourceWithWait(
            KafkaTemplates.kafkaWithCruiseControlTunedForFastModelGeneration(testStorage.getNamespaceName(), testStorage.getClusterName(), initialReplicas)
                .editSpec()
                    .editCruiseControl()
                        // Short anomaly detection interval for fast test execution
                        .addToConfig("anomaly.detection.goals", ANOMALY_DETECTION_GOALS)
                        .addToConfig("anomaly.detection.interval.ms", "30000")
                        .withAutoRebalance(
                            new KafkaAutoRebalanceConfigurationBuilder()
                                .withMode(KafkaAutoRebalanceMode.IMBALANCE)
                                .withNewTemplate(imbalanceTemplateName)
                                .build())
                    .endCruiseControl()
                .endSpec()
                .build(),
            KafkaTopicTemplates.topic(testStorage.getNamespaceName(), testStorage.getTopicName(), testStorage.getClusterName(), 12, 3).build()
        );

        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.Idle);

        // Create scraper pod for verifying replica movement after rebalance
        LOGGER.info("Creating scraper pod for replica verification");
        KubeResourceManager.get().createResourceWithWait(
            ScraperTemplates.scraperPod(testStorage.getNamespaceName(), testStorage.getScraperName()).build()
        );

        // Scale up to 5 brokers without ADD_BROKERS mode — new brokers get no replicas,
        // creating an imbalance that CC will detect via ReplicaDistributionGoal
        LOGGER.info("Scaling Kafka brokers from {} to {} to create a replica imbalance", initialReplicas, scaledReplicas);
        KafkaNodePoolUtils.replace(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(), knp ->
            knp.getSpec().setReplicas(scaledReplicas));

        // CC detects the imbalance — operator creates the auto-rebalancing KR and transitions state
        KafkaUtils.waitUntilKafkaHasExpectedAutoRebalanceMode(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceMode.IMBALANCE);

        final String imbalanceKrName = getImbalanceKrName(testStorage.getClusterName());
        // Use KR presence as the reliable signal that the imbalance was detected
        KafkaRebalanceUtils.waitForKafkaRebalanceIsPresent(testStorage.getNamespaceName(), imbalanceKrName);

        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.Idle,
            TestConstants.GLOBAL_TIMEOUT_LONG);

        // Verify KafkaRebalance and ConfigMap are deleted after completion
        KafkaRebalanceUtils.waitForKafkaRebalanceIsDeleted(testStorage.getNamespaceName(), imbalanceKrName);
        ConfigMapUtils.waitForConfigMapIsDeleted(testStorage.getNamespaceName(), imbalanceKrName);

        // Verify auto-rebalance completed successfully: modes are null
        // Wait for modes to actually be null
        TestUtils.waitFor("auto-rebalance modes to be null after completion",
            TestConstants.GLOBAL_POLL_INTERVAL, TestConstants.GLOBAL_TIMEOUT,
            () -> {
                Kafka kafka = getKafkaCluster(testStorage.getNamespaceName(), testStorage.getClusterName());
                return kafka != null && kafka.getStatus() != null && kafka.getStatus().getAutoRebalance() != null
                    && kafka.getStatus().getAutoRebalance().getModes() == null;
            });

        // Verify replicas were actually moved to the newly scaled brokers
        // This proves CC not only proposed a rebalance but it actually executed successfully
        KafkaNodePool brokerPool = CrdClients.kafkaNodePoolClient().inNamespace(testStorage.getNamespaceName())
            .withName(testStorage.getBrokerPoolName()).get();

        List<String> allBrokerIds = new ArrayList<>();
        brokerPool.getStatus().getNodeIds().forEach(id -> allBrokerIds.add(String.valueOf(id)));

        List<String> newBrokerIds = new ArrayList<>(allBrokerIds.subList(initialReplicas, Math.min(scaledReplicas, allBrokerIds.size())));
        LOGGER.info("All broker node IDs: {}, New broker IDs after scaling: {}", allBrokerIds, newBrokerIds);

        // Get scraper pod - assume Ready state like other tests
        List<Pod> scraperPods = KubeResourceManager.get().kubeClient()
            .listPodsByPrefixInName(testStorage.getNamespaceName(), testStorage.getScraperName());
        final String scraperPodName = scraperPods.get(0).getMetadata().getName();
        LOGGER.info("Using scraper pod '{}' to verify replica placement", scraperPodName);

        // Assert that replicas actually moved to the new brokers
        KafkaTopicUtils.waitForTopicReplicasOnBrokers(testStorage.getNamespaceName(), testStorage.getTopicName(),
            scraperPodName, KafkaResources.plainBootstrapAddress(testStorage.getClusterName()),
            newBrokerIds);

        // Verify replicas are on BOTH newly added brokers (not just a subset)
        LOGGER.info("Verifying replicas on both newly added brokers: {}", newBrokerIds);
        for (String brokerId : newBrokerIds) {
            KafkaTopicUtils.waitForTopicReplicasOnBrokers(testStorage.getNamespaceName(), testStorage.getTopicName(),
                scraperPodName, KafkaResources.plainBootstrapAddress(testStorage.getClusterName()),
                List.of(brokerId));
            LOGGER.info("Confirmed replicas on broker {}", brokerId);
        }

        LOGGER.info("SUCCESS: Confirmed replicas are now distributed on newly scaled brokers {} - cluster is balanced", newBrokerIds);

        // Wait for rebalance to fully complete before testing dedup (state must be Idle, KR must be deleted)
        LOGGER.info("Waiting for auto-rebalance to reach Idle state and cleanup KR");
        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.Idle, TestConstants.GLOBAL_TIMEOUT_LONG);
        KafkaRebalanceUtils.waitForKafkaRebalanceIsDeleted(testStorage.getNamespaceName(), imbalanceKrName);

        // Test dedup behavior
        verifyDedupBehavior(testStorage.getNamespaceName(), testStorage.getClusterName(), imbalanceKrName);
    }

    @IsolatedTest
    @TestDoc(
        description = @Desc("Test that auto-rebalance on imbalance does not trigger when the operator is outside the maintenance window, " +
            "and does trigger once the cluster enters the maintenance window."),
        steps = {
            @Step(value = "Create broker and controller KafkaNodePools.", expected = "Both KafkaNodePools are successfully created."),
            @Step(value = "Create KafkaRebalance template for imbalance mode.", expected = "KafkaRebalance template is created."),
            @Step(value = "Deploy Kafka cluster with Cruise Control and imbalance auto-rebalance configured with a future maintenance window.", expected = "Kafka cluster is deployed with maintenance window set to the future."),
            @Step(value = "Scale brokers to 5 to create an imbalance.", expected = "Cluster scaled to 5 brokers; imbalance created."),
            @Step(value = "Verify auto-rebalance does NOT trigger outside the maintenance window.", expected = "State stays Idle, no imbalance KafkaRebalance is created."),
            @Step(value = "Update the maintenance window to the current time.", expected = "Maintenance window is now active."),
            @Step(value = "Verify auto-rebalance triggers within the maintenance window.", expected = "State transitions to RebalanceOnImbalance and then Idle.")
        },
        labels = {
            @Label(value = TestDocsLabels.CRUISE_CONTROL),
        }
    )
    void testAutoRebalanceOnImbalanceMaintenanceWindow() {
        final TestStorage testStorage = new TestStorage(KubeResourceManager.get().getTestContext());
        final String imbalanceTemplateName = testStorage.getClusterName() + "-imbalance-template";
        final int initialReplicas = 3;
        final int scaledReplicas = 5;

        KubeResourceManager.get().createResourceWithWait(
            KafkaNodePoolTemplates.brokerPool(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(), testStorage.getClusterName(), initialReplicas).build(),
            KafkaNodePoolTemplates.controllerPool(testStorage.getNamespaceName(), testStorage.getControllerPoolName(), testStorage.getClusterName(), initialReplicas).build()
        );

        KubeResourceManager.get().createResourceWithoutWait(
            KafkaRebalanceTemplates.kafkaRebalance(testStorage.getNamespaceName(), testStorage.getClusterName())
                .editMetadata()
                    .addToAnnotations(Annotations.ANNO_STRIMZI_IO_REBALANCE_TEMPLATE, "true")
                    .withName(imbalanceTemplateName)
                .endMetadata()
                .editSpec()
                    .withGoals(TEMPLATE_GOALS)
                    .withSkipHardGoalCheck(true)
                .endSpec()
                .build()
        );

        // Set maintenance window 2 hours in the future so it will not trigger initially
        LocalDateTime futureWindow = LocalDateTime.now(ZoneOffset.UTC).plusHours(2);
        String futureCron = "* " + futureWindow.getMinute() + " " + futureWindow.getHour() + " * * ? *";

        KubeResourceManager.get().createResourceWithWait(
            KafkaTemplates.kafkaWithCruiseControlTunedForFastModelGeneration(testStorage.getNamespaceName(), testStorage.getClusterName(), initialReplicas)
                .editSpec()
                    .addToMaintenanceTimeWindows(futureCron)
                    .editCruiseControl()
                        .addToConfig("anomaly.detection.goals", ANOMALY_DETECTION_GOALS)
                        .addToConfig("anomaly.detection.interval.ms", "30000")
                        .withAutoRebalance(
                            new KafkaAutoRebalanceConfigurationBuilder()
                                .withMode(KafkaAutoRebalanceMode.IMBALANCE)
                                .withNewTemplate(imbalanceTemplateName)
                                .build())
                    .endCruiseControl()
                .endSpec()
                .build(),
            KafkaTopicTemplates.topic(testStorage.getNamespaceName(), testStorage.getTopicName(), testStorage.getClusterName(), 12, 3).build()
        );

        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.Idle);

        LOGGER.info("Scaling Kafka brokers from {} to {} to create a replica imbalance", initialReplicas, scaledReplicas);
        KafkaNodePoolUtils.replace(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(), knp ->
            knp.getSpec().setReplicas(scaledReplicas));

        // Wait for scaled brokers to be ready
        LOGGER.info("Waiting for scaled brokers to stabilize");
        KafkaUtils.waitForKafkaReady(testStorage.getNamespaceName(), testStorage.getClusterName());

        final String imbalanceKrName = getImbalanceKrName(testStorage.getClusterName());

        // Verify CO detected the violation but was blocked by maintenance window (from logs)
        verifyClusterOperatorBlockedByMaintenanceWindow();

        // Now verify auto-rebalance does NOT trigger outside maintenance window
        // Window is in the future, so operator should block the trigger even though CC detects the violation
        // Monitor entire period to ensure window blocking works throughout
        LOGGER.info("Verifying auto-rebalance does not trigger outside maintenance window (continuous monitoring)");
        int[] windowStableCount = {0};
        boolean[] previousWindowState = {true};  // Track if previous state was Idle + no KR

        TestUtils.waitFor("state to stay Idle throughout maintenance window blocking period",
            TestConstants.GLOBAL_POLL_INTERVAL, 150_000,  // 150s to account for API latency for 90+ polls
            () -> {
                try {
                    KafkaAutoRebalanceState state = getAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName());
                    KafkaRebalance imbalanceKr = getKafkaRebalance(testStorage.getNamespaceName(), imbalanceKrName);

                    // Verify state is Idle AND no KR exists
                    boolean currentWindowState = KafkaAutoRebalanceState.Idle.equals(state) && imbalanceKr == null;

                    if (currentWindowState && currentWindowState == previousWindowState[0]) {
                        int stableCount = windowStableCount[0]++;
                        LOGGER.debug("Window block: state stable (Idle, no KR) after {} polls", stableCount);
                        if (stableCount >= 90) {
                            LOGGER.info("Window block check passed: state remained stable (Idle, no KR) for entire 90s observation period ({} polls)", stableCount);
                            return true;
                        }
                        return false;  // Keep polling to verify complete stability period
                    }

                    // State changed, reset counter (rebalance was triggered)
                    LOGGER.warn("Window block: state changed during monitoring at poll {} - trigger was NOT blocked", windowStableCount[0]);
                    windowStableCount[0] = 0;
                    previousWindowState[0] = currentWindowState;
                    return false;
                } catch (Exception e) {
                    LOGGER.debug("Window block check exception: {}", e.getMessage());
                    windowStableCount[0] = 0;
                    previousWindowState[0] = false;
                    return false;
                }
            });
        LOGGER.info("Confirmed: Maintenance window is blocking auto-rebalance trigger");

        // Update maintenance window to match every minute (unbounded time window)
        // This avoids the hour-boundary edge case: Quartz expression "* * * * * ? *" matches every second
        // We switch from "blocked by future window" to "allowed by any-time window" and verify trigger now works
        String activeCron = "* * * * * ? *";  // Every second, matches regardless of hour
        LOGGER.info("Updating maintenance window to always-active: {}", activeCron);
        CrdClients.kafkaClient().inNamespace(testStorage.getNamespaceName()).withName(testStorage.getClusterName())
            .edit(k -> {
                k.getSpec().setMaintenanceTimeWindows(List.of(activeCron));
                return k;
            });

        // Wait for Kafka to be ready after window update before checking for rebalance mode change
        LOGGER.info("Waiting for cluster to stabilize after maintenance window update");
        KafkaUtils.waitForKafkaReady(testStorage.getNamespaceName(), testStorage.getClusterName());

        // Now the window is satisfied — rebalance should trigger
        KafkaUtils.waitUntilKafkaHasExpectedAutoRebalanceMode(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceMode.IMBALANCE);
        KafkaRebalanceUtils.waitForKafkaRebalanceIsPresent(testStorage.getNamespaceName(), imbalanceKrName);

        // Wait for rebalance to complete
        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.Idle);
        KafkaRebalanceUtils.waitForKafkaRebalanceIsDeleted(testStorage.getNamespaceName(), imbalanceKrName);
    }

    @IsolatedTest
    @TestDoc(
        description = @Desc("Test crash recovery: when the operator is restarted while a KafkaRebalance resource is in a non-terminal state " +
            "(e.g., PendingProposal, ProposalReady), the operator resumes monitoring and continues the rebalance to completion."),
        steps = {
            @Step(value = "Create broker and controller KafkaNodePools.", expected = "Both KafkaNodePools are successfully created."),
            @Step(value = "Create KafkaRebalance template for imbalance mode.", expected = "KafkaRebalance template is created."),
            @Step(value = "Deploy Kafka cluster with Cruise Control and imbalance auto-rebalance configured.", expected = "Kafka cluster is deployed."),
            @Step(value = "Scale brokers to 5 to create an imbalance — operator transitions to RebalanceOnImbalance.", expected = "Auto-rebalance state is RebalanceOnImbalance and imbalance KR is created."),
            @Step(value = "Wait for KafkaRebalance to reach non-terminal state (PendingProposal or ProposalReady).", expected = "KafkaRebalance is in one of the non-terminal states."),
            @Step(value = "Simulate operator crash by deleting the operator pod.", expected = "Operator pod is deleted and restarted by the Deployment."),
            @Step(value = "Wait for the operator to restart.", expected = "Operator pod is running again."),
            @Step(value = "Verify operator finds existing KafkaRebalance and resumes monitoring.", expected = "Operator resumes from current KafkaRebalance state."),
            @Step(value = "Wait for the rebalance to complete.", expected = "Auto-rebalance state returns to Idle and KafkaRebalance is deleted.")
        },
        labels = {
            @Label(value = TestDocsLabels.CRUISE_CONTROL),
        }
    )
    void testAutoRebalanceOnImbalanceCrashRecovery() {
        final TestStorage testStorage = new TestStorage(KubeResourceManager.get().getTestContext());
        final String imbalanceTemplateName = testStorage.getClusterName() + "-imbalance-template";
        final int initialReplicas = 3;
        final int scaledReplicas = 5;

        KubeResourceManager.get().createResourceWithWait(
            KafkaNodePoolTemplates.brokerPool(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(), testStorage.getClusterName(), initialReplicas).build(),
            KafkaNodePoolTemplates.controllerPool(testStorage.getNamespaceName(), testStorage.getControllerPoolName(), testStorage.getClusterName(), initialReplicas).build()
        );

        KubeResourceManager.get().createResourceWithoutWait(
            KafkaRebalanceTemplates.kafkaRebalance(testStorage.getNamespaceName(), testStorage.getClusterName())
                .editMetadata()
                    .addToAnnotations(Annotations.ANNO_STRIMZI_IO_REBALANCE_TEMPLATE, "true")
                    .withName(imbalanceTemplateName)
                .endMetadata()
                .editSpec()
                    .withGoals(TEMPLATE_GOALS)
                    .withSkipHardGoalCheck(true)
                .endSpec()
                .build()
        );

        KubeResourceManager.get().createResourceWithWait(
            KafkaTemplates.kafkaWithCruiseControlTunedForFastModelGeneration(testStorage.getNamespaceName(), testStorage.getClusterName(), initialReplicas)
                .editSpec()
                    .editCruiseControl()
                        .addToConfig("anomaly.detection.goals", ANOMALY_DETECTION_GOALS)
                        .addToConfig("anomaly.detection.interval.ms", "30000")
                        .withAutoRebalance(
                            new KafkaAutoRebalanceConfigurationBuilder()
                                .withMode(KafkaAutoRebalanceMode.IMBALANCE)
                                .withNewTemplate(imbalanceTemplateName)
                                .build())
                    .endCruiseControl()
                .endSpec()
                .build(),
            KafkaTopicTemplates.topic(testStorage.getNamespaceName(), testStorage.getTopicName(), testStorage.getClusterName(), 12, 3).build()
        );

        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.Idle);

        // Set maintenance window to always-active so auto-rebalance can trigger
        // Using "* * * * * ? *" (every second) avoids hour-boundary timing issues
        String activeCron = "* * * * * ? *";
        LOGGER.info("Setting maintenance window to always-active for auto-rebalance: {}", activeCron);
        CrdClients.kafkaClient().inNamespace(testStorage.getNamespaceName()).withName(testStorage.getClusterName())
            .edit(k -> {
                k.getSpec().setMaintenanceTimeWindows(List.of(activeCron));
                return k;
            });

        LOGGER.info("Scaling Kafka brokers from {} to {} to create a replica imbalance", initialReplicas, scaledReplicas);
        KafkaNodePoolUtils.replace(testStorage.getNamespaceName(), testStorage.getBrokerPoolName(), knp ->
            knp.getSpec().setReplicas(scaledReplicas));

        // Wait until imbalance is detected and KR is created (now that maintenance window is active)
        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.RebalanceOnImbalance);
        final String imbalanceKrName = getImbalanceKrName(testStorage.getClusterName());
        KafkaRebalanceUtils.waitForKafkaRebalanceIsPresent(testStorage.getNamespaceName(), imbalanceKrName);

        // Wait for KafkaRebalance to reach a valid non-terminal state before triggering crash
        LOGGER.info("Waiting for KafkaRebalance to progress beyond initial creation state");
        KafkaRebalanceUtils.waitForKafkaRebalanceCustomResourceState(testStorage.getNamespaceName(), imbalanceKrName, KafkaRebalanceState.ProposalReady);

        // Verify KR exists before operator crash (we already confirmed it's ProposalReady on line 495)
        LOGGER.info("Verifying KafkaRebalance exists before crashing operator");
        KafkaRebalance krBeforeCrash = getKafkaRebalance(testStorage.getNamespaceName(), imbalanceKrName);
        assertThat("KafkaRebalance must exist before operator crash", krBeforeCrash, notNullValue());

        // Simulate operator crash by deleting the operator pod while KR exists in non-terminal state
        final String operatorNamespace = SetupClusterOperator.getInstance().getOperatorNamespace();
        final String operatorDeploymentName = SetupClusterOperator.getInstance().getOperatorDeploymentName();
        final Map<String, String> operatorSnapshot = DeploymentUtils.depSnapshot(operatorNamespace, operatorDeploymentName);

        LOGGER.info("Simulating operator crash by deleting operator pod (KR exists in non-terminal state)");
        List<Pod> operatorPods = KubeResourceManager.get().kubeClient().listPodsByPrefixInName(operatorNamespace, operatorDeploymentName);
        operatorPods.forEach(pod -> KubeResourceManager.get().deleteResourceWithoutWait(pod));

        DeploymentUtils.waitTillDepHasRolled(operatorNamespace, operatorDeploymentName, 1, operatorSnapshot);
        LOGGER.info("Operator restarted successfully");

        // Verify crash recovery: Accept both outcomes (Issue #6)
        // Either KR still exists (recovery in progress) OR state is Idle + KR deleted (recovery completed)
        LOGGER.info("Verifying operator recovered and either resumed or completed the rebalance");
        KafkaRebalance krAfterRestart = getKafkaRebalance(testStorage.getNamespaceName(), imbalanceKrName);
        Kafka kafkaAfterRestart = getKafkaCluster(testStorage.getNamespaceName(), testStorage.getClusterName());

        boolean krExists = krAfterRestart != null;
        boolean isIdleAndNoKr = KafkaAutoRebalanceState.Idle.equals(kafkaAfterRestart.getStatus().getAutoRebalance().getState()) && krAfterRestart == null;

        assertThat("Recovery must result in either KR still exists OR (Idle + KR deleted)",
            krExists || isIdleAndNoKr);

        if (krExists) {
            LOGGER.info("Recovery path: KR still exists, operator is resuming the rebalance");
        } else {
            LOGGER.info("Recovery path: Rebalance completed during operator downtime, state is Idle and KR was cleaned up");
        }

        // Wait for rebalance to complete — operator should continue the rebalancing from where it left off
        // Don't assert on RebalanceOnImbalance after restart, as the state may have already progressed during the reconcile
        LOGGER.info("Waiting for rebalance to complete after operator recovery");
        KafkaUtils.waitUntilKafkaHasAutoRebalanceState(testStorage.getNamespaceName(), testStorage.getClusterName(), KafkaAutoRebalanceState.Idle);
        KafkaRebalanceUtils.waitForKafkaRebalanceIsDeleted(testStorage.getNamespaceName(), imbalanceKrName);
    }

    private String getImbalanceKrName(String clusterName) {
        return KafkaResources.autoRebalancingKafkaRebalanceResourceName(clusterName, KafkaAutoRebalanceMode.IMBALANCE);
    }

    private Kafka getKafkaCluster(String namespaceName, String clusterName) {
        return CrdClients.kafkaClient().inNamespace(namespaceName).withName(clusterName).get();
    }

    private KafkaRebalance getKafkaRebalance(String namespaceName, String resourceName) {
        return CrdClients.kafkaRebalanceClient().inNamespace(namespaceName).withName(resourceName).get();
    }

    private KafkaAutoRebalanceState getAutoRebalanceState(String namespaceName, String clusterName) {
        Kafka kafka = getKafkaCluster(namespaceName, clusterName);
        return kafka.getStatus().getAutoRebalance().getState();
    }

    private void verifyCruiseControlDetectedViolation(String namespaceName) {
        LOGGER.info("Verifying Cruise Control has detected the goal violation");
        TestUtils.waitFor("Cruise Control detects goal violation",
            TestConstants.GLOBAL_POLL_INTERVAL, 150_000,  // 150s: account for metric collection + anomaly detection cycles
            () -> {
                try {
                    String stateResponse = CruiseControlUtils.callApi(
                        namespaceName,
                        CruiseControlUtils.HttpMethod.GET,
                        CruiseControlUtils.Scheme.HTTP,
                        CruiseControlUtils.CRUISE_CONTROL_DEFAULT_PORT,
                        "/state",
                        ""
                    ).getResponseText();
                    return stateResponse.contains("\"recentGoalViolations\"") && !stateResponse.contains("\"recentGoalViolations\":[]");
                } catch (Exception e) {
                    LOGGER.debug("CC state check failed: {}", e.getMessage());
                    return false;
                }
            });
        LOGGER.info("Confirmed: Cruise Control has detected the goal violation");
    }

    private void verifyDedupBehavior(String namespaceName, String clusterName, String imbalanceKrName) {
        LOGGER.info("Verifying auto-rebalance does not trigger again after completion (dedup check)");
        int[] dedupStableCount = {0};
        boolean[] previousDedupState = {true};  // Track if previous state was Idle + no KR

        TestUtils.waitFor("state to stay Idle and no second KR throughout 120s (dedup)",
            TestConstants.GLOBAL_POLL_INTERVAL, 150_000,  // 150s timeout to ensure 120+ polls complete
            () -> {
                Kafka kafkaCheck = getKafkaCluster(namespaceName, clusterName);
                KafkaRebalance secondKr = getKafkaRebalance(namespaceName, imbalanceKrName);

                boolean currentDedupState = KafkaAutoRebalanceState.Idle.equals(kafkaCheck.getStatus().getAutoRebalance().getState()) && secondKr == null;

                if (currentDedupState && currentDedupState == previousDedupState[0]) {
                    int stableCount = dedupStableCount[0]++;
                    LOGGER.debug("Dedup: state stable (Idle, no KR) after {} polls", stableCount);
                    if (stableCount >= 120) {
                        LOGGER.info("Dedup check passed: state remained stable (Idle, no KR) for entire 120s period ({} polls)", stableCount);
                        return true;
                    }
                    return false;
                }

                LOGGER.warn("Dedup: state changed during monitoring at poll {} - second rebalance triggered", dedupStableCount[0]);
                dedupStableCount[0] = 0;
                previousDedupState[0] = currentDedupState;
                return false;
            });
    }

    private void verifyClusterOperatorBlockedByMaintenanceWindow() {
        LOGGER.info("Verifying Cluster Operator blocked the trigger due to maintenance window");
        TestUtils.waitFor("Cluster Operator detects and blocks trigger due to maintenance window",
            TestConstants.GLOBAL_POLL_INTERVAL, TestConstants.CRUISE_CONTROL_MODEL_GENERATION_WAIT,
            () -> {
                String operatorNamespace = SetupClusterOperator.getInstance().getOperatorNamespace();
                String operatorDeploymentName = SetupClusterOperator.getInstance().getOperatorDeploymentName();
                String clusterOperatorPodName = DeploymentUtils.depSnapshot(operatorNamespace, operatorDeploymentName)
                    .keySet().stream().findFirst().orElse("");
                try {
                    String logs = KubeResourceManager.get().kubeClient()
                        .getLogsFromContainer(operatorNamespace, clusterOperatorPodName, "strimzi-cluster-operator");
                    // Check if operator logged that violation was detected but deferred due to window
                    return logs.contains("auto-rebalance on imbalance is deferred");
                } catch (Exception e) {
                    LOGGER.debug("Failed to check operator logs: {}", e.getMessage());
                    return false;
                }
            });
        LOGGER.info("Confirmed: Cluster Operator blocked the trigger due to maintenance window");
    }

    @BeforeAll
    void setup() {
        SetupClusterOperator.getInstance().withDefaultConfiguration().install();
    }
}
