/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.resource;

import io.fabric8.kubernetes.api.model.ContainerStatusBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodConditionBuilder;
import io.fabric8.kubernetes.api.model.PodStatus;
import io.fabric8.kubernetes.api.model.PodStatusBuilder;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.strimzi.api.kafka.model.kafka.KafkaResources;
import io.strimzi.kafka.config.model.Scope;
import io.strimzi.operator.cluster.KafkaVersionTestUtils;
import io.strimzi.operator.cluster.ResourceUtils;
import io.strimzi.operator.cluster.model.NodeRef;
import io.strimzi.operator.cluster.model.RestartReason;
import io.strimzi.operator.cluster.model.RestartReasons;
import io.strimzi.operator.cluster.operator.assembly.ReconcilerUtils;
import io.strimzi.operator.cluster.operator.resource.events.KubernetesRestartEventPublisher;
import io.strimzi.operator.cluster.operator.resource.kubernetes.PodOperator;
import io.strimzi.operator.common.AdminClientProvider;
import io.strimzi.operator.common.BackOff;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.auth.Identity;
import io.strimzi.operator.common.model.Labels;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static java.util.Collections.emptyList;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("checkstyle:ClassFanOutComplexity")
public class KafkaRollerTest {
    private static final String CLUSTER = "c";
    private static final String CONFIG_NAME = "compression.type";
    private static final String CONFIG_VALUE = "gzip";
    // The desired config of every node. The nodes' current config is the same, so there is nothing to reconfigure.
    private static final String DESIRED_CONFIG = CONFIG_NAME + "=" + CONFIG_VALUE;

    @Test
    public void testRollsControllersAndCombinedThenActiveControllerThenBrokers() {
        int activeController = 4;
        Set<NodeRef> nodes = createNodes(
                broker(0), broker(1), broker(2),
                controller(3), controller(4), controller(5),
                combined(6), combined(7));

        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(activeController, List.of(3, 4, 5, 6, 7));

        createRoller(nodes, pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(3, 5, 6, 7, 4, 0, 1, 2)));
        // The broker and the controller admin clients are both created and have to be closed
        verify(admin, times(2)).close(any(Duration.class));
    }

    @Test
    public void testRollsWithDisconnectedNodeIds() {
        Set<NodeRef> nodes = createNodes(
                broker(10), broker(200),
                controller(30), controller(400),
                combined(500));

        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(30, List.of(30, 400, 500));

        createRoller(nodes, pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(400, 500, 30, 10, 200)));
    }

    @Test
    public void testRollsUnreadyNodesFirst() {
        Set<NodeRef> nodes = createNodes(broker(0), broker(1),
                controller(2), controller(3), controller(4),
                combined(5), combined(6));

        MockPodOperator pods = new MockPodOperator().unready(1, 3, 6);
        Admin admin = mockAdmin(4, List.of(2, 3, 4, 5, 6));

        createRoller(nodes, pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(6, 3, 2, 5, 4, 1, 0)));
    }

    @Test
    public void testNodeNotReadyAfterRestartAbortsRolling() {
        Set<NodeRef> nodes = createNodes(controller(0), controller(1), controller(2), broker(3), broker(4));

        MockPodOperator pods = new MockPodOperator().notReadyAfterRestart(1);
        Admin admin = mockAdmin(2, List.of(0, 1, 2));

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(nodes, pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.FatalProblem.class));
        assertThat(e.getCause().getMessage(), is("Error while waiting for restarted pod c-controllers-1 to become ready"));
        // Controller 0 was restarted and controller 1 failed. Controller 2 and the brokers were never restarted.
        assertThat(pods.restarted(), is(List.of(0, 1)));
        // Only the controller admin client was created, as the brokers were never reached, and it is closed on failure
        verify(admin).close(any(Duration.class));
    }

    @Test
    public void testNonRestartedNodeNeverReadyAbortsRolling() {
        Set<NodeRef> nodes = createNodes(controller(0), controller(1), controller(2), broker(3));
        MockPodOperator pods = new MockPodOperator().neverReady(1);
        Admin admin = mockAdmin(2, List.of(0, 1, 2));

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(nodes, pods.operator(), admin)
                        .rollingRestart(pod -> ReconcilerUtils.getPodIndexFromPodName(pod.getMetadata().getName()) == 1
                                ? RestartReasons.empty()
                                : RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.FatalProblem.class));
        assertThat(e.getCause().getMessage(), is("Error while waiting for non-restarted pod c-controllers-1 to become ready"));
        assertThat(pods.restarted(), is(List.of()));
        // Only the controller admin client was created, and it is closed on failure
        verify(admin).close(any(Duration.class));
    }

    @Test
    public void testNonExistingPodIsSkipped() {
        NodeRef node0 = broker(0);
        NodeRef node1 = broker(1);
        MockPodOperator pods = new MockPodOperator();
        PodOperator podOps = pods.operator();
        doReturn(null).when(podOps).get(anyString(), eq(node0.podName()));
        Admin admin = mockAdmin(1, List.of());

        createRoller(createNodes(node0, node1), podOps, admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(1)));
    }


    private static Stream<Arguments> adminClientCreationFailures() {
        return Stream.of(
                Arguments.of("controller nodes, controller admin client fails", createNodes(controller(0), controller(1), controller(2)), true),
                Arguments.of("broker nodes, broker admin client fails", createNodes(broker(0), broker(1), broker(2)), false),
                Arguments.of("combined nodes, controller admin client fails", createNodes(combined(0), combined(1), combined(2)), true),
                Arguments.of("combined nodes, broker admin client fails", createNodes(combined(0), combined(1), combined(2)), false));
    }

    /**
     * Admin client is mocked with failure for different node roles
     *
     * @param description               Description of the case, used as the name of the test
     * @param nodes                     The nodes in the cluster
     * @param controllerClientFails     Whether it is the controller or the broker Admin client that cannot be created
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("adminClientCreationFailures")
    public void testNodeIsRestartedWhenAdminClientCannotBeCreated(String description, Set<NodeRef> nodes, boolean controllerClientFails) {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(0, List.of(0, 1, 2));
        AdminClientProvider adminClientProvider = mock(AdminClientProvider.class);
        if (controllerClientFails) {
            when(adminClientProvider.createControllerAdminClient(any(), any(), any())).thenThrow(new RuntimeException("Test exception"));
            when(adminClientProvider.createAdminClient(any(), any(), any())).thenReturn(admin);
        } else {
            when(adminClientProvider.createAdminClient(any(), any(), any())).thenThrow(new RuntimeException("Test exception"));
            when(adminClientProvider.createControllerAdminClient(any(), any(), any())).thenReturn(admin);
        }

        // Starts with empty restart reasons and KafkaRoller adds one because of the failure.
        Map<String, RestartReasons> reasons = new HashMap<>();
        createRoller(nodes, pods.operator(), adminClientProvider, DESIRED_CONFIG)
                .rollingRestart(pod -> {
                    RestartReasons podReasons = RestartReasons.empty();
                    reasons.put(pod.getMetadata().getName(), podReasons);
                    return podReasons;
                })
                .toCompletableFuture().join();

        // The restart is forced, so the active controller is not deferred and the nodes are rolled in order
        assertThat(pods.restarted(), is(List.of(0, 1, 2)));
        nodes.forEach(node ->
                assertThat(reasons.get(node.podName()).getReasons(), is(Set.of(RestartReason.POD_UNRESPONSIVE))));
    }

    @Test
    public void testGettingPodFailsWithKubernetesClientException() {
        MockPodOperator pods = new MockPodOperator();
        PodOperator podOps = pods.operator();
        doThrow(new KubernetesClientException("API server error")).when(podOps).get(any(), any());
        Admin admin = mockAdmin(0, List.of());

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(broker(0)), podOps, admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.UnforceableProblem.class));
        assertThat(e.getCause().getMessage(), is("Error getting pod c-brokers-0"));
        assertThat(pods.restarted(), is(List.of()));
    }

    @Test
    public void testInitKafkaAgentClientFails() {
        MockPodOperator pods = new MockPodOperator().neverReady(0);
        Admin admin = mockAdmin(0, List.of());
        KafkaAgentClientProvider agentClientProvider = mock(KafkaAgentClientProvider.class);
        when(agentClientProvider.createKafkaAgentClient(any(), any())).thenThrow(new RuntimeException("Agent init error"));

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(broker(0)), pods.operator(), ResourceUtils.adminClientProvider(admin), DESIRED_CONFIG,
                        agentClientProvider, mock(KubernetesRestartEventPublisher.class))
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.FatalProblem.class));
        assertThat(e.getCause().getMessage(), is("Failed to initialise KafkaAgentClient"));
        assertThat(pods.restarted(), is(List.of()));
    }

    @Test
    public void testRollingFailsWhenActiveControllerCannotBeDetermined() {
        Set<NodeRef> nodes = createNodes(controller(0), controller(1), controller(2), broker(3));

        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(2, List.of(0, 1, 2));
        KafkaFutureImpl<QuorumInfo> failedQuorumInfo = new KafkaFutureImpl<>();
        failedQuorumInfo.completeExceptionally(new RuntimeException("Test exception"));
        DescribeMetadataQuorumResult failedQuorumResult = mock(DescribeMetadataQuorumResult.class);
        when(failedQuorumResult.quorumInfo()).thenReturn(failedQuorumInfo);
        when(admin.describeMetadataQuorum()).thenReturn(failedQuorumResult);

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(nodes, pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.UnforceableProblem.class));
        assertThat(e.getCause().getMessage(), is("An error while trying to determine the active controller"));
        assertThat(pods.restarted(), is(List.of()));
    }

    @Test
    public void testRollingSucceedsWhenAdminClientsCannotBeClosed() {
        Set<NodeRef> nodes = createNodes(controller(0), controller(1), broker(2));

        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(1, List.of(0, 1));
        doThrow(new RuntimeException("Test exception")).when(admin).close(any(Duration.class));

        createRoller(nodes, pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(0, 1, 2)));
        // Both the broker and the controller admin clients were closed, even though closing the first one failed
        verify(admin, times(2)).close(any(Duration.class));
    }

    @Test
    public void testControllerNotInitiallyRollable() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(2, List.of(0, 1, 2));
        // Controller 1 has fallen behind the active controller.
        // controllers 0 and 2 cannot be restarted while controller 1 is behind.
        mockLaggingController(admin, () -> pods.restarted().isEmpty(), 2, List.of(0, 1, 2), 1);

        createRoller(createNodes(controller(0), controller(1), controller(2)), pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();
        // Once 1 (the lagging controller) is restarted and caught up, the other controllers can be restarted
        assertThat(pods.restarted(), is(List.of(1, 0, 2)));
    }

    @Test
    public void testCombinedNotInitiallyRollableBecauseOfQuorum() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(2, List.of(0, 1, 2));
        // Controller 1 has fallen behind the active controller.
        // controllers 0 and 2 cannot be restarted while controller 1 is behind.
        mockLaggingController(admin, () -> pods.restarted().isEmpty(), 2, List.of(0, 1, 2), 1);

        createRoller(createNodes(combined(0), combined(1), combined(2)), pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        // Once 1 (the lagging controller) is restarted and caught up, the other controllers can be restarted
        assertThat(pods.restarted(), is(List.of(1, 0, 2)));
    }

    @Test
    public void testControllersRollableWithMajorityOfQuorum() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin =  mockAdmin(2, List.of(0, 1, 2, 3, 4));
        // Controller 1 is behind the active controller and never catches up
        mockLaggingController(admin, () -> true, 2, List.of(0, 1, 2, 3, 4), 1);

        createRoller(createNodes(controller(0), controller(1), controller(2), controller(3), controller(4)),
                pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(0, 1, 3, 4, 2)));
    }

    @Test
    public void testControllersNeverRollable() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin =  mockAdmin(2, List.of(0, 1, 2));
        // Controller 1 is behind the active controller and never catches up
        mockLaggingController(admin, () -> true, 2, List.of(0, 1, 2), 1);

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(controller(0), controller(1), controller(2)), pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.UnforceableProblem.class));
        assertThat(e.getCause().getMessage(), is("Pod c-controllers-0 cannot be updated right now."));
        // Only 1 (the lagging controller) is restarted.
        assertThat(pods.restarted(), is(List.of(1)));
    }

    @Test
    public void testCombinedNeverRollableBecauseOfQuorum() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(2, List.of(0, 1, 2));
        mockLaggingController(admin, () -> true, 2, List.of(0, 1, 2), 1);

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(combined(0), combined(1), combined(2)), pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.UnforceableProblem.class));
        assertThat(e.getCause().getMessage(), is("Pod c-combined-0 cannot be updated right now."));
        // Only 1 (the lagging controller) is restarted.
        assertThat(pods.restarted(), is(List.of(1)));
    }

    /**
     * Makes one controller fall behind the active controller for as long as the given condition holds. A majority of
     * controllers is then only caught up if the lagging controller itself is the one being restarted, so any other
     * controller cannot be rolled in the meantime.
     */
    private static void mockLaggingController(Admin admin, BooleanSupplier lagging, int activeController, Collection<Integer> controllerIds, int laggingId) {
        when(admin.describeMetadataQuorum()).thenAnswer(invocation -> {
            List<QuorumInfo.ReplicaState> voters = controllerIds.stream()
                    .map(id -> {
                        QuorumInfo.ReplicaState voter = mock(QuorumInfo.ReplicaState.class);
                        when(voter.replicaId()).thenReturn(id);
                        if (id == laggingId && lagging.getAsBoolean()) {
                            // the given controller is lagging by 3000 (the default timeout is 2000) as long as the given condition holds
                            when(voter.lastCaughtUpTimestamp()).thenReturn(OptionalLong.of(7000L));
                        } else {
                            when(voter.lastCaughtUpTimestamp()).thenReturn(OptionalLong.of(10000L));
                        }
                        return voter;
                    })
                    .toList();

            QuorumInfo quorumInfo = mock(QuorumInfo.class);
            when(quorumInfo.leaderId()).thenReturn(activeController);
            when(quorumInfo.voters()).thenReturn(voters);
            DescribeMetadataQuorumResult quorumResult = mock(DescribeMetadataQuorumResult.class);
            when(quorumResult.quorumInfo()).thenReturn(KafkaFuture.completedFuture(quorumInfo));
            return quorumResult;
        });
    }

    @Test
    public void testCombinedNotInitiallyRollableBecauseOfAvailability() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(1, List.of(0, 1, 2));
        mockUnderReplicatedTopic(admin, () -> pods.restarted().isEmpty());

        createRoller(createNodes(combined(0), combined(1), combined(2)), pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(2, 0, 1)));
    }

    @Test
    public void testBrokerNotInitiallyRollable() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(3, List.of());
        mockUnderReplicatedTopic(admin, () -> pods.restarted().isEmpty());

        createRoller(createNodes(broker(0), broker(1), broker(2)), pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(2, 0, 1)));
    }

    @Test
    public void testBrokerNeverRollable() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(3, List.of());
        // Broker 0 is in the in-sync replicas of a topic that has no more in-sync
        mockUnderReplicatedTopic(admin, () -> true);

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(broker(0), broker(1), broker(2)), pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.UnforceableProblem.class));
        assertThat(e.getCause().getMessage(), is("Pod c-brokers-0 cannot be updated right now."));
        // The other brokers have no replicas of the topic
        assertThat(pods.restarted(), is(List.of(2)));
    }

    @Test
    public void testCombinedNeverRollableBecauseOfAvailability() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(1, List.of(0, 1, 2));
        mockUnderReplicatedTopic(admin, () -> true);

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(combined(0), combined(1), combined(2)), pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.UnforceableProblem.class));
        assertThat(e.getCause().getMessage(), is("Pod c-combined-0 cannot be updated right now."));
        assertThat(pods.restarted(), is(List.of(2)));
    }


    /**
     * Adds a topic that has broker 0, 1 and 2 in its replicas, but 0 and 1 in its in-sync replicas,
     * which is the minimum number of in-sync replicas.
     * Restarting the broker 0 or 1 would drop the topic below the minimum, so they cannot be rolled
     * for as long as the given condition holds. Since 2 is out of sync anyway, it can be rolled.
     */
    private static void mockUnderReplicatedTopic(Admin admin, BooleanSupplier underReplicated) {
        ListTopicsResult listTopicsResult = mock(ListTopicsResult.class);
        when(listTopicsResult.names()).thenReturn(KafkaFuture.completedFuture(Set.of("t")));
        when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(listTopicsResult);

        when(admin.describeTopics(anyCollection())).thenAnswer(invocation -> {
            List<Node> replicas = List.of(new Node(0, "host", 9092), new Node(1, "host", 9092), new Node(2, "host", 9092));
            List<Node> isr = underReplicated.getAsBoolean() ? replicas.subList(0, 2) : replicas;
            TopicDescription topic = new TopicDescription("t", false, List.of(new TopicPartitionInfo(0, replicas.getFirst(), replicas, isr)));
            DescribeTopicsResult result = mock(DescribeTopicsResult.class);
            when(result.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of("t", topic)));
            return result;
        });
    }

    private static Stream<Arguments> nodesInRecoveryState() {
        return Stream.of(
                Arguments.of("broker node is in recovery state", createNodes(broker(0), broker(1), broker(2))),
                Arguments.of("combined node is in recovery state", createNodes(combined(0), combined(1), combined(2))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("nodesInRecoveryState")
    public void testNodeInLogRecoveryIsNotRolled(String description, Set<NodeRef> nodes) {
        MockPodOperator pods = new MockPodOperator().neverReady(0);
        BrokerState recovery = new BrokerState(2, Map.of("remainingLogsToRecover", 10, "remainingSegmentsToRecover", 100));

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(nodes, pods.operator(), mockAdmin(2, List.of(0, 1, 2)), mockKafkaAgent(recovery))
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.UnforceableProblem.class));
        assertThat(e.getCause().getMessage(), is("Pod " + nodes.stream().filter(n -> n.nodeId() == 0).findFirst().orElseThrow().podName()
                + " is not ready because the Kafka node is performing log recovery. There are 10 logs and 100 segments left to recover."));
        assertThat(pods.restarted(), is(List.of(1, 2)));
    }

    @Test
    public void testNotReadyBrokerInRunningStateIsRolled() {
        MockPodOperator pods = new MockPodOperator().neverReady(0);
        BrokerState running = new BrokerState(3, null);

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(broker(0), broker(1)), pods.operator(), mockAdmin(2, List.of()), mockKafkaAgent(running))
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.FatalProblem.class));
        assertThat(e.getCause().getMessage(), is("Error while waiting for restarted pod c-brokers-0 to become ready"));
        assertThat(pods.restarted(), is(List.of(0)));
    }

    @Test
    public void testNotReadyBrokerWhoseStateCannotBeReadIsRolled() {
        MockPodOperator pods = new MockPodOperator().neverReady(0);
        BrokerState unreadable = new BrokerState(-1, null);

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(createNodes(broker(0), broker(1)), pods.operator(), mockAdmin(2, List.of()), mockKafkaAgent(unreadable))
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.FatalProblem.class));
        assertThat(e.getCause().getMessage(), is("Error while waiting for restarted pod c-brokers-0 to become ready"));
        assertThat(pods.restarted(), is(List.of(0)));
    }

    @Test
    public void testRollingFailsWhenReadinessCannotBeChecked() {
        Set<NodeRef> nodes = createNodes(controller(0), broker(1));

        MockPodOperator pods = new MockPodOperator().readinessCheckFails(0, new KubernetesClientException("Failed"));
        Admin admin = mockAdmin(0, List.of(0));

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(nodes, pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KubernetesClientException.class));
        assertThat(e.getCause().getMessage(), is("Failed"));
        assertThat(pods.restarted(), is(List.of()));
    }

    /**
     * Tests with different pod stuck statuses
     *
     * @param description   Description of the way the pod is stuck, used as the name of the test
     * @param status        Status of the stuck pod
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("stuckPodStatuses")
    public void testStuckPodAbortsRolling(String description, PodStatus status) {
        Set<NodeRef> nodes = createNodes(controller(0), broker(1));

        MockPodOperator pods = new MockPodOperator().withStatus(0, status);
        Admin admin = mockAdmin(0, List.of(0));

        CompletionException e = assertThrows(CompletionException.class, () ->
                createRoller(nodes, pods.operator(), admin)
                        .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                        .toCompletableFuture().join());

        assertThat(e.getCause(), instanceOf(KafkaRoller.FatalProblem.class));
        assertThat(e.getCause().getMessage(), is("Pod is unschedulable or is not starting"));
        assertThat(pods.restarted(), is(List.of()));
    }

    private static Stream<Arguments> stuckPodStatuses() {
        return Stream.of(
                waitingContainer("CrashLoopBackOff"),
                waitingContainer("ImagePullBackOff"),
                waitingContainer("ContainerCreating"),
                waitingContainer("InvalidImageName"),
                Arguments.of("Pending and unschedulable", new PodStatusBuilder()
                        .withPhase("Pending")
                        .withConditions(new PodConditionBuilder()
                                .withType("PodScheduled")
                                .withStatus("False")
                                .withReason("Unschedulable")
                                .build())
                        .build()));
    }

    private static Arguments waitingContainer(String reason) {
        return Arguments.of("Kafka container waiting: " + reason, new PodStatusBuilder()
                .withContainerStatuses(new ContainerStatusBuilder()
                        .withName("kafka")
                        .withNewState()
                        .withNewWaiting()
                        .withReason(reason)
                        .endWaiting()
                        .endState()
                        .build())
                .build());
    }

    /**
     * Tests with different pod stuck statuses
     *
     * @param description   Description of the way the pod is stuck, used as the name of the test
     * @param status        Status of the stuck pod
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("stuckPodStatuses")
    public void testStuckPodWithOldRevisionIsRestarted(String description, PodStatus status) {
        Set<NodeRef> nodes = createNodes(controller(0), broker(1));

        MockPodOperator pods = new MockPodOperator().withStatus(0, status);
        Admin admin = mockAdmin(0, List.of(0));

        createRoller(nodes, pods.operator(), admin)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.POD_HAS_OLD_REVISION))
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(0, 1)));
    }

    @Test
    public void testConfigIsUpdatedDynamicallyWithoutRestart() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(1, List.of(1, 2));
        AlterConfigsResult alterResult = mock(AlterConfigsResult.class);
        when(alterResult.values()).thenReturn(Map.of());
        when(admin.incrementalAlterConfigs(any())).thenReturn(alterResult);
        String desiredConfig = DESIRED_CONFIG + "\nsasl.login.refresh.buffer.seconds=100";

        createRoller(createNodes(broker(0), controller(1), combined(2)), pods.operator(), ResourceUtils.adminClientProvider(admin), desiredConfig)
                .rollingRestart(pod -> RestartReasons.empty())
                .toCompletableFuture().join();

        for (int nodeId : List.of(0, 1, 2)) {
            verify(admin).incrementalAlterConfigs(Map.of(
                    new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(nodeId)),
                    List.of(new AlterConfigOp(new ConfigEntry("sasl.login.refresh.buffer.seconds", "100"), AlterConfigOp.OpType.SET))));
        }
        verify(admin, times(3)).incrementalAlterConfigs(any());
        assertThat(pods.restarted(), is(List.of()));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDynamicUpdateConfigsByScope() throws KafkaRoller.ForceableProblem, InterruptedException {
        Admin admin = mock(Admin.class);
        AlterConfigsResult alterResult = mock(AlterConfigsResult.class);
        when(alterResult.values()).thenReturn(Collections.emptyMap());
        when(admin.incrementalAlterConfigs(any(Map.class))).thenReturn(alterResult);
        NodeRef nodeRef = new NodeRef("broker-0", 0, "broker", false, true);

        KafkaConfigurationDiff diff = mock(KafkaConfigurationDiff.class);
        when(diff.getConfigDiff(Scope.PER_BROKER)).thenReturn(List.of(
                new AlterConfigOp(new ConfigEntry("num.io.threads", "12"), AlterConfigOp.OpType.SET),
                new AlterConfigOp(new ConfigEntry("num.network.threads", null), AlterConfigOp.OpType.DELETE)));
        when(diff.getConfigDiff(Scope.CLUSTER_WIDE)).thenReturn(List.of(
                new AlterConfigOp(new ConfigEntry("compression.type", "lz4"), AlterConfigOp.OpType.SET),
                new AlterConfigOp(new ConfigEntry("log.retention.bytes", null), AlterConfigOp.OpType.DELETE)));

        KafkaRoller.dynamicUpdateKafkaConfig(Reconciliation.DUMMY_RECONCILIATION, nodeRef, admin, diff);

        ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(admin, times(2)).incrementalAlterConfigs(captor.capture());

        List<Map<ConfigResource, Collection<AlterConfigOp>>> allCalls = captor.getAllValues();
        ConfigResource perBrokerResource = new ConfigResource(ConfigResource.Type.BROKER, "0");
        ConfigResource clusterWideResource = new ConfigResource(ConfigResource.Type.BROKER, "");

        Map<ConfigResource, Collection<AlterConfigOp>> perBrokerCall = allCalls.stream()
                .filter(m -> m.containsKey(perBrokerResource)).findFirst().orElseThrow();
        Map<ConfigResource, Collection<AlterConfigOp>> clusterWideCall = allCalls.stream()
                .filter(m -> m.containsKey(clusterWideResource)).findFirst().orElseThrow();

        assertThat(perBrokerCall.get(perBrokerResource).size(), is(2));
        assertThat(clusterWideCall.get(clusterWideResource).size(), is(2));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDynamicUpdateClusterWideConfigSetPerBroker() throws KafkaRoller.ForceableProblem, InterruptedException {
        Admin admin = mock(Admin.class);
        AlterConfigsResult alterResult = mock(AlterConfigsResult.class);
        when(alterResult.values()).thenReturn(Collections.emptyMap());
        when(admin.incrementalAlterConfigs(any(Map.class))).thenReturn(alterResult);
        NodeRef nodeRef = new NodeRef("broker-0", 0, "broker", false, true);

        // Two cluster-wide configs were manually set per-broker (DYNAMIC_BROKER_CONFIG):
        // - compression.type is not in the CR -> DELETE goes to per-broker only
        // - log.retention.bytes is in the CR with a different value -> SET goes to cluster-wide, DELETE goes to per-broker
        KafkaConfigurationDiff diff = mock(KafkaConfigurationDiff.class);
        when(diff.getConfigDiff(Scope.PER_BROKER)).thenReturn(emptyList());
        when(diff.getConfigDiff(Scope.CLUSTER_WIDE)).thenReturn(List.of(
                new AlterConfigOp(new ConfigEntry("compression.type", null, ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG,
                        false, false, emptyList(), ConfigEntry.ConfigType.UNKNOWN, null), AlterConfigOp.OpType.DELETE),
                new AlterConfigOp(new ConfigEntry("log.retention.bytes", "1000000", ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG,
                        false, false, emptyList(), ConfigEntry.ConfigType.UNKNOWN, null), AlterConfigOp.OpType.SET)));

        KafkaRoller.dynamicUpdateKafkaConfig(Reconciliation.DUMMY_RECONCILIATION, nodeRef, admin, diff);

        ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(admin, times(2)).incrementalAlterConfigs(captor.capture());

        List<Map<ConfigResource, Collection<AlterConfigOp>>> allCalls = captor.getAllValues();
        ConfigResource perBrokerResource = new ConfigResource(ConfigResource.Type.BROKER, "0");
        ConfigResource clusterWideResource = new ConfigResource(ConfigResource.Type.BROKER, "");

        Map<ConfigResource, Collection<AlterConfigOp>> perBrokerCall = allCalls.stream()
                .filter(m -> m.containsKey(perBrokerResource)).findFirst().orElseThrow();
        Map<ConfigResource, Collection<AlterConfigOp>> clusterWideCall = allCalls.stream()
                .filter(m -> m.containsKey(clusterWideResource)).findFirst().orElseThrow();

        // Per-broker resource should get DELETEs for both configs
        List<AlterConfigOp> perBrokerOps = new ArrayList<>(perBrokerCall.get(perBrokerResource));
        assertThat(perBrokerOps.size(), is(2));
        assertThat(perBrokerOps.stream().allMatch(op -> op.opType() == AlterConfigOp.OpType.DELETE), is(true));

        // Cluster-wide resource should get only the SET for log.retention.bytes
        List<AlterConfigOp> clusterWideOps = new ArrayList<>(clusterWideCall.get(clusterWideResource));
        assertThat(clusterWideOps.size(), is(1));
        assertThat(clusterWideOps.getFirst().configEntry().name(), is("log.retention.bytes"));
        assertThat(clusterWideOps.getFirst().configEntry().value(), is("1000000"));
        assertThat(clusterWideOps.getFirst().opType(), is(AlterConfigOp.OpType.SET));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testDynamicUpdateThrowsForceableProblemOnFailure() {
        ConfigResource brokerResource = new ConfigResource(ConfigResource.Type.BROKER, "0");
        KafkaFutureImpl<Void> failedFuture = new KafkaFutureImpl<>();
        failedFuture.completeExceptionally(new RuntimeException("Config update failed"));

        AlterConfigsResult alterResult = mock(AlterConfigsResult.class);
        when(alterResult.values()).thenReturn(Map.of(brokerResource, failedFuture));

        Admin admin = mock(Admin.class);
        when(admin.incrementalAlterConfigs(any(Map.class))).thenReturn(alterResult);

        NodeRef nodeRef = new NodeRef("broker-0", 0, "broker", false, true);
        KafkaConfigurationDiff diff = mock(KafkaConfigurationDiff.class);
        when(diff.getConfigDiff(Scope.PER_BROKER)).thenReturn(List.of(
                new AlterConfigOp(new ConfigEntry("num.io.threads", "12"), AlterConfigOp.OpType.SET)));
        when(diff.getConfigDiff(Scope.CLUSTER_WIDE)).thenReturn(emptyList());

        KafkaRoller.ForceableProblem ex = assertThrows(KafkaRoller.ForceableProblem.class,
                () -> KafkaRoller.dynamicUpdateKafkaConfig(Reconciliation.DUMMY_RECONCILIATION, nodeRef, admin, diff));
        assertThat(ex.getMessage(), containsString("Error updating Kafka configuration for pod"));
    }

    /**
     * Mocks Admin client with failed describeConfig for different node roles
     *
     * @param description   Description of the case, used as the name of the test
     * @param nodes         The nodes in the cluster
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("clusterNodes")
    public void testNodeIsRestartedWhenItsConfigCannotBeRead(String description, Set<NodeRef> nodes) {
        int failingNodeId = 1;
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(2, List.of(0, 1, 2));

        when(admin.describeConfigs(anyCollection())).thenAnswer(invocation -> {
            Map<ConfigResource, KafkaFuture<Config>> futures = new HashMap<>();
            Map<ConfigResource, Config> configs = new HashMap<>();
            for (ConfigResource resource : invocation.<Collection<ConfigResource>>getArgument(0)) {
                KafkaFutureImpl<Config> future = new KafkaFutureImpl<>();
                if (resource.type() == ConfigResource.Type.BROKER && resource.name().equals(String.valueOf(failingNodeId))) {
                    future.completeExceptionally(new RuntimeException("Test exception"));
                } else {
                    Config config = new Config(List.of(new ConfigEntry(CONFIG_NAME, CONFIG_VALUE)));
                    configs.put(resource, config);
                    future.complete(config);
                }
                futures.put(resource, future);
            }
            DescribeConfigsResult result = mock(DescribeConfigsResult.class);
            when(result.values()).thenReturn(futures);
            when(result.all()).thenReturn(KafkaFuture.completedFuture(configs));
            return result;
        });

        Map<String, RestartReasons> reasons = new HashMap<>();
        createRoller(nodes, pods.operator(), admin)
                .rollingRestart(pod -> {
                    RestartReasons podReasons = RestartReasons.empty();
                    reasons.put(pod.getMetadata().getName(), podReasons);
                    return podReasons;
                })
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(failingNodeId)));
        assertThat(reasons.get(nodes.stream().filter(n -> n.nodeId() == failingNodeId).findFirst().orElseThrow().podName()).getReasons(),
                is(Set.of(RestartReason.CONFIG_CHANGE_REQUIRES_RESTART)));
    }

    private static Stream<Arguments> clusterNodes() {
        return Stream.of(
                Arguments.of("controller nodes", createNodes(controller(0), controller(1), controller(2))),
                Arguments.of("broker nodes", createNodes(broker(0), broker(1), broker(2))),
                Arguments.of("combined nodes", createNodes(combined(0), combined(1), combined(2))));
    }

    @Test
    public void testDynamicUpdateFailsAndFallsBackToRestart() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(1, List.of(1, 2));
        AlterConfigsResult alterResult = mock(AlterConfigsResult.class);
        KafkaFutureImpl<Void> failedFuture = new KafkaFutureImpl<>();
        failedFuture.completeExceptionally(new RuntimeException("Dynamic update rejected"));
        when(alterResult.values()).thenReturn(Map.of(new ConfigResource(ConfigResource.Type.BROKER, "0"), failedFuture));
        when(admin.incrementalAlterConfigs(any())).thenReturn(alterResult);
        String desiredConfig = DESIRED_CONFIG + "\nsasl.login.refresh.buffer.seconds=100";

        NodeRef node0 = broker(0);
        Map<String, RestartReasons> reasons = new HashMap<>();
        createRoller(Set.of(node0), pods.operator(), ResourceUtils.adminClientProvider(admin), desiredConfig)
                .rollingRestart(pod -> {
                    RestartReasons podReasons = RestartReasons.empty();
                    reasons.put(pod.getMetadata().getName(), podReasons);
                    return podReasons;
                })
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(0)));
        // TODO: We currently don't add a reason but we should add RestartReason.CONFIG_CHANGE_REQUIRES_RESTART
        assertThat(reasons.get(node0.podName()).getReasons().isEmpty(), is(true));
    }

    @Test
    public void testRestartTakesSnapshotOfRestartReasons() {
        PodOperator podOps = new MockPodOperator().operator();
        KubernetesRestartEventPublisher eventPublisher = mock(KubernetesRestartEventPublisher.class);

        RestartReasons pod0Reasons = RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE);
        doAnswer(invocation -> {
            // Mutate restartContext.restartReasons immediately after restart was initiated
            pod0Reasons.add(RestartReason.POD_STUCK);
            return CompletableFuture.completedFuture(null);
        }).when(podOps).restart(any(), any(Pod.class), anyLong());

        createRoller(createNodes(broker(0)), podOps, mockAdmin(0, List.of()), eventPublisher)
                .rollingRestart(pod -> pod0Reasons)
                .toCompletableFuture().join();

        // Ensure restartContext.restartReasons was indeed mutated
        assertThat(pod0Reasons.getReasons(), is(Set.of(RestartReason.MANUAL_ROLLING_UPDATE, RestartReason.POD_STUCK)));

        // Verify that the event publisher received only the snapshot (MANUAL_ROLLING_UPDATE) and not POD_STUCK
        ArgumentCaptor<RestartReasons> captor = ArgumentCaptor.forClass(RestartReasons.class);
        verify(eventPublisher, timeout(1000)).publishRestartEvents(any(), any(Pod.class), captor.capture());
        assertThat(captor.getValue().getReasons(), is(Set.of(RestartReason.MANUAL_ROLLING_UPDATE)));
    }

    @Test
    public void testPodRoleLabelOverridesBrokerNodeRef() {
        // NodeRef defines 0 as broker, but pod labels override it to a controller
        NodeRef node0 = broker(0);
        MockPodOperator pods = new MockPodOperator().withLabels(0, Map.of(
                Labels.STRIMZI_CONTROLLER_ROLE_LABEL, "true",
                Labels.STRIMZI_BROKER_ROLE_LABEL, "false"));

        Admin admin = mockAdmin(0, List.of(0));
        AdminClientProvider adminClientProvider = mock(AdminClientProvider.class);
        when(adminClientProvider.createControllerAdminClient(any(), any(), any())).thenReturn(admin);

        createRoller(Set.of(node0), pods.operator(), adminClientProvider, DESIRED_CONFIG)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        // Pod is rolled as controller using the controller admin client
        assertThat(pods.restarted(), is(List.of(0)));
        verify(adminClientProvider, times(1)).createControllerAdminClient(any(), any(), any());
        verify(adminClientProvider, never()).createAdminClient(any(), any(), any());
    }

    @Test
    public void testPodRoleLabelOverridesControllerNodeRef() {
        // NodeRef defines 0 as controller, but pod labels override it to a broker
        NodeRef node0 = controller(0);
        MockPodOperator pods = new MockPodOperator().withLabels(0, Map.of(
                Labels.STRIMZI_CONTROLLER_ROLE_LABEL, "false",
                Labels.STRIMZI_BROKER_ROLE_LABEL, "true"));

        Admin admin = mockAdmin(0, List.of(0));
        AdminClientProvider adminClientProvider = mock(AdminClientProvider.class);
        when(adminClientProvider.createAdminClient(any(), any(), any())).thenReturn(admin);

        createRoller(Set.of(node0), pods.operator(), adminClientProvider, DESIRED_CONFIG)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        // Pod is rolled as broker using the broker admin client
        assertThat(pods.restarted(), is(List.of(0)));
        verify(adminClientProvider, never()).createControllerAdminClient(any(), any(), any());
        verify(adminClientProvider, times(1)).createAdminClient(any(), any(), any());
    }

    @Test
    public void testPodRoleLabelOverridesControllerNodeRefWithCombined() {
        // NodeRef defines 0 as controller, but pod labels override it to a combined
        NodeRef node0 = controller(0);
        MockPodOperator pods = new MockPodOperator().withLabels(0, Map.of(
                Labels.STRIMZI_CONTROLLER_ROLE_LABEL, "true",
                Labels.STRIMZI_BROKER_ROLE_LABEL, "true"));

        Admin admin = mockAdmin(0, List.of(0));
        AdminClientProvider adminClientProvider = mock(AdminClientProvider.class);
        when(adminClientProvider.createAdminClient(any(), any(), any())).thenReturn(admin);
        when(adminClientProvider.createControllerAdminClient(any(), any(), any())).thenReturn(admin);

        createRoller(Set.of(node0), pods.operator(), adminClientProvider, DESIRED_CONFIG)
                .rollingRestart(pod -> RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE))
                .toCompletableFuture().join();

        // Pod is rolled as combined using both controller and broker admin clients
        assertThat(pods.restarted(), is(List.of(0)));
        verify(adminClientProvider, times(1)).createControllerAdminClient(any(), any(), any());
        verify(adminClientProvider, times(1)).createAdminClient(any(), any(), any());
    }

    @Test
    public void testForceRestartWhenBackoffIsExhausted() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(0, List.of());

        // The availability check fails on the first four attempts, which exhausts the back-off (4 attempts),
        // and then succeeds on the 5th call, which is the check made right before the pod is force-restarted
        ListTopicsResult failing = mock(ListTopicsResult.class);
        KafkaFutureImpl<Set<String>> failedNames = new KafkaFutureImpl<>();
        failedNames.completeExceptionally(new RuntimeException("Test exception"));
        when(failing.names()).thenReturn(failedNames);
        ListTopicsResult succeeding = mock(ListTopicsResult.class);
        when(succeeding.names()).thenReturn(KafkaFuture.completedFuture(Set.of()));
        when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(failing, failing, failing, failing, succeeding);

        NodeRef node0 = broker(0);
        Map<String, RestartReasons> reasons = new HashMap<>();
        createRoller(createNodes(node0), pods.operator(), admin)
                .rollingRestart(pod -> {
                    RestartReasons podReasons = RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE);
                    reasons.put(pod.getMetadata().getName(), podReasons);
                    return podReasons;
                })
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(0)));
        // 4 failed attempts, plus the final check before the forced restart
        verify(admin, times(5)).listTopics(any(ListTopicsOptions.class));
        assertThat(reasons.get(node0.podName()).getReasons(), is(Set.of(
                RestartReason.MANUAL_ROLLING_UPDATE,
                RestartReason.POD_FORCE_RESTART_ON_ERROR)));
    }

    @Test
    public void testSslAuthenticationExceptionGivesPodUnresponsive() {
        MockPodOperator pods = new MockPodOperator();
        Admin admin = mockAdmin(0, List.of());

        ListTopicsResult listTopicsResult = mock(ListTopicsResult.class);
        KafkaFutureImpl<Set<String>> failedFuture = new KafkaFutureImpl<>();
        failedFuture.completeExceptionally(new SslAuthenticationException("SSL handshake failed"));
        when(listTopicsResult.names()).thenReturn(failedFuture);
        when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(listTopicsResult);

        NodeRef node0 = broker(0);
        Map<String, RestartReasons> reasons = new HashMap<>();
        createRoller(Set.of(node0), pods.operator(), admin)
                .rollingRestart(pod -> {
                    RestartReasons podReasons = RestartReasons.of(RestartReason.MANUAL_ROLLING_UPDATE);
                    reasons.put(pod.getMetadata().getName(), podReasons);
                    return podReasons;
                })
                .toCompletableFuture().join();

        assertThat(pods.restarted(), is(List.of(0)));
        // POD_FORCE_RESTART_ON_ERROR is only added after the back-off is exhausted, so this also tests that
        // SSL error was not ignored on the earlier attempts. POD_UNRESPONSIVE is added by the final, forced check ignoring SSL error.
        verify(admin, times(5)).listTopics(any(ListTopicsOptions.class));
        assertThat(reasons.get(node0.podName()).getReasons(), is(Set.of(
                RestartReason.MANUAL_ROLLING_UPDATE,
                RestartReason.POD_UNRESPONSIVE,
                RestartReason.POD_FORCE_RESTART_ON_ERROR)));
    }

    private static KafkaRoller createRoller(Set<NodeRef> nodes, PodOperator podOps, Admin admin) {
        return createRoller(nodes, podOps, ResourceUtils.adminClientProvider(admin), DESIRED_CONFIG);
    }

    private static KafkaRoller createRoller(Set<NodeRef> nodes, PodOperator podOps, Admin admin, KafkaAgentClient agentClient) {
        return createRoller(nodes, podOps, ResourceUtils.adminClientProvider(admin), DESIRED_CONFIG, agentClient);
    }

    private static KafkaRoller createRoller(Set<NodeRef> nodes, PodOperator podOps, Admin admin, KubernetesRestartEventPublisher eventsPublisher) {
        return createRoller(nodes, podOps, ResourceUtils.adminClientProvider(admin), DESIRED_CONFIG, mockKafkaAgent(new BrokerState(1, null)), eventsPublisher);
    }

    private static KafkaRoller createRoller(Set<NodeRef> nodes, PodOperator podOps, AdminClientProvider adminClientProvider, String desiredConfig) {
        // By default, the broker is starting, so it is not performing a log recovery
        return createRoller(nodes, podOps, adminClientProvider, desiredConfig, mockKafkaAgent(new BrokerState(1, null)));
    }

    private static KafkaRoller createRoller(Set<NodeRef> nodes, PodOperator podOps, AdminClientProvider adminClientProvider, String desiredConfig, KafkaAgentClient agentClient) {
        return createRoller(nodes, podOps, adminClientProvider, desiredConfig, agentClient, mock(KubernetesRestartEventPublisher.class));
    }

    private static KafkaRoller createRoller(Set<NodeRef> nodes, PodOperator podOps, AdminClientProvider adminClientProvider, String desiredConfig, KafkaAgentClient agentClient, KubernetesRestartEventPublisher eventsPublisher) {
        return createRoller(nodes, podOps, adminClientProvider, desiredConfig, ResourceUtils.kafkaAgentClientProvider(agentClient), eventsPublisher);
    }

    private static KafkaRoller createRoller(Set<NodeRef> nodes, PodOperator podOps, AdminClientProvider adminClientProvider, String desiredConfig, KafkaAgentClientProvider agentClientProvider, KubernetesRestartEventPublisher eventsPublisher) {
        return new KafkaRoller(
                new Reconciliation("test", "Kafka", "ns", CLUSTER),
                podOps,
                500,
                1000,
                () -> new BackOff(10L, 2, 4),
                nodes,
                new Identity(null, null),
                adminClientProvider,
                agentClientProvider,
                nodeId -> desiredConfig,
                KafkaVersionTestUtils.getLatestVersion(),
                true,
                eventsPublisher);
    }

    private static NodeRef broker(int nodeId) {
        return new NodeRef(KafkaResources.kafkaPodName(CLUSTER, "brokers", nodeId), nodeId, "brokers", false, true);
    }

    private static NodeRef controller(int nodeId) {
        return new NodeRef(KafkaResources.kafkaPodName(CLUSTER, "controllers", nodeId), nodeId, "controllers", true, false);
    }

    private static NodeRef combined(int nodeId) {
        return new NodeRef(KafkaResources.kafkaPodName(CLUSTER, "combined", nodeId), nodeId, "combined", true, true);
    }

    private static Set<NodeRef> createNodes(NodeRef... nodes) {
        return new LinkedHashSet<>(List.of(nodes));
    }

    /**
     * Mocks the pod operator. By default, all pods exist and are ready, and restarting a pod completes immediately.
     * The restarted pods are recorded in the order they were restarted.
     */
    private static final class MockPodOperator {
        private final List<Integer> restarted = new CopyOnWriteArrayList<>();
        private final Set<Integer> unready = new HashSet<>();
        private final Set<Integer> neverReady = new HashSet<>();
        private final Set<Integer> notReadyAfterRestart = new HashSet<>();
        private final Map<Integer, RuntimeException> readinessCheckFailures = new HashMap<>();
        private final Map<Integer, PodStatus> statuses = new HashMap<>();
        private final Map<Integer, Map<String, String>> labels = new HashMap<>();

        /**
         * Pods that are not ready when the rolling starts, but become ready while the roller waits for them. So
         * they are considered unready for ordering the nodes, but they can be restarted.
         */
        MockPodOperator unready(int... nodeIds) {
            Arrays.stream(nodeIds).forEach(unready::add);
            return this;
        }

        /**
         * Pods that are not ready and never become ready, whether they are restarted or not.
         */
        MockPodOperator neverReady(int... nodeIds) {
            Arrays.stream(nodeIds).forEach(neverReady::add);
            return this;
        }

        /**
         * Pods that are ready until they are restarted, and then never become ready again.
         */
        MockPodOperator notReadyAfterRestart(int... nodeIds) {
            Arrays.stream(nodeIds).forEach(notReadyAfterRestart::add);
            return this;
        }

        /**
         * Pods for which checking the readiness fails with the given error, instead of just reporting that the pod
         * is not ready.
         */
        MockPodOperator readinessCheckFails(int nodeId, RuntimeException error) {
            readinessCheckFailures.put(nodeId, error);
            return this;
        }

        /**
         * Pods that have the given status, for example the status of a pod that is stuck. By default, pods have no status.
         */
        MockPodOperator withStatus(int nodeId, PodStatus status) {
            statuses.put(nodeId, status);
            return this;
        }

        /**
         * Pods that have the given labels, for example the role labels. By default, pods have no labels.
         */
        MockPodOperator withLabels(int nodeId, Map<String, String> podLabels) {
            labels.put(nodeId, podLabels);
            return this;
        }

        /**
         * Stores restarted createNodes in the order
         * @return IDs of the restarted pods, in the order they were restarted
         */
        List<Integer> restarted() {
            return restarted;
        }

        PodOperator operator() {
            PodOperator podOps = mock(PodOperator.class);

            when(podOps.get(anyString(), anyString())).thenAnswer(invocation -> {
                String podName = invocation.getArgument(1);
                Integer nodeId = ReconcilerUtils.getPodIndexFromPodName(podName);
                return new PodBuilder()
                        .withNewMetadata()
                            .withNamespace(invocation.getArgument(0))
                            .withName(podName)
                            .withLabels(labels.getOrDefault(nodeId, Map.of()))
                        .endMetadata()
                        .withStatus(statuses.get(nodeId))
                        .build();
            });

            // Used by the KafkaRoller to order the nodes
            when(podOps.isReady(anyString(), anyString())).thenAnswer(invocation -> {
                Integer nodeId = ReconcilerUtils.getPodIndexFromPodName(invocation.getArgument(1));
                if (readinessCheckFailures.containsKey(nodeId)) {
                    throw readinessCheckFailures.get(nodeId);
                }
                return !unready.contains(nodeId) && !neverReady.contains(nodeId);
            });

            when(podOps.readiness(any(), anyString(), anyString(), anyLong(), anyLong())).thenAnswer(invocation -> {
                Integer nodeId =  ReconcilerUtils.getPodIndexFromPodName(invocation.getArgument(2));
                boolean ready = !neverReady.contains(nodeId)
                        && !(notReadyAfterRestart.contains(nodeId) && restarted.contains(nodeId));
                return ready
                        ? CompletableFuture.completedFuture(null)
                        : CompletableFuture.failedFuture(new TimeoutException("Timeout"));
            });

            when(podOps.restart(any(), any(Pod.class), anyLong())).thenAnswer(invocation -> {
                Pod pod = invocation.getArgument(1);
                restarted.add(ReconcilerUtils.getPodIndexFromPodName(pod.getMetadata().getName()));
                return CompletableFuture.completedFuture(null);
            });

            return podOps;
        }
    }


    /**
     * Mocks an Admin client of a healthy cluster: the nodes report the desired config, there are no topics
     * and all the given controllers are caught up with the active controller.
     *
     * @param activeController  Id of the active controller (the quorum leader)
     * @param controllerIds     Ids of all the nodes with the controller role
     */
    private static Admin mockAdmin(int activeController, Collection<Integer> controllerIds) {
        Admin admin = mock(Admin.class);

        // Used by the KafkaRoller to get node config and by KafkaAvailability to get topic configs
        when(admin.describeConfigs(anyCollection())).thenAnswer(invocation -> {
            Map<ConfigResource, KafkaFuture<Config>> futures = new HashMap<>();
            Map<ConfigResource, Config> configs = new HashMap<>();
            for (ConfigResource resource : invocation.<Collection<ConfigResource>>getArgument(0)) {
                // Topics are only used to make a broker unrollable, which needs min.insync.replicas
                ConfigEntry entry = resource.type() == ConfigResource.Type.TOPIC
                        ? new ConfigEntry("min.insync.replicas", "2")
                        : new ConfigEntry(CONFIG_NAME, CONFIG_VALUE);
                Config config = new Config(List.of(entry));
                configs.put(resource, config);
                futures.put(resource, KafkaFuture.completedFuture(config));
            }
            DescribeConfigsResult result = mock(DescribeConfigsResult.class);
            when(result.values()).thenReturn(futures);
            when(result.all()).thenReturn(KafkaFuture.completedFuture(configs));
            return result;
        });

        // Used by KafkaAvailability. There are no topics, so no broker is blocked from being rolled.
        ListTopicsResult listTopicsResult = mock(ListTopicsResult.class);
        when(listTopicsResult.names()).thenReturn(KafkaFuture.completedFuture(Set.of()));
        when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(listTopicsResult);

        DescribeTopicsResult describeTopicsResult = mock(DescribeTopicsResult.class);
        when(describeTopicsResult.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of()));
        when(admin.describeTopics(anyCollection())).thenReturn(describeTopicsResult);

        // Used by KafkaQuorumCheck. All controllers are caught up with the leader, so the quorum is healthy.
        List<QuorumInfo.ReplicaState> voters = controllerIds.stream()
                .map(id -> {
                    QuorumInfo.ReplicaState voter = mock(QuorumInfo.ReplicaState.class);
                    when(voter.replicaId()).thenReturn(id);
                    when(voter.lastCaughtUpTimestamp()).thenReturn(OptionalLong.of(10000L));
                    return voter;
                })
                .toList();
        QuorumInfo quorumInfo = mock(QuorumInfo.class);
        when(quorumInfo.leaderId()).thenReturn(activeController);
        when(quorumInfo.voters()).thenReturn(voters);
        DescribeMetadataQuorumResult quorumResult = mock(DescribeMetadataQuorumResult.class);
        when(quorumResult.quorumInfo()).thenReturn(KafkaFuture.completedFuture(quorumInfo));
        when(admin.describeMetadataQuorum()).thenReturn(quorumResult);

        return admin;
    }

    private static KafkaAgentClient mockKafkaAgent(BrokerState brokerState) {
        KafkaAgentClient agentClient = mock(KafkaAgentClient.class);
        when(agentClient.getBrokerState(anyString())).thenReturn(brokerState);
        return agentClient;
    }
}