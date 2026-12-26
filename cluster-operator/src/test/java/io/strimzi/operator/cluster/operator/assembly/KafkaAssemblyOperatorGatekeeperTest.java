/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.strimzi.api.kafka.model.kafka.Kafka;
import io.strimzi.api.kafka.model.kafka.KafkaBuilder;
import io.strimzi.api.kafka.model.kafka.KafkaStatus;
import io.strimzi.api.kafka.model.kafka.listener.GenericKafkaListenerBuilder;
import io.strimzi.api.kafka.model.kafka.listener.KafkaListenerType;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePool;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePoolBuilder;
import io.strimzi.api.kafka.model.nodepool.KafkaNodePoolStatus;
import io.strimzi.api.kafka.model.nodepool.ProcessRoles;
import io.strimzi.operator.cluster.KafkaVersionTestUtils;
import io.strimzi.operator.cluster.PlatformFeaturesAvailability;
import io.strimzi.operator.cluster.ResourceUtils;
import io.strimzi.operator.cluster.model.KafkaCluster;
import io.strimzi.operator.cluster.model.clustersecurity.kafka.KafkaClusterSecurityContext;
import io.strimzi.operator.cluster.operator.resource.ResourceOperatorSupplier;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.gatekeeper.GatekeeperPluginFactory;
import io.strimzi.operator.common.model.Labels;
import io.strimzi.operator.common.model.PasswordGenerator;
import io.strimzi.operator.common.operator.MockCertIssuer;
import io.strimzi.platform.KubernetesVersion;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaDeletionContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaEntryContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaExitContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaMutatingPlugin;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaValidatingPlugin;
import io.strimzi.plugin.gatekeeper.KafkaAndKafkaNodePools;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests the integration of the Gatekeeper plugins into the Kafka reconciliation. The test plugins are injected through a
 * thread-local field. So the tests call the createOrUpdate and delete methods directly and use only completed futures to
 * keep the whole reconciliation on the test thread. From the reconciliation itself, only the update of the node pool
 * statuses is executed.
 */
@SuppressWarnings({"checkstyle:ClassFanOutComplexity", "checkstyle:ClassDataAbstractionCoupling"})
public class KafkaAssemblyOperatorGatekeeperTest {
    private static final String NAMESPACE = "my-namespace";
    private static final String NAME = "my-cluster";
    private static final Reconciliation RECONCILIATION = new Reconciliation("test", Kafka.RESOURCE_KIND, NAMESPACE, NAME);
    private static final Kafka KAFKA = new KafkaBuilder()
            .withNewMetadata()
                .withName(NAME)
                .withNamespace(NAMESPACE)
                .withGeneration(5L)
            .endMetadata()
            .withNewSpec()
                .withNewKafka()
                    .withListeners(new GenericKafkaListenerBuilder().withName("tls").withPort(9093).withType(KafkaListenerType.INTERNAL).withTls(true).build())
                .endKafka()
            .endSpec()
            .withNewStatus()
                .withClusterId("my-cluster-id")
            .endStatus()
            .build();

    private static Vertx vertx;

    // The order in which the plugin hooks are invoked
    private final List<String> order = new ArrayList<>();

    private ResourceOperatorSupplier supplier;
    private TestOperator operator;

    @BeforeAll
    public static void beforeAll() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    public static void afterAll() {
        vertx.close();
    }

    @BeforeEach
    public void beforeEach() {
        supplier = ResourceUtils.supplierWithMocks(false);

        when(supplier.kafkaNodePoolOperator.listAsync(any(), any(Labels.class))).thenReturn(CompletableFuture.completedFuture(List.of(pool("pool-a"), pool("pool-b"))));
        when(supplier.kafkaNodePoolOperator.updateStatusAsync(any(), any())).thenAnswer(i -> {
            order.add("update:" + i.getArgument(1, KafkaNodePool.class).getMetadata().getName());
            return CompletableFuture.completedFuture(null);
        });
        when(supplier.clusterRoleBindingOperator.reconcile(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));

        operator = new TestOperator();
    }

    @AfterEach
    public void afterEach() {
        GatekeeperPluginFactory.clearTestPlugins();
    }

    private static KafkaNodePool pool(String name) {
        return new KafkaNodePoolBuilder()
                .withNewMetadata()
                    .withName(name)
                    .withNamespace(NAMESPACE)
                    .withLabels(Map.of(Labels.STRIMZI_CLUSTER_LABEL, NAME))
                    .withGeneration(3L)
                .endMetadata()
                .withNewSpec()
                    .withReplicas(1)
                    .withRoles(ProcessRoles.CONTROLLER, ProcessRoles.BROKER)
                    .withNewEphemeralStorage()
                    .endEphemeralStorage()
                .endSpec()
                .build();
    }

    private static Throwable failure(Future<?> future) {
        assertThat(future.isComplete(), is(true));
        assertThat(future.failed(), is(true));
        return future.cause();
    }

    private static KafkaStatus failedStatus(Future<KafkaStatus> future) {
        Throwable cause = failure(future);
        assertThat(cause, instanceOf(ReconciliationException.class));
        return (KafkaStatus) ((ReconciliationException) cause).getStatus();
    }

    private List<KafkaNodePool> updatedNodePools(int count) {
        ArgumentCaptor<KafkaNodePool> captor = ArgumentCaptor.forClass(KafkaNodePool.class);
        verify(supplier.kafkaNodePoolOperator, times(count)).updateStatusAsync(any(), captor.capture());
        return captor.getAllValues();
    }

    @Test
    public void testMutatedResourcesAreReconciledAndMutatedStatusesUsed() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));

        Future<KafkaStatus> result = operator.createOrUpdate(RECONCILIATION, KAFKA);

        assertThat(result.succeeded(), is(true));
        assertThat(result.result().getObservedGeneration(), is(1874L));
        assertThat(result.result().getConditions().get(result.result().getConditions().size() - 1).getType(), is("Ready"));
        assertThat(order, contains("entry", "exit:pool-a", "update:pool-a", "exit:pool-b", "update:pool-b", "exit"));

        // The mutated resources are reconciled
        assertThat(operator.kafka.getSpec().getKafka().getConfig(), is(Map.of("mutated", "true")));
        assertThat(operator.nodePools.stream().map(pool -> pool.getSpec().getReplicas()).toList(), is(List.of(3, 3)));

        // The original resource is not changed, even when the plugin modifies the received object
        assertThat(KAFKA.getSpec().getKafka().getConfig().isEmpty(), is(true));

        for (KafkaNodePool pool : updatedNodePools(2)) {
            assertThat(pool.getStatus().getNodeIds().size(), is(3));
            assertThat(pool.getStatus().getObservedGeneration(), is(1919L));
        }
    }

    @Test
    public void testUnchangedNodePoolStatusIsNotUpdated() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));

        operator.createOrUpdate(RECONCILIATION, KAFKA);
        List<KafkaNodePool> updated = updatedNodePools(2);
        order.clear();

        // The status already contains the changes done by the plugin => there should be no other update
        when(supplier.kafkaNodePoolOperator.listAsync(any(), any(Labels.class))).thenReturn(CompletableFuture.completedFuture(updated));
        assertThat(operator.createOrUpdate(RECONCILIATION, KAFKA).succeeded(), is(true));

        assertThat(order, contains("entry", "exit:pool-a", "exit:pool-b", "exit"));
        updatedNodePools(2);
    }

    @Test
    public void testEntryRejectionSkipsReconciliationAndRunsOnlyKafkaExit() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin(), new RejectingPlugin(true, false, false)));

        KafkaStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, KAFKA));

        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getClusterId(), is("my-cluster-id"));
        assertThat(status.getConditions().get(0).getType(), is("NotReady"));
        assertThat(status.getConditions().get(0).getReason(), is("IllegalArgumentException"));
        assertThat(status.getConditions().get(0).getMessage(), is("rejected by plugin"));
        assertThat(order, contains("entry", "exit"));
        assertThat(operator.kafka, is(nullValue()));
        verify(supplier.kafkaNodePoolOperator, never()).updateStatusAsync(any(), any());
    }

    @Test
    public void testPluginsCannotChangeListOfNodePools() {
        KafkaNodePool otherNamespace = new KafkaNodePoolBuilder(pool("pool-b")).editMetadata().withNamespace("other-namespace").endMetadata().build();

        for (List<KafkaNodePool> pools : List.of(
                List.of(pool("pool-a")),
                List.of(pool("pool-a"), pool("pool-b"), pool("pool-c")),
                List.of(pool("pool-a"), pool("renamed")),
                List.of(pool("pool-a"), otherNamespace))) {
            assertEntryResultIsRejected(new KafkaAndKafkaNodePools(KAFKA, pools), "Gatekeeper plugins cannot add, remove, or rename KafkaNodePools or change their namespace");
        }
    }

    @Test
    public void testPluginsCannotChangeNameOrNamespaceOfKafka() {
        List<KafkaNodePool> pools = List.of(pool("pool-a"), pool("pool-b"));

        for (Kafka kafka : List.of(
                new KafkaBuilder(KAFKA).editMetadata().withName("renamed").endMetadata().build(),
                new KafkaBuilder(KAFKA).editMetadata().withNamespace("other-namespace").endMetadata().build())) {
            assertEntryResultIsRejected(new KafkaAndKafkaNodePools(kafka, pools), "Gatekeeper plugins cannot change the name or namespace of the Kafka resource");
        }
    }

    private void assertEntryResultIsRejected(KafkaAndKafkaNodePools entryResult, String expectedMessage) {
        GatekeeperPluginFactory.initializeForTests(List.of(new GatekeeperKafkaMutatingPlugin() {
            @Override
            public CompletionStage<KafkaAndKafkaNodePools> kafkaEntry(GatekeeperKafkaEntryContext context, Kafka kafka, List<KafkaNodePool> kafkaNodePools) {
                return CompletableFuture.completedFuture(entryResult);
            }
        }));

        KafkaStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, KAFKA));

        assertThat(status.getConditions().get(0).getReason(), is("InvalidConfigurationException"));
        assertThat(status.getConditions().get(0).getMessage(), containsString(expectedMessage));
        assertThat(operator.kafka, is(nullValue()));
    }

    @Test
    public void testKafkaExitRunsWhenReconciliationFails() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));
        operator.failure = new RuntimeException("reconciliation failed");

        Future<KafkaStatus> result = operator.createOrUpdate(RECONCILIATION, KAFKA);
        KafkaStatus status = failedStatus(result);

        assertThat(result.cause().getCause().getMessage(), is("reconciliation failed"));
        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getConditions().get(0).getMessage(), is("reconciliation failed"));
        assertThat(order, contains("entry", "exit"));
    }

    @Test
    public void testNoPluginsRunWhenNodePoolListingFails() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));
        when(supplier.kafkaNodePoolOperator.listAsync(any(), any(Labels.class))).thenReturn(CompletableFuture.failedFuture(new RuntimeException("listing failed")));

        KafkaStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, KAFKA));

        assertThat(status.getConditions().get(0).getMessage(), is("listing failed"));
        assertThat(order, is(empty()));
    }

    @Test
    public void testNodePoolExitFailureUpdatesStatusesAndFailsReconciliation() {
        // The exit runs in reverse order => the mutating plugin runs once before and once after the failing plugin
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin(), new StatusBreakingPlugin(true), new MutatingPlugin()));

        KafkaStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, KAFKA));

        assertThat(order, contains("entry", "entry", "exit:pool-a", "exit:pool-a", "update:pool-a", "exit:pool-b", "exit:pool-b", "update:pool-b", "exit", "exit"));
        assertThat(status.getConditions().get(status.getConditions().size() - 1).getType(), is("NotReady"));
        assertThat(status.getConditions().get(status.getConditions().size() - 1).getMessage(), is("broken plugin"));

        for (KafkaNodePool pool : updatedNodePools(2)) {
            assertThat(pool.getStatus().getNodeIds().size(), is(3)); // The changes from the failed plugin are dropped
            assertThat(pool.getStatus().getObservedGeneration(), is(1919L)); // The changes from the other plugin are kept
        }
    }

    @Test
    public void testKafkaExitFailureFailsReconciliationAndKeepsChangesFromOtherPlugins() {
        GatekeeperPluginFactory.initializeForTests(List.of(new StatusBreakingPlugin(false), new MutatingPlugin()));

        KafkaStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, KAFKA));

        assertThat(status.getClusterId(), is("my-cluster-id")); // The changes from the failed plugin are dropped
        assertThat(status.getObservedGeneration(), is(1874L)); // The changes from the other plugin are kept
        assertThat(status.getOperatorLastSuccessfulVersion(), is(KafkaAssemblyOperator.OPERATOR_VERSION)); // The operator itself succeeded
        assertThat(status.getConditions().stream().filter(condition -> "Ready".equals(condition.getType())).toList(), is(empty()));
        assertThat(status.getConditions().get(status.getConditions().size() - 1).getType(), is("NotReady"));
        assertThat(status.getConditions().get(status.getConditions().size() - 1).getMessage(), is("broken plugin"));
    }

    @Test
    public void testExitFailureDoesNotHideReconciliationFailure() {
        GatekeeperPluginFactory.initializeForTests(List.of(new RejectingPlugin(false, true, false), new MutatingPlugin()));
        operator.failure = new RuntimeException("reconciliation failed");

        KafkaStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, KAFKA));

        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getConditions().size(), is(1));
        assertThat(status.getConditions().get(0).getMessage(), is("reconciliation failed"));
    }

    @Test
    public void testDeletionInvokesOnlyDeletionHook() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));

        Future<Boolean> result = operator.delete(RECONCILIATION);

        assertThat(result.succeeded(), is(true));
        assertThat(result.result(), is(false));
        assertThat(order, contains("deletion:" + NAMESPACE + "/" + NAME));
    }

    @Test
    public void testDeletionFailureStillDeletesClusterRoleBinding() {
        GatekeeperPluginFactory.initializeForTests(List.of(new RejectingPlugin(false, false, true)));

        assertThat(failure(operator.delete(RECONCILIATION)).getMessage(), containsString("rejected by plugin"));

        verify(supplier.clusterRoleBindingOperator).reconcile(any(), any(), isNull());
    }

    /**
     * Captures the reconciled resources and from the whole reconciliation executes only the update of the node pool statuses
     */
    private final class TestOperator extends KafkaAssemblyOperator {
        private Kafka kafka;
        private List<KafkaNodePool> nodePools;
        private Throwable failure;

        private TestOperator() {
            super(KafkaAssemblyOperatorGatekeeperTest.vertx, new PlatformFeaturesAvailability(false, KubernetesVersion.MINIMAL_SUPPORTED_VERSION), new MockCertIssuer(),
                    new PasswordGenerator(10, "a", "a"), KafkaAssemblyOperatorGatekeeperTest.this.supplier, ResourceUtils.dummyClusterOperatorConfig());
        }

        @Override
        ReconciliationState createReconciliationState(Reconciliation reconciliation, Kafka kafkaAssembly, List<KafkaNodePool> nodePools) {
            this.kafka = kafkaAssembly;
            this.nodePools = nodePools;
            return super.createReconciliationState(reconciliation, kafkaAssembly, nodePools);
        }

        @Override
        Future<Void> reconcile(ReconciliationState reconcileState) {
            if (failure != null) {
                return Future.failedFuture(failure);
            }

            KafkaCluster cluster = KafkaClusterCreator.createKafkaCluster(RECONCILIATION, kafka, nodePools, Map.of(), KafkaVersionTestUtils.DEFAULT_KRAFT_VERSION_CHANGE,
                    KafkaVersionTestUtils.getKafkaVersionLookup(), supplier.sharedEnvironmentProvider, KafkaClusterSecurityContext.DEFAULT_KAFKA_CLUSTER_SECURITY_CONTEXT);

            return new KafkaReconciler(RECONCILIATION, kafka, nodePools, cluster, null, null, config, supplier,
                    new PlatformFeaturesAvailability(false, KubernetesVersion.MINIMAL_SUPPORTED_VERSION), vertx, Set.of())
                    .updateNodePoolStatuses(reconcileState.kafkaStatus);
        }
    }

    /**
     * Records the invoked hooks and changes the resources in the entry phase and the observed generations in the exit phase
     */
    private final class MutatingPlugin implements GatekeeperKafkaMutatingPlugin {
        @Override
        public CompletionStage<KafkaAndKafkaNodePools> kafkaEntry(GatekeeperKafkaEntryContext context, Kafka kafka, List<KafkaNodePool> kafkaNodePools) {
            order.add("entry");
            // Modifies the received objects on purpose
            kafka.getSpec().getKafka().setConfig(Map.of("mutated", "true"));
            kafkaNodePools.forEach(pool -> pool.getSpec().setReplicas(3));
            return CompletableFuture.completedFuture(new KafkaAndKafkaNodePools(kafka, kafkaNodePools));
        }

        @Override
        public CompletionStage<KafkaNodePoolStatus> kafkaNodePoolExit(GatekeeperKafkaExitContext context, Kafka kafka, KafkaNodePool kafkaNodePool, KafkaNodePoolStatus status) {
            order.add("exit:" + kafkaNodePool.getMetadata().getName());
            status.setObservedGeneration(1919L);
            return CompletableFuture.completedFuture(status);
        }

        @Override
        public CompletionStage<KafkaStatus> kafkaExit(GatekeeperKafkaExitContext context, Kafka kafka, List<KafkaNodePool> kafkaNodePools, KafkaStatus status) {
            order.add("exit");
            status.setObservedGeneration(1874L);
            return CompletableFuture.completedFuture(status);
        }

        @Override
        public CompletionStage<Void> kafkaDeletion(GatekeeperKafkaDeletionContext context, String namespace, String name) {
            order.add("deletion:" + namespace + "/" + name);
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Modifies the status it received and fails in the exit phase of the node pools or of the Kafka resource
     */
    private record StatusBreakingPlugin(boolean nodePools) implements GatekeeperKafkaMutatingPlugin {
        @Override
        public CompletionStage<KafkaNodePoolStatus> kafkaNodePoolExit(GatekeeperKafkaExitContext context, Kafka kafka, KafkaNodePool kafkaNodePool, KafkaNodePoolStatus status) {
            if (nodePools) {
                status.setNodeIds(List.of());
                throw new IllegalStateException("broken plugin");
            }

            return CompletableFuture.completedFuture(status);
        }

        @Override
        public CompletionStage<KafkaStatus> kafkaExit(GatekeeperKafkaExitContext context, Kafka kafka, List<KafkaNodePool> kafkaNodePools, KafkaStatus status) {
            if (!nodePools) {
                status.setClusterId("broken");
                return CompletableFuture.failedFuture(new IllegalStateException("broken plugin"));
            }

            return CompletableFuture.completedFuture(status);
        }
    }

    /**
     * Fails in the selected phases
     */
    private record RejectingPlugin(boolean entry, boolean exit, boolean deletion) implements GatekeeperKafkaValidatingPlugin {
        private static CompletionStage<Void> maybeFail(boolean fail) {
            return fail ? CompletableFuture.failedFuture(new IllegalArgumentException("rejected by plugin")) : CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> kafkaEntry(GatekeeperKafkaEntryContext context, Kafka kafka, List<KafkaNodePool> kafkaNodePools) {
            return maybeFail(entry);
        }

        @Override
        public CompletionStage<Void> kafkaNodePoolExit(GatekeeperKafkaExitContext context, Kafka kafka, KafkaNodePool kafkaNodePool, KafkaNodePoolStatus status) {
            return maybeFail(exit);
        }

        @Override
        public CompletionStage<Void> kafkaExit(GatekeeperKafkaExitContext context, Kafka kafka, List<KafkaNodePool> kafkaNodePools, KafkaStatus status) {
            return maybeFail(exit);
        }

        @Override
        public CompletionStage<Void> kafkaDeletion(GatekeeperKafkaDeletionContext context, String namespace, String name) {
            return maybeFail(deletion);
        }
    }
}
