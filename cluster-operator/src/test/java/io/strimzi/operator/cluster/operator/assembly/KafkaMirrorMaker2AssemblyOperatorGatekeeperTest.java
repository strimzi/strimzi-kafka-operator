/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.strimzi.api.kafka.model.common.Condition;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2Builder;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2MirrorSpecBuilder;
import io.strimzi.api.kafka.model.mirrormaker2.KafkaMirrorMaker2Status;
import io.strimzi.api.kafka.model.podset.StrimziPodSet;
import io.strimzi.operator.cluster.PlatformFeaturesAvailability;
import io.strimzi.operator.cluster.ResourceUtils;
import io.strimzi.operator.cluster.model.PodSetUtils;
import io.strimzi.operator.cluster.operator.resource.ResourceOperatorSupplier;
import io.strimzi.operator.common.Annotations;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.gatekeeper.GatekeeperPluginFactory;
import io.strimzi.operator.common.model.Labels;
import io.strimzi.operator.common.operator.resource.ReconcileResult;
import io.strimzi.platform.KubernetesVersion;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaMirrorMaker2DeletionContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaMirrorMaker2EntryContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaMirrorMaker2ExitContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaMirrorMaker2MutatingPlugin;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaMirrorMaker2ValidatingPlugin;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests the integration of the Gatekeeper plugins into the KafkaMirrorMaker2 reconciliation. The test plugins are injected through a
 * thread-local field. So the tests call the createOrUpdate and delete methods directly and use only completed futures to
 * keep the whole reconciliation on the test thread.
 */
@SuppressWarnings({"checkstyle:ClassFanOutComplexity", "checkstyle:ClassDataAbstractionCoupling"})
public class KafkaMirrorMaker2AssemblyOperatorGatekeeperTest {
    private static final String NAMESPACE = "my-namespace";
    private static final String NAME = "my-resource";
    private static final String IMAGE = "original:latest";
    private static final String MUTATED_IMAGE = "mutated:latest";
    private static final Reconciliation RECONCILIATION = new Reconciliation("test", KafkaMirrorMaker2.RESOURCE_KIND, NAMESPACE, NAME);
    private static final KafkaMirrorMaker2 RESOURCE = new KafkaMirrorMaker2Builder()
            .withNewMetadata()
                .withName(NAME)
                .withNamespace(NAMESPACE)
            .endMetadata()
            .withNewSpec()
                .withImage(IMAGE)
                .withReplicas(1)
                .withNewTarget()
                    .withAlias("target")
                    .withGroupId("my-mm2-group")
                    .withConfigStorageTopic("my-mm2-config")
                    .withOffsetStorageTopic("my-mm2-offset")
                    .withStatusStorageTopic("my-mm2-status")
                    .withBootstrapServers("target:9092")
                .endTarget()
                .withMirrors(new KafkaMirrorMaker2MirrorSpecBuilder()
                        .withNewSource()
                            .withAlias("source")
                            .withBootstrapServers("source:9092")
                        .endSource()
                        // We do not configure any connectors to avoid mocking the Connect REST API
                        .build())
            .endSpec()
            .build();

    private static Vertx vertx;

    // The order in which the plugin hooks are invoked
    private final List<String> order = new ArrayList<>();

    private ResourceOperatorSupplier supplier;
    private KafkaMirrorMaker2AssemblyOperator operator;

    @BeforeEach
    public void beforeEach() {
        supplier = ResourceUtils.supplierWithMocks(false);

        when(supplier.serviceOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.configMapOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.podDisruptionBudgetOperator.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.clusterRoleBindingOperator.reconcile(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.networkPolicyOperator.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.secretOperations.getAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.secretOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.strimziPodSetOperator.getAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.strimziPodSetOperator.readiness(any(), any(), any(), anyLong(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.strimziPodSetOperator.reconcile(any(), any(), any(), any())).thenAnswer(i -> CompletableFuture.completedFuture(ReconcileResult.created(i.getArgument(3))));
        when(supplier.podOperations.listAsync(any(), any(Labels.class))).thenReturn(CompletableFuture.completedFuture(List.of()));
        when(supplier.podOperations.getAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.podOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.podOperations.readiness(any(), any(), any(), anyLong(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));

        KafkaConnectApi connectApi = mock(KafkaConnectApi.class);
        when(connectApi.list(any(), any(), anyInt())).thenReturn(CompletableFuture.completedFuture(new ArrayList<>()));

        operator = new KafkaMirrorMaker2AssemblyOperator(vertx, new PlatformFeaturesAvailability(false, KubernetesVersion.MINIMAL_SUPPORTED_VERSION),
                supplier, ResourceUtils.dummyClusterOperatorConfig(), x -> connectApi);
    }

    @BeforeAll
    public static void beforeAll() {
        vertx = Vertx.vertx();
    }

    @AfterAll
    public static void afterAll() {
        vertx.close();
    }

    @AfterEach
    public void afterEach() {
        GatekeeperPluginFactory.clearTestPlugins();
    }

    private static Throwable failure(Future<?> future) {
        assertThat(future.isComplete(), is(true));
        assertThat(future.failed(), is(true));
        return future.cause();
    }

    private static KafkaMirrorMaker2Status failedStatus(Future<KafkaMirrorMaker2Status> future) {
        Throwable cause = failure(future);
        assertThat(cause, instanceOf(ReconciliationException.class));
        return (KafkaMirrorMaker2Status) ((ReconciliationException) cause).getStatus();
    }

    @Test
    public void testMutatedResourceIsReconciledAndMutatedStatusReturned() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));

        Future<KafkaMirrorMaker2Status> result = operator.createOrUpdate(RECONCILIATION, RESOURCE);

        assertThat(result.succeeded(), is(true));
        assertThat(result.result().getObservedGeneration(), is(1874L));
        assertThat(result.result().getConditions().get(0).getType(), is("Ready"));
        assertThat(order, contains("entry", "exit"));

        ArgumentCaptor<StrimziPodSet> captor = ArgumentCaptor.forClass(StrimziPodSet.class);
        verify(supplier.strimziPodSetOperator).reconcile(any(), any(), any(), captor.capture());
        assertThat(PodSetUtils.podSetToPods(captor.getValue()).get(0).getSpec().getContainers().get(0).getImage(), is(MUTATED_IMAGE));
    }

    @Test
    public void testEntryRejectionSkipsReconciliationAndRunsExit() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin(), new RejectingPlugin(true, false, false)));

        KafkaMirrorMaker2Status status = failedStatus(operator.createOrUpdate(RECONCILIATION, RESOURCE));

        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getConditions().get(0).getType(), is("NotReady"));
        assertThat(status.getConditions().get(0).getReason(), is("IllegalArgumentException"));
        assertThat(status.getConditions().get(0).getMessage(), is("rejected by plugin"));
        assertThat(order, contains("entry", "exit"));
        verify(supplier.strimziPodSetOperator, never()).reconcile(any(), any(), any(), any());
    }

    @Test
    public void testExitRunsWhenReconciliationFails() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));
        when(supplier.serviceOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.failedFuture(new RuntimeException("reconciliation failed")));

        Future<KafkaMirrorMaker2Status> result = operator.createOrUpdate(RECONCILIATION, RESOURCE);
        KafkaMirrorMaker2Status status = failedStatus(result);

        assertThat(result.cause().getCause().getMessage(), is("reconciliation failed"));
        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getConditions().get(0).getMessage(), is("reconciliation failed"));
        assertThat(order, contains("entry", "exit"));
    }

    @Test
    public void testExitFailureFailsReconciliationAndKeepsChangesFromOtherPlugins() {
        // The exit runs in reverse order => the mutating plugin runs once before and once after the failing plugin
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin(), new RejectingPlugin(false, true, false), new MutatingPlugin()));

        KafkaMirrorMaker2Status status = failedStatus(operator.createOrUpdate(RECONCILIATION, RESOURCE));

        assertThat(order, contains("entry", "entry", "exit", "exit"));
        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getConditions().stream().map(Condition::getType).toList(), is(List.of("NotReady")));
        assertThat(status.getConditions().get(0).getReason(), is("IllegalArgumentException"));
        assertThat(status.getConditions().get(0).getMessage(), is("rejected by plugin"));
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

        failure(operator.delete(RECONCILIATION));

        verify(supplier.clusterRoleBindingOperator).reconcile(any(), any(), isNull());
        assertThat(order, is(empty()));
    }

    @Test
    public void testAnnotationRemovalDoesNotPersistMutatedResource() {
        KafkaMirrorMaker2 stored = new KafkaMirrorMaker2Builder(RESOURCE)
                .editMetadata()
                    .withAnnotations(Map.of(Annotations.ANNO_STRIMZI_IO_RESTART_CONNECTOR, "my-connector", "other", "value"))
                .endMetadata()
                .build();
        KafkaMirrorMaker2 mutated = new KafkaMirrorMaker2Builder(stored).editSpec().withImage(MUTATED_IMAGE).endSpec().build();
        when(supplier.mirrorMaker2Operator.getAsync(NAMESPACE, NAME)).thenReturn(CompletableFuture.completedFuture(stored));
        when(supplier.mirrorMaker2Operator.patchAsync(any(), any())).thenReturn(CompletableFuture.completedFuture(null));

        assertThat(operator.removeRestartAnnotation(RECONCILIATION, mutated).succeeded(), is(true));

        ArgumentCaptor<KafkaMirrorMaker2> captor = ArgumentCaptor.forClass(KafkaMirrorMaker2.class);
        verify(supplier.mirrorMaker2Operator).patchAsync(any(), captor.capture());
        assertThat(captor.getValue().getSpec().getImage(), is(IMAGE));
        assertThat(captor.getValue().getMetadata().getAnnotations(), is(Map.of("other", "value")));
    }

    /**
     * Records the invoked hooks, changes the image in the entry phase and the observed generation in the exit phase
     */
    private final class MutatingPlugin implements GatekeeperKafkaMirrorMaker2MutatingPlugin {
        @Override
        public CompletionStage<KafkaMirrorMaker2> kafkaMirrorMaker2Entry(GatekeeperKafkaMirrorMaker2EntryContext context, KafkaMirrorMaker2 kafkaMirrorMaker2) {
            order.add("entry");
            return CompletableFuture.completedFuture(new KafkaMirrorMaker2Builder(kafkaMirrorMaker2).editSpec().withImage(MUTATED_IMAGE).endSpec().build());
        }

        @Override
        public CompletionStage<KafkaMirrorMaker2Status> kafkaMirrorMaker2Exit(GatekeeperKafkaMirrorMaker2ExitContext context, KafkaMirrorMaker2 kafkaMirrorMaker2, KafkaMirrorMaker2Status status) {
            order.add("exit");
            status.setObservedGeneration(1874L);
            return CompletableFuture.completedFuture(status);
        }

        @Override
        public CompletionStage<Void> kafkaMirrorMaker2Deletion(GatekeeperKafkaMirrorMaker2DeletionContext context, String namespace, String name) {
            order.add("deletion:" + namespace + "/" + name);
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Fails in the selected phases
     */
    private record RejectingPlugin(boolean entry, boolean exit, boolean deletion) implements GatekeeperKafkaMirrorMaker2ValidatingPlugin {
        private static CompletionStage<Void> maybeFail(boolean fail) {
            return fail ? CompletableFuture.failedFuture(new IllegalArgumentException("rejected by plugin")) : CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> kafkaMirrorMaker2Entry(GatekeeperKafkaMirrorMaker2EntryContext context, KafkaMirrorMaker2 kafkaMirrorMaker2) {
            return maybeFail(entry);
        }

        @Override
        public CompletionStage<Void> kafkaMirrorMaker2Exit(GatekeeperKafkaMirrorMaker2ExitContext context, KafkaMirrorMaker2 kafkaMirrorMaker2, KafkaMirrorMaker2Status status) {
            return maybeFail(exit);
        }

        @Override
        public CompletionStage<Void> kafkaMirrorMaker2Deletion(GatekeeperKafkaMirrorMaker2DeletionContext context, String namespace, String name) {
            return maybeFail(deletion);
        }
    }
}
