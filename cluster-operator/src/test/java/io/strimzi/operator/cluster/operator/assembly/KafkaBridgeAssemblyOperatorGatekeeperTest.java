/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.assembly;

import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.strimzi.api.kafka.model.bridge.KafkaBridge;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeBuilder;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeStatus;
import io.strimzi.api.kafka.model.common.Condition;
import io.strimzi.operator.cluster.PlatformFeaturesAvailability;
import io.strimzi.operator.cluster.ResourceUtils;
import io.strimzi.operator.cluster.operator.resource.ResourceOperatorSupplier;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.gatekeeper.GatekeeperPluginFactory;
import io.strimzi.operator.common.model.PasswordGenerator;
import io.strimzi.operator.common.operator.MockCertIssuer;
import io.strimzi.platform.KubernetesVersion;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaBridgeDeletionContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaBridgeEntryContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaBridgeExitContext;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaBridgeMutatingPlugin;
import io.strimzi.plugin.gatekeeper.GatekeeperKafkaBridgeValidatingPlugin;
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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests the integration of the Gatekeeper plugins into the KafkaBridge reconciliation. The test plugins are injected through a
 * thread-local field. So the tests call the createOrUpdate and delete methods directly and use only completed futures to
 * keep the whole reconciliation on the test thread.
 */
@SuppressWarnings({"checkstyle:ClassFanOutComplexity", "checkstyle:ClassDataAbstractionCoupling"})
public class KafkaBridgeAssemblyOperatorGatekeeperTest {
    private static final String NAMESPACE = "my-namespace";
    private static final String NAME = "my-resource";
    private static final String IMAGE = "original:latest";
    private static final String MUTATED_IMAGE = "mutated:latest";
    private static final Reconciliation RECONCILIATION = new Reconciliation("test", KafkaBridge.RESOURCE_KIND, NAMESPACE, NAME);
    private static final KafkaBridge RESOURCE = new KafkaBridgeBuilder()
            .withNewMetadata()
                .withName(NAME)
                .withNamespace(NAMESPACE)
            .endMetadata()
            .withNewSpec()
                .withImage(IMAGE)
                .withReplicas(1)
                .withBootstrapServers("my-kafka:9092")
                .withNewHttp()
                .endHttp()
            .endSpec()
            .build();

    private static Vertx vertx;

    // The order in which the plugin hooks are invoked
    private final List<String> order = new ArrayList<>();

    private ResourceOperatorSupplier supplier;
    private KafkaBridgeAssemblyOperator operator;

    @BeforeEach
    public void beforeEach() {
        supplier = ResourceUtils.supplierWithMocks(false);

        when(supplier.serviceOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.configMapOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.podDisruptionBudgetOperator.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.clusterRoleBindingOperator.reconcile(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.deploymentOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.deploymentOperations.scaleUp(any(), any(), any(), anyInt(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.deploymentOperations.scaleDown(any(), any(), any(), anyInt(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.deploymentOperations.waitForObserved(any(), any(), any(), anyLong(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));
        when(supplier.deploymentOperations.readiness(any(), any(), any(), anyLong(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));

        operator = new KafkaBridgeAssemblyOperator(vertx, new PlatformFeaturesAvailability(false, KubernetesVersion.MINIMAL_SUPPORTED_VERSION),
                new MockCertIssuer(), new PasswordGenerator(10, "a", "a"), supplier, ResourceUtils.dummyClusterOperatorConfig());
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

    private static KafkaBridgeStatus failedStatus(Future<KafkaBridgeStatus> future) {
        Throwable cause = failure(future);
        assertThat(cause, instanceOf(ReconciliationException.class));
        return (KafkaBridgeStatus) ((ReconciliationException) cause).getStatus();
    }

    @Test
    public void testMutatedResourceIsReconciledAndMutatedStatusReturned() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));

        Future<KafkaBridgeStatus> result = operator.createOrUpdate(RECONCILIATION, RESOURCE);

        assertThat(result.succeeded(), is(true));
        assertThat(result.result().getObservedGeneration(), is(1874L));
        assertThat(result.result().getConditions().get(0).getType(), is("Ready"));
        assertThat(order, contains("entry", "exit"));

        ArgumentCaptor<Deployment> captor = ArgumentCaptor.forClass(Deployment.class);
        verify(supplier.deploymentOperations).reconcile(any(), any(), any(), captor.capture());
        assertThat(captor.getValue().getSpec().getTemplate().getSpec().getContainers().get(0).getImage(), is(MUTATED_IMAGE));
    }

    @Test
    public void testEntryRejectionSkipsReconciliationAndRunsExit() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin(), new RejectingPlugin(true, false, false)));

        KafkaBridgeStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, RESOURCE));

        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getConditions().get(0).getType(), is("NotReady"));
        assertThat(status.getConditions().get(0).getReason(), is("IllegalArgumentException"));
        assertThat(status.getConditions().get(0).getMessage(), is("rejected by plugin"));
        assertThat(order, contains("entry", "exit"));
        verify(supplier.deploymentOperations, never()).reconcile(any(), any(), any(), any());
    }

    @Test
    public void testExitRunsWhenReconciliationFails() {
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin()));
        when(supplier.serviceOperations.reconcile(any(), any(), any(), any())).thenReturn(CompletableFuture.failedFuture(new RuntimeException("reconciliation failed")));

        Future<KafkaBridgeStatus> result = operator.createOrUpdate(RECONCILIATION, RESOURCE);
        KafkaBridgeStatus status = failedStatus(result);

        assertThat(result.cause().getCause().getMessage(), is("reconciliation failed"));
        assertThat(status.getObservedGeneration(), is(1874L));
        assertThat(status.getConditions().get(0).getMessage(), is("reconciliation failed"));
        assertThat(order, contains("entry", "exit"));
    }

    @Test
    public void testExitFailureFailsReconciliationAndKeepsChangesFromOtherPlugins() {
        // The exit runs in reverse order => the mutating plugin runs once before and once after the failing plugin
        GatekeeperPluginFactory.initializeForTests(List.of(new MutatingPlugin(), new RejectingPlugin(false, true, false), new MutatingPlugin()));

        KafkaBridgeStatus status = failedStatus(operator.createOrUpdate(RECONCILIATION, RESOURCE));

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

    /**
     * Records the invoked hooks, changes the image in the entry phase and the observed generation in the exit phase
     */
    private final class MutatingPlugin implements GatekeeperKafkaBridgeMutatingPlugin {
        @Override
        public CompletionStage<KafkaBridge> kafkaBridgeEntry(GatekeeperKafkaBridgeEntryContext context, KafkaBridge kafkaBridge) {
            order.add("entry");
            return CompletableFuture.completedFuture(new KafkaBridgeBuilder(kafkaBridge).editSpec().withImage(MUTATED_IMAGE).endSpec().build());
        }

        @Override
        public CompletionStage<KafkaBridgeStatus> kafkaBridgeExit(GatekeeperKafkaBridgeExitContext context, KafkaBridge kafkaBridge, KafkaBridgeStatus status) {
            order.add("exit");
            status.setObservedGeneration(1874L);
            return CompletableFuture.completedFuture(status);
        }

        @Override
        public CompletionStage<Void> kafkaBridgeDeletion(GatekeeperKafkaBridgeDeletionContext context, String namespace, String name) {
            order.add("deletion:" + namespace + "/" + name);
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Fails in the selected phases
     */
    private record RejectingPlugin(boolean entry, boolean exit, boolean deletion) implements GatekeeperKafkaBridgeValidatingPlugin {
        private static CompletionStage<Void> maybeFail(boolean fail) {
            return fail ? CompletableFuture.failedFuture(new IllegalArgumentException("rejected by plugin")) : CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> kafkaBridgeEntry(GatekeeperKafkaBridgeEntryContext context, KafkaBridge kafkaBridge) {
            return maybeFail(entry);
        }

        @Override
        public CompletionStage<Void> kafkaBridgeExit(GatekeeperKafkaBridgeExitContext context, KafkaBridge kafkaBridge, KafkaBridgeStatus status) {
            return maybeFail(exit);
        }

        @Override
        public CompletionStage<Void> kafkaBridgeDeletion(GatekeeperKafkaBridgeDeletionContext context, String namespace, String name) {
            return maybeFail(deletion);
        }
    }
}
