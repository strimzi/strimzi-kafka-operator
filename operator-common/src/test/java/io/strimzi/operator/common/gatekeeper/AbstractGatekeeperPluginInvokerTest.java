/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.gatekeeper;

import io.strimzi.api.kafka.model.user.KafkaUserStatus;
import io.strimzi.api.kafka.model.user.KafkaUserStatusBuilder;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.plugin.gatekeeper.GatekeeperPlugin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class AbstractGatekeeperPluginInvokerTest {
    // Names of the invoked plugins together with the username they received, in the order of the invocation
    private final List<String> invocations = new ArrayList<>();

    @AfterEach
    public void cleanup() {
        GatekeeperPluginFactory.clearTestPlugins();
    }

    //////////////////////////////////////////////////
    // Entry phase
    //////////////////////////////////////////////////

    @Test
    public void testEntryChainsPluginsInConfiguredOrder() {
        // The plugin for another operand should be ignored
        usePlugins(mutator("A"), new TestGatekeeperPluginA(), validator("B"), mutator("C"));

        KafkaUserStatus result = TestInvoker.testEntry(status("0")).toCompletableFuture().join();

        assertThat(invocations, contains("A(0)", "B(0A)", "C(0A)"));
        assertThat(result.getUsername(), is("0AC"));
    }

    @Test
    public void testEntryWithoutPluginsReturnsInitialValue() {
        usePlugins();
        KafkaUserStatus initial = status("0");

        assertThat(TestInvoker.testEntry(initial).toCompletableFuture().join(), is(sameInstance(initial)));
    }

    @Test
    public void testEntryStopsAtFirstFailure() {
        IllegalStateException error = new IllegalStateException("A failed");
        usePlugins(mutator("A", s -> CompletableFuture.failedFuture(error)), mutator("B"));

        assertThat(failure(TestInvoker.testEntry(status("0"))), is(sameInstance(error)));
        assertThat(invocations, contains("A(0)"));
    }

    @Test
    public void testEntryHandlesDirectlyThrownException() {
        IllegalStateException error = new IllegalStateException("A failed");
        usePlugins(validator("A", s -> {
            throw error;
        }), mutator("B"));

        assertThat(failure(TestInvoker.testEntry(status("0"))), is(sameInstance(error)));
        assertThat(invocations, contains("A(0)"));
    }

    //////////////////////////////////////////////////
    // Exit phase
    //////////////////////////////////////////////////

    @Test
    public void testExitChainsPluginsInReverseOrder() {
        // The plugin for another operand should be ignored
        usePlugins(mutator("A"), new TestGatekeeperPluginA(), validator("B"), mutator("C"));

        KafkaUserStatus result = TestInvoker.testExit(status("0")).toCompletableFuture().join();

        assertThat(invocations, contains("C(0)", "B(0C)", "A(0C)"));
        assertThat(result.getUsername(), is("0CA"));
    }

    @Test
    public void testExitWithoutPluginsReturnsOriginalStatus() {
        usePlugins();
        KafkaUserStatus original = status("0");

        assertThat(TestInvoker.testExit(original).toCompletableFuture().join(), is(sameInstance(original)));
    }

    @Test
    public void testExitDoesNotModifyOriginalStatus() {
        usePlugins(mutator("A"));
        KafkaUserStatus original = status("0");

        KafkaUserStatus result = TestInvoker.testExit(original).toCompletableFuture().join();

        assertThat(result, is(not(sameInstance(original))));
        assertThat(result.getUsername(), is("0A"));
        assertThat(original.getUsername(), is("0"));
    }

    @Test
    public void testExitPassesNullStatusToPlugins() {
        List<KafkaUserStatus> received = new ArrayList<>();
        KafkaUserStatus created = status("created");
        usePlugins(mutator("A", s -> {
            received.add(s);
            return CompletableFuture.completedFuture(created);
        }));

        KafkaUserStatus result = TestInvoker.testExit(null).toCompletableFuture().join();

        assertThat(received.size(), is(1));
        assertThat(received.get(0), is(nullValue()));
        assertThat(result, is(sameInstance(created)));
    }

    @Test
    public void testExitFailureDropsOnlyChangesFromFailedPlugin() {
        IllegalStateException error = new IllegalStateException("B failed");
        usePlugins(mutator("A"), mutator("B", s -> {
            s.setUsername("broken");
            return CompletableFuture.failedFuture(error);
        }), mutator("C"));

        ReconciliationException e = exitFailure(status("0"));

        assertThat(invocations, contains("C(0)", "B(0C)", "A(0C)"));
        assertThat(e.getCause(), is(sameInstance(error)));
        assertThat(username(e), is("0CA"));
    }

    @Test
    public void testExitHandlesDirectlyThrownException() {
        IllegalStateException error = new IllegalStateException("B failed");
        usePlugins(mutator("A"), mutator("B", s -> {
            s.setUsername("broken");
            throw error;
        }));

        ReconciliationException e = exitFailure(status("0"));

        assertThat(invocations, contains("B(0)", "A(0)"));
        assertThat(e.getCause(), is(sameInstance(error)));
        assertThat(username(e), is("0A"));
    }

    @Test
    public void testExitHandlesFailedValidatingPlugin() {
        IllegalStateException error = new IllegalStateException("B failed");
        usePlugins(mutator("A"), validator("B", s -> CompletableFuture.failedFuture(error)), mutator("C"));

        ReconciliationException e = exitFailure(status("0"));

        assertThat(invocations, contains("C(0)", "B(0C)", "A(0C)"));
        assertThat(e.getCause(), is(sameInstance(error)));
        assertThat(username(e), is("0CA"));
    }

    @Test
    public void testExitHandlesNullReturnedByPlugin() {
        usePlugins(mutator("A"), mutator("B", s -> CompletableFuture.completedFuture(null)));

        ReconciliationException e = exitFailure(status("0"));

        assertThat(invocations, contains("B(0)", "A(0)"));
        assertThat(e.getCause(), is(instanceOf(NullPointerException.class)));
        assertThat(e.getCause().getMessage(), is("The Gatekeeper plugin returned null instead of a status"));
        assertThat(username(e), is("0A"));
    }

    @Test
    public void testExitReportsErrorFromFirstInvokedFailedPlugin() {
        IllegalStateException errorA = new IllegalStateException("A failed");
        IllegalStateException errorC = new IllegalStateException("C failed");
        usePlugins(
                mutator("A", s -> CompletableFuture.failedFuture(errorA)),
                mutator("B"),
                mutator("C", s -> CompletableFuture.failedFuture(errorC)));

        ReconciliationException e = exitFailure(status("0"));

        // The exit phase runs in the reverse order => C fails first
        assertThat(invocations, contains("C(0)", "B(0)", "A(0B)"));
        assertThat(e.getCause(), is(sameInstance(errorC)));
        assertThat(username(e), is("0B"));
    }

    //////////////////////////////////////////////////
    // Deletion
    //////////////////////////////////////////////////

    @Test
    public void testDeletionInvokesPluginsInConfiguredOrder() {
        Mutator a = mutator("A");
        Validator b = validator("B");
        usePlugins(a, new TestGatekeeperPluginA(), b);
        List<GatekeeperPlugin> deleted = new ArrayList<>();

        TestInvoker.testDeletion(plugin -> {
            deleted.add(plugin);
            return CompletableFuture.completedFuture(null);
        }).toCompletableFuture().join();

        assertThat(deleted, contains(sameInstance(a), sameInstance(b)));
    }

    @Test
    public void testDeletionStopsAtFirstFailure() {
        Mutator a = mutator("A");
        usePlugins(a, validator("B"));
        IllegalStateException error = new IllegalStateException("A failed");
        List<GatekeeperPlugin> deleted = new ArrayList<>();

        Throwable failure = failure(TestInvoker.testDeletion(plugin -> {
            deleted.add(plugin);
            return CompletableFuture.failedFuture(error);
        }));

        assertThat(failure, is(sameInstance(error)));
        assertThat(deleted, contains(sameInstance(a)));
    }

    //////////////////////////////////////////////////
    // Copying
    //////////////////////////////////////////////////

    @Test
    public void testCopyList() {
        KafkaUserStatus original = status("0");

        List<KafkaUserStatus> copies = AbstractGatekeeperPluginInvoker.copyList(List.of(original), TestInvoker::copyStatus);

        assertThat(copies, is(List.of(original)));
        assertThat(copies.get(0), is(not(sameInstance(original))));
        assertThat(AbstractGatekeeperPluginInvoker.copyList(List.of(), TestInvoker::copyStatus), is(empty()));
        assertThat(AbstractGatekeeperPluginInvoker.copyList(null, TestInvoker::copyStatus), is(nullValue()));
    }

    //////////////////////////////////////////////////
    // Helper methods and classes
    //////////////////////////////////////////////////

    private static void usePlugins(GatekeeperPlugin... plugins) {
        GatekeeperPluginFactory.initializeForTests(List.of(plugins));
    }

    private static KafkaUserStatus status(String username) {
        return new KafkaUserStatusBuilder().withUsername(username).build();
    }

    private static String username(ReconciliationException e) {
        return ((KafkaUserStatus) e.getStatus()).getUsername();
    }

    private static Throwable failure(CompletionStage<?> stage) {
        return assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join()).getCause();
    }

    private static ReconciliationException exitFailure(KafkaUserStatus status) {
        Throwable failure = failure(TestInvoker.testExit(status));
        assertThat(failure, is(instanceOf(ReconciliationException.class)));
        return (ReconciliationException) failure;
    }

    /**
     * Creates a mutating plugin which appends its name to the username
     */
    private Mutator mutator(String name) {
        return mutator(name, status -> {
            status.setUsername(status.getUsername() + name);
            return CompletableFuture.completedFuture(status);
        });
    }

    private Mutator mutator(String name, Function<KafkaUserStatus, CompletionStage<KafkaUserStatus>> action) {
        return status -> {
            recordInvocation(name, status);
            return action.apply(status);
        };
    }

    private Validator validator(String name) {
        return validator(name, status -> CompletableFuture.completedFuture(null));
    }

    private Validator validator(String name, Function<KafkaUserStatus, CompletionStage<Void>> action) {
        return status -> {
            recordInvocation(name, status);
            return action.apply(status);
        };
    }

    private void recordInvocation(String name, KafkaUserStatus status) {
        invocations.add(name + "(" + (status == null ? null : status.getUsername()) + ")");
    }

    private interface Mutator extends GatekeeperPlugin {
        CompletionStage<KafkaUserStatus> mutate(KafkaUserStatus status);
    }

    private interface Validator extends GatekeeperPlugin {
        CompletionStage<Void> validate(KafkaUserStatus status);
    }

    /**
     * Exposes the protected methods for a test operand
     */
    private static class TestInvoker extends AbstractGatekeeperPluginInvoker {
        static CompletionStage<KafkaUserStatus> testEntry(KafkaUserStatus value) {
            return entry(Mutator.class, Validator.class, value, Mutator::mutate, Validator::validate);
        }

        static CompletionStage<KafkaUserStatus> testExit(KafkaUserStatus status) {
            return exit(Mutator.class, Validator.class, status, TestInvoker::copyStatus, Mutator::mutate, Validator::validate);
        }

        static CompletionStage<Void> testDeletion(Function<GatekeeperPlugin, CompletionStage<Void>> invoke) {
            return deletion(Mutator.class, Validator.class, invoke);
        }

        static KafkaUserStatus copyStatus(KafkaUserStatus status) {
            return new KafkaUserStatusBuilder(status).build();
        }
    }
}
