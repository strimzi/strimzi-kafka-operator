/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.gatekeeper;

import io.strimzi.api.kafka.model.bridge.KafkaBridge;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeStatus;
import io.strimzi.api.kafka.model.bridge.KafkaBridgeStatusBuilder;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.vertx.core.Future;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests the handling of unexpected errors in the exit phase, which cannot be triggered by a failing plugin. The regular
 * behavior is covered by the Gatekeeper tests of the individual assembly operators.
 */
public class GatekeeperReconciliationUtilsTest {
    private static final Throwable UNEXPECTED_ERROR = new IllegalStateException("unexpected error");

    private final KafkaBridgeStatus status = new KafkaBridgeStatusBuilder()
            .withUrl("my-url")
            .addNewCondition()
                .withType("Ready")
                .withStatus("True")
            .endCondition()
            .build();

    @Test
    public void testUnexpectedExitErrorFailsReconciliationWithComputedStatus() {
        ReconciliationException e = runFailingExit(null);

        assertThat(e.getCause(), is(sameInstance(UNEXPECTED_ERROR)));
        assertThat(e.getStatus(), is(sameInstance(status)));
        assertThat(status.getUrl(), is("my-url"));
        assertThat(status.getConditions().size(), is(1));
        assertThat(status.getConditions().get(0).getType(), is("NotReady"));
        assertThat(status.getConditions().get(0).getReason(), is("IllegalStateException"));
        assertThat(status.getConditions().get(0).getMessage(), is("unexpected error"));
    }

    @Test
    public void testUnexpectedExitErrorDoesNotHideReconciliationError() {
        Throwable reconciliationError = new IllegalArgumentException("reconciliation failed");

        ReconciliationException e = runFailingExit(reconciliationError);

        assertThat(e.getCause(), is(sameInstance(reconciliationError)));
        assertThat(e.getStatus(), is(sameInstance(status)));
    }

    private ReconciliationException runFailingExit(Throwable reconciliationError) {
        Future<KafkaBridgeStatus> result = GatekeeperReconciliationUtils.runExit(
                Reconciliation.DUMMY_RECONCILIATION,
                new KafkaBridge(),
                status,
                reconciliationError,
                (resource, currentStatus) -> CompletableFuture.failedFuture(new CompletionException(UNEXPECTED_ERROR)));

        assertThat(result.failed(), is(true));
        assertThat(result.cause(), is(instanceOf(ReconciliationException.class)));
        return (ReconciliationException) result.cause();
    }
}
