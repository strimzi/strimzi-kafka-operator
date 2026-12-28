/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.gatekeeper;

import io.fabric8.kubernetes.client.CustomResource;
import io.strimzi.api.kafka.model.common.Spec;
import io.strimzi.api.kafka.model.kafka.Status;
import io.strimzi.operator.cluster.operator.VertxUtil;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.Util;
import io.strimzi.operator.common.model.StatusUtils;
import io.vertx.core.Future;
import io.vertx.core.Promise;

import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Utilities for surrounding the reconciliations of the Cluster Operator operands with the Gatekeeper plugin phases.
 */
public class GatekeeperReconciliationUtils {
    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(GatekeeperReconciliationUtils.class);

    private GatekeeperReconciliationUtils() { }

    /**
     * Runs a create-or-update reconciliation surrounded by the Gatekeeper entry and exit phases.
     *
     * @param reconciliation    Reconciliation marker
     * @param resource          The custom resource being reconciled
     * @param statusSupplier    Supplier of a fresh status, used to build the status carrying the error when the
     *                          reconciliation fails without producing one (for example, when the entry phase rejects it)
     * @param entry             The entry phase invoker for the resource kind. It receives the resource and returns the
     *                          possibly mutated resource.
     * @param reconcile         The actual reconciliation logic. It receives the resource returned by the entry phase and
     *                          returns the computed status. On failure it should fail with a {@link ReconciliationException}
     *                          carrying the status which should be persisted.
     * @param exit              The exit phase invoker for the resource kind. It receives the original resource and the
     *                          computed status and returns the possibly mutated status.
     *
     * @param <T>   Type of the custom resource
     * @param <P>   Type of the custom resource spec
     * @param <S>   Type of the custom resource status
     *
     * @return  Future that completes with the status after it passed through the exit phase
     */
    public static <T extends CustomResource<P, S>, P extends Spec, S extends Status> Future<S> createOrUpdateWrapper(
            Reconciliation reconciliation,
            T resource,
            Supplier<S> statusSupplier,
            Function<T, CompletionStage<T>> entry,
            Function<T, Future<S>> reconcile,
            BiFunction<T, S, CompletionStage<S>> exit
    ) {
        Promise<S> promise = Promise.promise();

        VertxUtil.toFuture(entry.apply(resource))
                .compose(reconcile)
                .onComplete(reconcileResult -> {
                    if (reconcileResult.succeeded()) {
                        // The reconciliation succeeded => run the exit phase on the computed status and complete with it
                        runExit(reconciliation, resource, reconcileResult.result(), null, exit)
                                .onComplete(promise);
                    } else if (reconcileResult.cause() instanceof ReconciliationException e) {
                        // The reconciliation failed but produced a status => run the exit phase on it, but keep the
                        // reconciliation failure so that the status is persisted and the reconciliation is still failed
                        @SuppressWarnings("unchecked")
                        S status = (S) e.getStatus();
                        runExit(reconciliation, resource, status, e.getCause(), exit)
                                .onComplete(promise);
                    } else {
                        // The reconciliation failed without producing a status (for example, the entry phase rejected it).
                        // Following the proposal, this is treated as a reconciliation failure: a status carrying the error
                        // is built, the exit phase still runs on it, and the reconciliation fails with a
                        // ReconciliationException so that the status is persisted.
                        // The plugin chain might wrap the error in a CompletionException, so it is unwrapped to report the
                        // actual error.
                        Throwable cause = Util.maybeUnwrapCompletionException(reconcileResult.cause());
                        S status = statusSupplier.get();
                        StatusUtils.setStatusConditionAndObservedGeneration(resource, status, cause);
                        runExit(reconciliation, resource, status, cause, exit)
                                .onComplete(promise);
                    }
                });

        return promise.future();
    }

    /**
     * Runs the exit phase. When the reconciliation already failed, the returned Future always fails with the original error.
     * When the reconciliation succeeded, but some of the exit plugins failed, the reconciliation fails as well and the
     * {@code Ready} condition is replaced with the error from the plugin. In both cases, the changes done to the status by
     * the plugins that did not fail are kept. If the exit phase fails with an unexpected error which does not provide any
     * status, the status computed by the reconciliation is used instead.
     *
     * @param reconciliation        Reconciliation marker
     * @param resource              The custom resource passed to the exit phase
     * @param status                The status computed by the reconciliation
     * @param reconciliationError   The error that caused the reconciliation to fail or null if the reconciliation succeeded
     * @param exit                  The exit phase invoker for the resource kind
     *
     * @param <T>   Type of the custom resource
     * @param <S>   Type of the custom resource status
     *
     * @return  Future that completes with the status after it passed through the exit phase or fails with
     *          {@link ReconciliationException} with the status which should be persisted
     */
    static <T, S extends Status> Future<S> runExit(
            Reconciliation reconciliation,
            T resource,
            S status,
            Throwable reconciliationError,
            BiFunction<T, S, CompletionStage<S>> exit
    ) {
        return VertxUtil.toFuture(exit.apply(resource, status))
                .transform(exitResult -> {
                    if (exitResult.succeeded()) {
                        return reconciliationError == null
                                ? Future.succeededFuture(exitResult.result())
                                : Future.failedFuture(new ReconciliationException(exitResult.result(), reconciliationError));
                    }

                    Throwable exitError = Util.maybeUnwrapCompletionException(exitResult.cause());
                    LOGGER.errorCr(reconciliation, "Gatekeeper exit plugins failed", exitError);

                    // The plugin failures are reported with the status from the plugins that did not fail. For any other
                    // (unexpected) error, the status computed before the exit phase is used.
                    Status failedStatus = status;
                    Throwable failure = exitError;
                    if (exitError instanceof ReconciliationException e) {
                        failedStatus = e.getStatus();
                        failure = e.getCause();
                    }

                    if (reconciliationError == null) {
                        StatusUtils.replaceReadyWithNotReady(failedStatus, failure);
                        return Future.failedFuture(new ReconciliationException(failedStatus, failure));
                    } else {
                        return Future.failedFuture(new ReconciliationException(failedStatus, reconciliationError));
                    }
                });
    }
}
