/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.gatekeeper;

import io.strimzi.api.kafka.model.kafka.Status;
import io.strimzi.operator.common.ReconciliationException;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.Util;
import io.strimzi.plugin.gatekeeper.GatekeeperPlugin;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * Abstract class for invoking the Strimzi Gatekeeper plugins during reconciliations. It provides a common
 * implementation of the plugin invocation logic, which is used by the concrete invokers for each operator.
 */
public abstract class AbstractGatekeeperPluginInvoker {
    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(AbstractGatekeeperPluginInvoker.class);

    /**
     * Invokes the entry phase of all the plugins of one operand - both mutating and validating - as a single chain in the
     * configured order. Based on the interface each plugin implements, it is invoked either as a mutating or as a
     * validating plugin. A mutating plugin receives the current value, and the (possibly modified) value it returns is
     * passed to the next plugin. A validating plugin is invoked through the {@code validate} function (which is expected
     * to pass it only copies of the resources) and the original value is passed on unchanged. The chain stops, completing
     * exceptionally, as soon as any plugin fails.
     *
     * @param mutatingType      The mutating plugin interface for this operand
     * @param validatingType    The validating plugin interface for this operand
     * @param initialValue      The initial value passed to the first plugin
     * @param mutate            Function invoking a mutating plugin with the current value
     * @param validate          Function invoking a validating plugin with the current value
     * @param <M>               The type of the mutating plugin
     * @param <D>               The type of the validating plugin
     * @param <V>               The type of the value chained through the plugins
     *
     * @return  A completion stage with the value produced by the last plugin (or the initial value if there are none)
     */
    protected static <M, D, V> CompletionStage<V> entry(
            Class<M> mutatingType,
            Class<D> validatingType,
            V initialValue,
            BiFunction<M, V, CompletionStage<V>> mutate,
            BiFunction<D, V, CompletionStage<Void>> validate) {
        CompletionStage<V> result = CompletableFuture.completedFuture(initialValue);

        for (GatekeeperPlugin plugin : plugins(mutatingType, validatingType)) {
            result = result.thenCompose(current -> invoke(plugin, mutatingType, validatingType, current, mutate, validate));
        }

        return result;
    }

    /**
     * Invokes the exit phase of all the plugins of one operand - both mutating and validating - as a single chain in the
     * reverse of the configured order. The plugins are invoked in the same way as in the entry phase, but a failing plugin
     * does not stop the chain and does not affect the other plugins: Its changes to the status are dropped, and the next
     * plugin receives the status as it was before the failing plugin. When any of the plugins fails, the returned stage
     * fails after all the plugins were invoked.
     *
     * @param mutatingType      The mutating plugin interface for this operand
     * @param validatingType    The validating plugin interface for this operand
     * @param status            The status passed to the first plugin. It is never modified, the plugins receive only copies.
     * @param copy              Function creating a deep copy of the status
     * @param mutate            Function invoking a mutating plugin with the current status
     * @param validate          Function invoking a validating plugin with the current status
     * @param <M>               The type of the mutating plugin
     * @param <D>               The type of the validating plugin
     * @param <S>               The type of the status chained through the plugins
     *
     * @return  A completion stage with the status after it passed through all the plugins. When any of the plugins failed,
     *          it fails with a {@link ReconciliationException} with the status produced by the plugins that did not fail
     *          and with the error from the first failed plugin.
     */
    protected static <M, D, S extends Status> CompletionStage<S> exit(
            Class<M> mutatingType,
            Class<D> validatingType,
            S status,
            UnaryOperator<S> copy,
            BiFunction<M, S, CompletionStage<S>> mutate,
            BiFunction<D, S, CompletionStage<Void>> validate) {
        List<GatekeeperPlugin> plugins = plugins(mutatingType, validatingType);
        Collections.reverse(plugins);

        // The plugins are invoked one after another => the list is never modified concurrently
        List<Throwable> failures = new ArrayList<>();
        CompletionStage<S> result = CompletableFuture.completedFuture(status);

        for (GatekeeperPlugin plugin : plugins) {
            result = result.thenCompose(current -> CompletableFuture.completedFuture(copy(current, copy))
                    // Invoked from a new stage to handle also the exceptions thrown directly by the plugin
                    .thenCompose(currentCopy -> invoke(plugin, mutatingType, validatingType, currentCopy, mutate, validate))
                    .thenApply(newStatus -> Objects.requireNonNull(newStatus, "The Gatekeeper plugin returned null instead of a status"))
                    .exceptionally(error -> {
                        Throwable cause = Util.maybeUnwrapCompletionException(error);
                        LOGGER.errorOp("Gatekeeper plugin {} failed in the exit phase and its changes to the status are ignored", plugin.getClass().getName(), cause);
                        failures.add(cause);
                        return current;
                    }));
        }

        return result.thenCompose(finalStatus -> failures.isEmpty()
                ? CompletableFuture.completedFuture(finalStatus)
                : CompletableFuture.failedFuture(new ReconciliationException(finalStatus, failures.get(0))));
    }

    /**
     * Collects the plugins of one operand - both mutating and validating - in the configured order
     */
    private static List<GatekeeperPlugin> plugins(Class<?> mutatingType, Class<?> validatingType) {
        List<GatekeeperPlugin> plugins = new ArrayList<>();

        for (GatekeeperPlugin plugin : GatekeeperPluginFactory.getPlugins()) {
            if (mutatingType.isInstance(plugin) || validatingType.isInstance(plugin)) {
                plugins.add(plugin);
            }
        }

        return plugins;
    }

    /**
     * Invokes a single plugin as a mutating or validating plugin based on the interface it implements
     */
    private static <M, D, V> CompletionStage<V> invoke(
            GatekeeperPlugin plugin,
            Class<M> mutatingType,
            Class<D> validatingType,
            V current,
            BiFunction<M, V, CompletionStage<V>> mutate,
            BiFunction<D, V, CompletionStage<Void>> validate) {
        if (mutatingType.isInstance(plugin)) {
            return mutate.apply(mutatingType.cast(plugin), current);
        } else {
            return validate.apply(validatingType.cast(plugin), current).thenApply(ignored -> current);
        }
    }

    /**
     * Creates a deep copy of a value for a validating plugin, but only when the value is not {@code null}. A
     * {@code null} value (for example, a custom resource or status during a deletion) is passed through as {@code null}
     * instead of being turned into an empty copy, so that the plugins can recognize it.
     *
     * @param value     The value to copy, or {@code null}
     * @param copy      Function creating the deep copy
     * @param <T>       The type of the value
     *
     * @return  A deep copy of the value, or {@code null} when the value is {@code null}
     */
    protected static <T> T copy(T value, UnaryOperator<T> copy) {
        return value == null ? null : copy.apply(value);
    }

    /**
     * Creates a deep copy of a list of values for a validating plugin, but only when the list is not {@code null}. Each
     * item is copied using the given function. A {@code null} list is passed through as {@code null}.
     *
     * @param values    The list of values to copy, or {@code null}
     * @param copy      Function creating the deep copy of a single item
     * @param <T>       The type of the items
     *
     * @return  A new list with the deep copies of the items, or {@code null} when the list is {@code null}
     */
    protected static <T> List<T> copyList(List<T> values, UnaryOperator<T> copy) {
        return values == null ? null : values.stream().map(copy).toList();
    }

    /**
     * Invokes the deletion hooks of all the plugins of one operand - both mutating and validating - as a single ordered
     * chain. The plugins are collected in the configured order, and the chain stops, completing exceptionally, as soon as
     * one of them fails. The deletion hook is declared separately on the mutating and validating plugin interfaces, so
     * the caller's {@code invoke} function performs the dispatch to whichever of the two the plugin implements.
     *
     * @param mutatingType      The mutating plugin interface of the operand
     * @param validatingType    The validating plugin interface of the operand
     * @param invoke            Function invoking the deletion hook of one plugin (a mutating or validating plugin)
     *
     * @return  A completion stage that completes when all the deletion hooks completed
     */
    protected static CompletionStage<Void> deletion(Class<? extends GatekeeperPlugin> mutatingType, Class<? extends GatekeeperPlugin> validatingType, Function<GatekeeperPlugin, CompletionStage<Void>> invoke) {
        CompletionStage<Void> result = CompletableFuture.completedFuture(null);

        for (GatekeeperPlugin plugin : GatekeeperPluginFactory.getPlugins()) {
            if (mutatingType.isInstance(plugin) || validatingType.isInstance(plugin)) {
                result = result.thenCompose(ignored -> invoke.apply(plugin));
            }
        }

        return result;
    }
}
