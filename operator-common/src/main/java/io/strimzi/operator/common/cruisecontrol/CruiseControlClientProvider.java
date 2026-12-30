/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.cruisecontrol;

import io.fabric8.kubernetes.api.model.Secret;

/**
 * Helper interface to pass different Cruise Control API client implementations
 */
@FunctionalInterface
public interface CruiseControlClientProvider {

    /**
     * Creates an instance of the Cruise Control API client
     *
     * @param idleTimeout           Timeout of the HTTP requests in seconds, or -1 to not set any
     * @param clusterCaCertSecret   Secret with the certificates used to trust the Cruise Control TLS server. Used only
     *                              when TLS is enabled (can be null otherwise).
     * @param ccApiSecret           Cruise Control API Secret. Used only when API authentication is enabled (can be null
     *                              otherwise).
     * @param apiAuthEnabled        Flag indicating if authentication is enabled
     * @param apiSslEnabled         Flag indicating if TLS is enabled
     *
     * @return  Cruise Control API client instance
     */
    CruiseControlApi createCruiseControlClient(int idleTimeout, Secret clusterCaCertSecret, Secret ccApiSecret, boolean apiAuthEnabled, boolean apiSslEnabled);
}
