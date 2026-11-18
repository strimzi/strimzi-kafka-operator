/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.cruisecontrol;

import io.fabric8.kubernetes.api.model.Secret;

/**
 * Class to provide the real Cruise Control API client which connects to the actual Cruise Control REST API
 */
public class DefaultCruiseControlClientProvider implements CruiseControlClientProvider {
    /**
     * Constructor
     */
    public DefaultCruiseControlClientProvider() { }

    @Override
    public CruiseControlApi createCruiseControlClient(int idleTimeout, Secret clusterCaCertSecret, Secret ccApiSecret, boolean apiAuthEnabled, boolean apiSslEnabled) {
        return new CruiseControlApiImpl(idleTimeout, clusterCaCertSecret, ccApiSecret, apiAuthEnabled, apiSslEnabled);
    }
}
