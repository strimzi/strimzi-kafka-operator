/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.performance.report;

import io.strimzi.systemtest.Environment;
import io.strimzi.systemtest.performance.PerformanceConstants;
import io.strimzi.systemtest.performance.TimeHolder;
import io.strimzi.systemtest.storage.TestStorage;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Base class for the fluent builders, which collect the performance attributes of a single performance test run and
 * log them using a {@link BasePerformanceReporter}. It holds the attributes shared by all operators and hides the
 * report directory, the timestamp and the base performance directory from the performance tests.
 * <p>
 * The attributes are reported in the order in which they are set. A builder instance represents a single report and
 * is not thread-safe.
 *
 * @param <T>   Type of the concrete builder
 */
public abstract class BasePerformanceDataBuilder<T extends BasePerformanceDataBuilder<T>> {
    private final BasePerformanceReporter reporter;
    private final String reportDirectory;
    private final Map<String, Object> performanceAttributes = new LinkedHashMap<>();

    /**
     * Constructor
     *
     * @param reporter          Reporter used to write the performance data
     * @param reportDirectory   Directory (relative to the performance directory) where the reports are stored
     */
    protected BasePerformanceDataBuilder(BasePerformanceReporter reporter, String reportDirectory) {
        this.reporter = reporter;
        this.reportDirectory = reportDirectory;
    }

    /**
     * @return  This builder typed as the concrete builder
     */
    protected abstract T self();

    /**
     * Sets a performance attribute.
     *
     * @param key       Name of the performance attribute (one of the {@link PerformanceConstants})
     * @param value     Value of the performance attribute
     *
     * @return  This builder
     */
    protected T withAttribute(String key, Object value) {
        performanceAttributes.put(key, value);
        return self();
    }

    /**
     * Sets the measured reconciliation interval.
     *
     * @param reconciliationIntervalMs  Reconciliation interval in milliseconds
     *
     * @return  This builder
     */
    public T withReconciliationIntervalMs(long reconciliationIntervalMs) {
        return withAttribute(PerformanceConstants.OPERATOR_OUT_RECONCILIATION_INTERVAL, reconciliationIntervalMs);
    }

    /**
     * Sets the history of the metrics collected during the test.
     *
     * @param metricsHistory    Metrics history mapping the collection time to the collected metrics
     *
     * @return  This builder
     */
    public T withMetricsHistory(Map<Long, Map<String, List<Double>>> metricsHistory) {
        return withAttribute(PerformanceConstants.METRICS_HISTORY, metricsHistory);
    }

    /**
     * Logs the collected performance attributes as a capacity use case report.
     *
     * @param testStorage   Test storage with the namespace and name of the Kafka cluster used in the test
     *
     * @throws IOException  If writing the report fails
     */
    public void logCapacity(TestStorage testStorage) throws IOException {
        log(testStorage, PerformanceConstants.GENERAL_CAPACITY_USE_CASE);
    }

    /**
     * Logs the collected performance attributes as a scalability use case report.
     *
     * @param testStorage   Test storage with the namespace and name of the Kafka cluster used in the test
     *
     * @throws IOException  If writing the report fails
     */
    public void logScalability(TestStorage testStorage) throws IOException {
        log(testStorage, PerformanceConstants.GENERAL_SCALABILITY_USE_CASE);
    }

    /**
     * Logs the collected performance attributes as a report of the given use case.
     *
     * @param testStorage   Test storage with the namespace and name of the Kafka cluster used in the test
     * @param useCase       Name of the use case
     *
     * @throws IOException  If writing the report fails
     */
    protected void log(TestStorage testStorage, String useCase) throws IOException {
        reporter.logPerformanceData(testStorage, performanceAttributes, reportDirectory + "/" + useCase, TimeHolder.getActualTime(), Environment.PERFORMANCE_DIR);
    }
}
