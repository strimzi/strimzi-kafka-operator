/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.performance.report;

import io.strimzi.systemtest.performance.PerformanceConstants;
import io.strimzi.systemtest.performance.utils.UserOperatorPerformanceUtils.LatencyMetrics;
import io.strimzi.systemtest.storage.TestStorage;

import java.io.IOException;

/**
 * Fluent builder for the User Operator performance reports. It maps the User Operator specific parameters to the
 * corresponding {@link PerformanceConstants} keys.
 * <p>
 * Some parameters accept both {@code String} and {@code int}, because the capacity tests configure the User Operator
 * using {@code String} values while the scalability and latency tests use {@code int} values.
 */
public class UserOperatorDataBuilder extends BasePerformanceDataBuilder<UserOperatorDataBuilder> {
    private static final String REPORT_DIRECTORY = "user-operator";

    /**
     * Constructor
     *
     * @param reporter  User Operator performance reporter used to write the performance data
     */
    UserOperatorDataBuilder(UserOperatorPerformanceReporter reporter) {
        super(reporter, REPORT_DIRECTORY);
    }

    @Override
    protected UserOperatorDataBuilder self() {
        return this;
    }

    /**
     * @param operationTimeoutMs    Operation timeout in milliseconds
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withOperationTimeoutMs(String operationTimeoutMs) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_OPERATION_TIMEOUT_MS, operationTimeoutMs);
    }

    /**
     * @param workQueueSize     Work queue size
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withWorkQueueSize(String workQueueSize) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_WORK_QUEUE_SIZE, workQueueSize);
    }

    /**
     * @param workQueueSize     Work queue size
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withWorkQueueSize(int workQueueSize) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_WORK_QUEUE_SIZE, workQueueSize);
    }

    /**
     * @param controllerThreadPoolSize  Controller thread pool size
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withControllerThreadPoolSize(String controllerThreadPoolSize) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_CONTROLLER_THREAD_POOL_SIZE, controllerThreadPoolSize);
    }

    /**
     * @param cacheRefreshIntervalMs    Cache refresh interval in milliseconds
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withCacheRefreshIntervalMs(String cacheRefreshIntervalMs) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_CACHE_REFRESH_INTERVAL_MS, cacheRefreshIntervalMs);
    }

    /**
     * @param batchQueueSize    Batch queue size
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withBatchQueueSize(String batchQueueSize) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_BATCH_QUEUE_SIZE, batchQueueSize);
    }

    /**
     * @param batchMaximumBlockSize     Maximum batch block size
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withBatchMaximumBlockSize(String batchMaximumBlockSize) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_BATCH_MAXIMUM_BLOCK_SIZE, batchMaximumBlockSize);
    }

    /**
     * @param batchMaximumBlockSize     Maximum batch block size
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withBatchMaximumBlockSize(int batchMaximumBlockSize) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_BATCH_MAXIMUM_BLOCK_SIZE, batchMaximumBlockSize);
    }

    /**
     * @param batchMaximumBlockTimeMs   Maximum batch block time in milliseconds
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withBatchMaximumBlockTimeMs(String batchMaximumBlockTimeMs) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_BATCH_MAXIMUM_BLOCK_TIME_MS, batchMaximumBlockTimeMs);
    }

    /**
     * @param batchMaximumBlockTimeMs   Maximum batch block time in milliseconds
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withBatchMaximumBlockTimeMs(int batchMaximumBlockTimeMs) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_BATCH_MAXIMUM_BLOCK_TIME_MS, batchMaximumBlockTimeMs);
    }

    /**
     * @param userOperationsThreadPoolSize  User operations thread pool size
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withUserOperationsThreadPoolSize(String userOperationsThreadPoolSize) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_USER_OPERATIONS_THREAD_POOL_SIZE, userOperationsThreadPoolSize);
    }

    /**
     * @param numberOfKafkaUsers    Number of KafkaUsers used in the test
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withNumberOfKafkaUsers(int numberOfKafkaUsers) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_IN_NUMBER_OF_KAFKA_USERS, numberOfKafkaUsers);
    }

    /**
     * @param successfulKafkaUsersCreated   Number of successfully created KafkaUsers
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withSuccessfulKafkaUsersCreated(int successfulKafkaUsersCreated) {
        return withAttribute(PerformanceConstants.USER_OPERATOR_OUT_SUCCESSFUL_KAFKA_USERS_CREATED, successfulKafkaUsersCreated);
    }

    /**
     * Sets the minimum, maximum, average, P50, P95 and P99 latencies (in this order).
     *
     * @param latencyMetrics    Measured latency metrics
     *
     * @return  This builder
     */
    public UserOperatorDataBuilder withLatencyMetrics(LatencyMetrics latencyMetrics) {
        return withAttribute(PerformanceConstants.OPERATOR_OUT_MIN_LATENCY, latencyMetrics.min())
            .withAttribute(PerformanceConstants.OPERATOR_OUT_MAX_LATENCY, latencyMetrics.max())
            .withAttribute(PerformanceConstants.OPERATOR_OUT_AVERAGE_LATENCY, latencyMetrics.average())
            .withAttribute(PerformanceConstants.OPERATOR_OUT_P50_LATENCY, latencyMetrics.p50())
            .withAttribute(PerformanceConstants.OPERATOR_OUT_P95_LATENCY, latencyMetrics.p95())
            .withAttribute(PerformanceConstants.OPERATOR_OUT_P99_LATENCY, latencyMetrics.p99());
    }

    /**
     * Logs the collected performance attributes as a latency use case report.
     *
     * @param testStorage   Test storage with the namespace and name of the Kafka cluster used in the test
     *
     * @throws IOException  If writing the report fails
     */
    public void logLatency(TestStorage testStorage) throws IOException {
        log(testStorage, PerformanceConstants.GENERAL_LATENCY_USE_CASE);
    }
}
