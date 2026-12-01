/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.performance.report;

import io.strimzi.systemtest.performance.PerformanceConstants;

/**
 * Fluent builder for the Topic Operator performance reports. It maps the Topic Operator specific parameters to the
 * corresponding {@link PerformanceConstants} keys.
 * <p>
 * Some parameters accept both {@code String} and {@code int}, because the capacity tests configure the Topic Operator
 * using {@code String} values while the scalability tests use {@code int} values.
 */
public class TopicOperatorDataBuilder extends BasePerformanceDataBuilder<TopicOperatorDataBuilder> {
    private static final String REPORT_DIRECTORY = "topic-operator";

    /**
     * Constructor
     *
     * @param reporter  Topic Operator performance reporter used to write the performance data
     */
    TopicOperatorDataBuilder(TopicOperatorPerformanceReporter reporter) {
        super(reporter, REPORT_DIRECTORY);
    }

    @Override
    protected TopicOperatorDataBuilder self() {
        return this;
    }

    /**
     * @param maxQueueSize  Maximum queue size
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withMaxQueueSize(String maxQueueSize) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_MAX_QUEUE_SIZE, maxQueueSize);
    }

    /**
     * @param maxQueueSize  Maximum queue size
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withMaxQueueSize(int maxQueueSize) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_MAX_QUEUE_SIZE, maxQueueSize);
    }

    /**
     * @param maxBatchSize  Maximum batch size
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withMaxBatchSize(String maxBatchSize) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_MAX_BATCH_SIZE, maxBatchSize);
    }

    /**
     * @param maxBatchSize  Maximum batch size
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withMaxBatchSize(int maxBatchSize) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_MAX_BATCH_SIZE, maxBatchSize);
    }

    /**
     * @param maxBatchLingerMs  Maximum batch linger time in milliseconds
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withMaxBatchLingerMs(String maxBatchLingerMs) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_MAX_BATCH_LINGER_MS, maxBatchLingerMs);
    }

    /**
     * @param maxBatchLingerMs  Maximum batch linger time in milliseconds
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withMaxBatchLingerMs(int maxBatchLingerMs) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_MAX_BATCH_LINGER_MS, maxBatchLingerMs);
    }

    /**
     * @param numberOfTopics    Number of KafkaTopics used in the test
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withNumberOfTopics(int numberOfTopics) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_NUMBER_OF_TOPICS, numberOfTopics);
    }

    /**
     * @param numberOfEvents    Number of events processed in the test
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withNumberOfEvents(int numberOfEvents) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_NUMBER_OF_EVENTS, numberOfEvents);
    }

    /**
     * @param processType   Type of the KafkaTopic processing (e.g., TOPIC-CONCURRENT)
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withProcessType(String processType) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_IN_PROCESS_TYPE, processType);
    }

    /**
     * @param successfulKafkaTopicsCreated  Number of successfully created KafkaTopics
     *
     * @return  This builder
     */
    public TopicOperatorDataBuilder withSuccessfulKafkaTopicsCreated(int successfulKafkaTopicsCreated) {
        return withAttribute(PerformanceConstants.TOPIC_OPERATOR_OUT_SUCCESSFUL_KAFKA_TOPICS_CREATED, successfulKafkaTopicsCreated);
    }
}
