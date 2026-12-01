/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.cluster.operator.resource.cruisecontrol;

import io.fabric8.kubernetes.api.model.HTTPHeader;
import io.fabric8.kubernetes.api.model.Secret;
import io.strimzi.operator.common.CruiseControlUtil;
import io.strimzi.operator.common.Reconciliation;
import io.strimzi.operator.common.ReconciliationLogger;
import io.strimzi.operator.common.StrimziTimeoutException;
import io.strimzi.operator.common.Util;
import io.strimzi.operator.common.auth.PemTrustSet;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlApiProperties;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlEndpoints;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlHeaders;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlParameters;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlRebalanceKeys;
import io.strimzi.operator.common.model.cruisecontrol.CruiseControlUserTaskStatus;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.StreamSupport;

import static io.strimzi.operator.common.model.cruisecontrol.CruiseControlHeaders.USER_TASK_ID_HEADER;

/**
 * Implementation of the Cruise Control API client
 */
public class CruiseControlApiImpl implements CruiseControlApi {
    private static final ReconciliationLogger LOGGER = ReconciliationLogger.create(CruiseControlApiImpl.class);
    private static final JsonMapper JSON_MAPPER = new JsonMapper();
    /**
     * Default timeout for the HTTP client (-1 means use the clients default)
     */
    public static final int HTTP_DEFAULT_IDLE_TIMEOUT_SECONDS = -1;
    private static final String STATUS_KEY = "Status";
    private final long idleTimeout;
    private final boolean apiSslEnabled;
    private final HTTPHeader authHttpHeader;
    private final HttpClient httpClient;

    /**
     * Constructor
     *
     * @param idleTimeout           Idle timeout
     * @param clusterCaCertSecret   Cluster CA certificate Secret, used to trust the Cruise Control TLS server. Used only
     *                              when TLS is enabled (can be null otherwise).
     * @param ccApiSecret           Cruise Control API Secret. Used only when API authentication is enabled (can be null
     *                              otherwise).
     * @param apiAuthEnabled        Flag indicating if authentication is enabled
     * @param apiSslEnabled         Flag indicating if TLS is enabled
     */
    public CruiseControlApiImpl(int idleTimeout, Secret clusterCaCertSecret, Secret ccApiSecret, Boolean apiAuthEnabled, boolean apiSslEnabled) {
        this.idleTimeout = idleTimeout;
        this.apiSslEnabled = apiSslEnabled;
        this.authHttpHeader = getAuthHttpHeader(apiAuthEnabled, ccApiSecret);
        this.httpClient = buildHttpClient(apiSslEnabled, clusterCaCertSecret);
    }

    @Override
    public CompletionStage<CruiseControlStateResponse> getCruiseControlState(Reconciliation reconciliation, String host, int port, boolean verbose, String substates) {
        PathBuilder pathBuilder = new PathBuilder(CruiseControlEndpoints.STATE)
                .withParameter(CruiseControlParameters.JSON, "true")
                .withParameter(CruiseControlParameters.VERBOSE, String.valueOf(verbose));

        if (substates != null) {
            pathBuilder.withParameter(CruiseControlParameters.SUBSTATES, substates);
        }

        String path = pathBuilder.build();

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(String.format("%s://%s:%d%s", apiSslEnabled ? "https" : "http", host, port, path)))
                .GET();

        if (authHttpHeader != null) {
            builder.header(authHttpHeader.getName(), authHttpHeader.getValue());
        }

        if (idleTimeout != HTTP_DEFAULT_IDLE_TIMEOUT_SECONDS) {
            builder.timeout(Duration.ofSeconds(idleTimeout));
        }

        HttpRequest request = builder.build();
        LOGGER.traceOp("Request: {}", request);

        LOGGER.debugCr(reconciliation, "Sending GET request to {} with substates={}", path, substates);
        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .thenCompose(response -> {
                    LOGGER.traceCr(reconciliation, "Response: {}, body: {}", response, response.body());
                    int statusCode = response.statusCode();
                    if (statusCode == 200 || statusCode == 201) {
                        String userTaskID = response.headers().firstValue(CruiseControlHeaders.USER_TASK_ID_HEADER).orElse("");
                        JsonNode json = parseToJsonNode(response.body());

                        LOGGER.debugCr(reconciliation, "Got {} response to GET request to {}: userTaskID = {}", response.statusCode(), path, userTaskID);
                        if (json.has(CC_REST_API_ERROR_KEY)) {
                            return CompletableFuture.failedFuture(new CruiseControlRestException(
                                    "Error for request: " + host + ":" + port + path + ". Server returned: " +
                                            json.get(CC_REST_API_ERROR_KEY)));
                        } else {
                            return CompletableFuture.completedFuture(new CruiseControlStateResponse(userTaskID, json));
                        }
                    } else {
                        return CompletableFuture.failedFuture(new CruiseControlRestException(
                                "Unexpected status code " + response.statusCode() + " for request to " + host + ":" + port + path));
                    }
                })
                .exceptionally(ex -> {
                    throw httpExceptionHandler(ex, request.method(), idleTimeout);
                });
    }

    @Override
    public CompletionStage<GoalViolationInfo> getGoalViolations(Reconciliation reconciliation, String host, int port) {
        return getCruiseControlState(reconciliation, host, port, false, "anomaly_detector")
                .thenCompose(response -> parseGoalViolations(reconciliation, response))
                .exceptionally(error -> {
                    LOGGER.warnCr(reconciliation, "Failed to query Cruise Control for goal violations", error);
                    return null;
                });
    }

    private CompletableFuture<GoalViolationInfo> parseGoalViolations(Reconciliation reconciliation, CruiseControlStateResponse response) {
        if (response == null || response.getJson() == null) {
            return CompletableFuture.completedFuture(null);
        }

        JsonNode jsonResponse = response.getJson();
        JsonNode anomalyDetectorState = jsonResponse.get("AnomalyDetectorState");
        if (anomalyDetectorState == null) {
            return CompletableFuture.completedFuture(null);
        }

        // Check for goal violations
        ArrayNode recentGoalViolations = (ArrayNode) anomalyDetectorState.get("recentGoalViolations");
        if (recentGoalViolations == null || recentGoalViolations.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        JsonNode recentViolation = null;
        Instant detectionTime = null;
        for (JsonNode violation : recentGoalViolations) {
            Instant violationTime = parseDetectionTime(reconciliation, violation);
            if (violationTime != null && (detectionTime == null || violationTime.isAfter(detectionTime))) {
                detectionTime = violationTime;
                recentViolation = violation;
            }
        }

        if (recentViolation == null || detectionTime == null) {
            return CompletableFuture.completedFuture(null);
        }

        ArrayNode fixableViolatedGoals = (ArrayNode) recentViolation.get("fixableViolatedGoals");
        ArrayNode unfixableViolatedGoals = (ArrayNode) recentViolation.get("unfixableViolatedGoals");

        boolean hasFixable = fixableViolatedGoals != null && !fixableViolatedGoals.isEmpty();
        boolean hasUnfixable = unfixableViolatedGoals != null && !unfixableViolatedGoals.isEmpty();

        if (!hasFixable && !hasUnfixable) {
            return CompletableFuture.completedFuture(null);
        }

        List<String> fixableGoals = toStringList(fixableViolatedGoals);
        List<String> unfixableGoals = toStringList(unfixableViolatedGoals);

        GoalViolationInfo.Fixability fixability;
        if (hasFixable && hasUnfixable) {
            fixability = GoalViolationInfo.Fixability.MIXED;
            LOGGER.warnCr(reconciliation, "Goal violations detected at {} with both fixable and unfixable goals", detectionTime);
        } else if (hasUnfixable) {
            fixability = GoalViolationInfo.Fixability.UNFIXABLE;
            LOGGER.warnCr(reconciliation, "Goal violations detected at {} but all goals are unfixable", detectionTime);
        } else {
            fixability = GoalViolationInfo.Fixability.FIXABLE;
            LOGGER.debugCr(reconciliation, "Found fixable goal violations detected at {}", detectionTime);
        }

        return CompletableFuture.completedFuture(new GoalViolationInfo(detectionTime, fixability, fixableGoals, unfixableGoals));
    }

    private List<String> toStringList(ArrayNode arrayNode) {
        if (arrayNode == null || arrayNode.isEmpty()) {
            return List.of();
        }
        return StreamSupport.stream(arrayNode.spliterator(), false)
                .map(JsonNode::asString)
                .toList();
    }

    private Instant parseDetectionTime(Reconciliation reconciliation, JsonNode violation) {
        // Try detectionMs first (CC returns epoch milliseconds in JSON format)
        if (violation.has("detectionMs")) {
            JsonNode node = violation.get("detectionMs");
            if (node.isNumber()) {
                return Instant.ofEpochMilli(node.asLong());
            }
        }

        // Fallback to detectionDate (string format from CC API)
        if (violation.has("detectionDate")) {
            JsonNode node = violation.get("detectionDate");
            if (node.isString()) {
                try {
                    return Instant.parse(node.asString());
                } catch (Exception e) {
                    LOGGER.warnCr(reconciliation, "Failed to parse detection time '{}' from CC response", node.asString());
                    return null;
                }
            } else if (node.isNumber()) {
                return Instant.ofEpochMilli(node.asLong());
            }
        }
        return null;
    }

    private static HTTPHeader generateAuthHttpHeader(String user, String password) {
        String headerName = "Authorization";
        String headerValue = CruiseControlUtil.buildBasicAuthValue(user, password);
        return new HTTPHeader(headerName, headerValue);
    }

    protected static HTTPHeader getAuthHttpHeader(boolean apiAuthEnabled, Secret apiSecret) {
        if (apiAuthEnabled) {
            String password = Util.decodeStringFieldFromSecret(apiSecret, CruiseControlApiProperties.REBALANCE_OPERATOR_PASSWORD_KEY);
            return generateAuthHttpHeader(CruiseControlApiProperties.REBALANCE_OPERATOR_USERNAME, password);
        } else {
            return null;
        }
    }

    private static HttpClient buildHttpClient(boolean apiSslEnabled, Secret clusterCaCertSecret) {
        try {
            HttpClient.Builder builder = HttpClient.newBuilder()
                    .followRedirects(HttpClient.Redirect.NEVER);
            if (apiSslEnabled) {
                PemTrustSet pemTrustSet = new PemTrustSet(clusterCaCertSecret);
                String trustManagerFactoryAlgorithm = TrustManagerFactory.getDefaultAlgorithm();
                TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(trustManagerFactoryAlgorithm);
                trustManagerFactory.init(pemTrustSet.trustStore());

                SSLContext sslContext = SSLContext.getInstance("TLSv1.3");
                sslContext.init(null, trustManagerFactory.getTrustManagers(), null);

                builder.sslContext(sslContext);
            }
            return builder.build();
        } catch (Throwable t) {
            throw new RuntimeException(String.format("HTTP client build failed: %s", t.getMessage()));
        }
    }

    private JsonNode parseToJsonNode(String responseBody) {
        JsonNode json;
        try {
            json = JSON_MAPPER.readTree(responseBody);
        } catch (JacksonException e) {
            throw new CruiseControlRestException(
                    "Failed to deserialize the response: " + e);
        }
        return json;
    }

    private CompletionStage<CruiseControlRebalanceResponse> internalRebalance(Reconciliation reconciliation, String host, int port, String path, String userTaskId) {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(String.format("%s://%s:%d%s", apiSslEnabled ? "https" : "http", host, port, path)))
                .POST(HttpRequest.BodyPublishers.noBody());

        if (authHttpHeader != null) {
            builder.header(authHttpHeader.getName(), authHttpHeader.getValue());
        }

        if (userTaskId != null) {
            builder.header(USER_TASK_ID_HEADER, userTaskId);
        }

        if (idleTimeout != HTTP_DEFAULT_IDLE_TIMEOUT_SECONDS) {
            builder.timeout(Duration.ofSeconds(idleTimeout));
        }

        HttpRequest request = builder.build();
        LOGGER.traceOp("Request: {}", request);

        LOGGER.debugCr(reconciliation, "Sending POST request to {} with userTaskID {}", path, userTaskId);
        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .thenCompose(response -> {
                    // send request and handle response
                    LOGGER.traceCr(reconciliation, "Response: {}, body: {}", response, response.body());
                    int statusCode = response.statusCode();
                    String userTaskID = response.headers().firstValue(USER_TASK_ID_HEADER).orElse("");

                    if (statusCode == 200 || statusCode == 201) {
                        JsonNode json = parseToJsonNode(response.body());
                        LOGGER.debugCr(reconciliation, "Got {} response to POST request to {} : userTaskID = {}", response.statusCode(), path, userTaskID);
                        if (json.has(CC_REST_API_ERROR_KEY)) {
                            return CompletableFuture.failedFuture(new CruiseControlRestException(
                                    "Error for request: " + host + ":" + port + path + ". Server returned: " +
                                            json.get(CC_REST_API_ERROR_KEY).asString()));
                        } else {
                            return CompletableFuture.completedFuture(new CruiseControlRebalanceResponse(userTaskID, json));
                        }
                    } else if (statusCode == 202) {
                        JsonNode json = parseToJsonNode(response.body());
                        LOGGER.debugCr(reconciliation, "Got {} response to POST request to {} : userTaskID = {}", response.statusCode(), path, userTaskID);
                        CruiseControlRebalanceResponse ccResponse = new CruiseControlRebalanceResponse(userTaskID, json);
                        if (json.has(CC_REST_API_PROGRESS_KEY)) {
                            // If the response contains a "progress" key then the rebalance proposal has not yet completed processing
                            ccResponse.setProposalStillCalculating(true);
                        } else {
                            return CompletableFuture.failedFuture(new CruiseControlRestException(
                                    "Error for request: " + host + ":" + port + path +
                                            ". 202 Status code did not contain progress key. Server returned: " +
                                            ccResponse.getJson().toString()));
                        }
                        return CompletableFuture.completedFuture(ccResponse);
                    } else if (statusCode == 500) {
                        JsonNode json = parseToJsonNode(response.body());
                        LOGGER.debugCr(reconciliation, "Got {} response to POST request to {} : userTaskID = {}", response.statusCode(), path, userTaskID);
                        if ((json.has(CC_REST_API_ERROR_KEY))) {
                            String errorString = json.get(CC_REST_API_ERROR_KEY).asString();
                            // If there was a client side error, check whether it was due to not enough data being available ...
                            if (errorString.contains("NotEnoughValidWindowsException")) {
                                CruiseControlRebalanceResponse ccResponse = new CruiseControlRebalanceResponse(userTaskID, json);
                                ccResponse.setNotEnoughDataForProposal(true);
                                return CompletableFuture.completedFuture(ccResponse);
                                // ... or one or more brokers doesn't exist on a add/remove brokers rebalance request
                            } else if (errorString.contains("IllegalArgumentException") &&
                                    errorString.contains("does not exist.")) {
                                return CompletableFuture.failedFuture(new IllegalArgumentException("Some/all brokers specified don't exist"));
                            } else {
                                // If there was any other kind of error propagate this to the operator
                                return CompletableFuture.failedFuture(new CruiseControlRestException(
                                        "Error for request: " + host + ":" + port + path + ". Server returned: " +
                                                errorString));
                            }
                        } else {
                            return CompletableFuture.failedFuture(new CruiseControlRestException(
                                    "Error for request: " + host + ":" + port + path + ". Server returned: " +
                                            json));
                        }
                    } else {
                        return CompletableFuture.failedFuture(new CruiseControlRestException(
                                "Unexpected status code " + response.statusCode() + " for request to " + host + ":" + port + path));
                    }
                })
                .exceptionally(ex -> {
                    throw httpExceptionHandler(ex, request.method(), idleTimeout);
                });
    }

    @Override
    public CompletionStage<CruiseControlRebalanceResponse> rebalance(Reconciliation reconciliation, String host, int port, RebalanceOptions options, String userTaskId) {
        if (options == null && userTaskId == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Either rebalance options or user task ID should be supplied, both were null"));
        }

        String path = new PathBuilder(CruiseControlEndpoints.REBALANCE)
                .withParameter(CruiseControlParameters.JSON, "true")
                .withRebalanceParameters(options)
                .build();

        return internalRebalance(reconciliation, host, port, path, userTaskId);
    }

    @Override
    public CompletionStage<CruiseControlRebalanceResponse> addBroker(Reconciliation reconciliation, String host, int port, AddBrokerOptions options, String userTaskId) {
        if (options == null && userTaskId == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Either add broker options or user task ID should be supplied, both were null"));
        }

        String path = new PathBuilder(CruiseControlEndpoints.ADD_BROKER)
                .withParameter(CruiseControlParameters.JSON, "true")
                .withAddBrokerParameters(options)
                .build();

        return internalRebalance(reconciliation, host, port, path, userTaskId);
    }

    @Override
    public CompletionStage<CruiseControlRebalanceResponse> removeBroker(Reconciliation reconciliation, String host, int port, RemoveBrokerOptions options, String userTaskId) {
        if (options == null && userTaskId == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Either remove broker options or user task ID should be supplied, both were null"));
        }

        String path = new PathBuilder(CruiseControlEndpoints.REMOVE_BROKER)
                .withParameter(CruiseControlParameters.JSON, "true")
                .withRemoveBrokerParameters(options)
                .build();

        return internalRebalance(reconciliation, host, port, path, userTaskId);
    }

    @Override
    public CompletionStage<CruiseControlRebalanceResponse> removeDisks(Reconciliation reconciliation, String host, int port, RemoveDisksOptions options, String userTaskId) {
        if (options == null && userTaskId == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Either remove disks options or user task ID should be supplied, both were null"));
        }

        String path = new PathBuilder(CruiseControlEndpoints.REMOVE_DISKS)
                .withParameter(CruiseControlParameters.JSON, "true")
                .withRemoveBrokerDisksParameters(options)
                .build();

        return internalRebalance(reconciliation, host, port, path, userTaskId);
    }

    @Override
    public CompletionStage<CruiseControlUserTasksResponse> getUserTaskStatus(Reconciliation reconciliation, String host, int port, String userTaskId) {
        PathBuilder pathBuilder = new PathBuilder(CruiseControlEndpoints.USER_TASKS)
                        .withParameter(CruiseControlParameters.JSON, "true")
                        .withParameter(CruiseControlParameters.FETCH_COMPLETE, "true");

        if (userTaskId != null) {
            pathBuilder.withParameter(CruiseControlParameters.USER_TASK_IDS, userTaskId);
        }

        String path = pathBuilder.build();

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(String.format("%s://%s:%d%s", apiSslEnabled ? "https" : "http", host, port, path)))
                .GET();

        if (authHttpHeader != null) {
            builder.header(authHttpHeader.getName(), authHttpHeader.getValue());
        }

        if (idleTimeout != HTTP_DEFAULT_IDLE_TIMEOUT_SECONDS) {
            builder.timeout(Duration.ofSeconds(idleTimeout));
        }

        HttpRequest request = builder.build();
        LOGGER.traceOp("Request: {}", request);

        LOGGER.debugCr(reconciliation, "Sending GET request to {}", path);
        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .thenCompose(response -> {
                    // send request and handle response
                    LOGGER.traceCr(reconciliation, "Response: {}, body: {}", response, response.body());
                    int statusCode = response.statusCode();
                    String userTaskID = response.headers().firstValue(USER_TASK_ID_HEADER).orElse("");

                    if (statusCode == 200 || statusCode == 201) {
                        JsonNode json = parseToJsonNode(response.body());
                        ArrayNode userTasks = (ArrayNode) json.get("userTasks");
                        ObjectNode statusJson = JSON_MAPPER.createObjectNode();
                        if (userTasks.isEmpty()) {
                            // This may happen if:
                            // 1. Cruise Control restarted so resetting the state because the tasks queue is not persisted
                            // 2. Task's retention time expired, or the cache has become full
                            return CompletableFuture.completedFuture(new CruiseControlUserTasksResponse(userTaskID, statusJson));
                        } else {
                            JsonNode jsonUserTask = userTasks.get(0);
                            String taskStatusStr = jsonUserTask.get(STATUS_KEY).asString();
                            LOGGER.debugCr(reconciliation, "Got {} response to GET request to {} : userTaskID = {}, status = {}", response.statusCode(), path, userTaskID, taskStatusStr);
                            // This should not be an error with a 200 status but we play it safe
                            if (jsonUserTask.has(CC_REST_API_ERROR_KEY)) {
                                return CompletableFuture.failedFuture(new CruiseControlRestException(
                                        "Error for request: " + host + ":" + port + path + ". Server returned: " +
                                                json.get(CC_REST_API_ERROR_KEY).asString()));
                            }

                            statusJson.put(STATUS_KEY, taskStatusStr);
                            CruiseControlUserTaskStatus taskStatus = CruiseControlUserTaskStatus.lookup(taskStatusStr);
                            switch (taskStatus) {
                                case ACTIVE:
                                    // If the status is ACTIVE there will not be a "summary" so we skip pulling the summary key
                                    break;
                                case IN_EXECUTION:
                                    // Tasks in execution will be rebalance tasks, so their original response will contain the summary of the rebalance they are executing
                                    // We handle these in the same way as COMPLETED tasks so we drop down to that case.
                                case COMPLETED:
                                    // Completed tasks will have the original rebalance proposal summary in their original response
                                    // The original response is not Json, therefore it needs to be parsed
                                    JsonNode originalResponse = parseToJsonNode(jsonUserTask.get(
                                                CruiseControlRebalanceKeys.ORIGINAL_RESPONSE.getKey()).asString());
                                    statusJson.set(CruiseControlRebalanceKeys.SUMMARY.getKey(),
                                            originalResponse.get(CruiseControlRebalanceKeys.SUMMARY.getKey()));
                                    // Extract the load before/after information for the brokers
                                    JsonNode loadBeforeOptJsonObject = originalResponse.get(CruiseControlRebalanceKeys.LOAD_BEFORE_OPTIMIZATION.getKey());
                                    if (loadBeforeOptJsonObject != null) {
                                        statusJson.set(
                                                CruiseControlRebalanceKeys.LOAD_BEFORE_OPTIMIZATION.getKey(),
                                                loadBeforeOptJsonObject);
                                    }
                                    statusJson.set(
                                            CruiseControlRebalanceKeys.LOAD_AFTER_OPTIMIZATION.getKey(),
                                            originalResponse.get(CruiseControlRebalanceKeys.LOAD_AFTER_OPTIMIZATION.getKey()));
                                    break;
                                case COMPLETED_WITH_ERROR:
                                    // Completed with error tasks will have "CompletedWithError" as their original response, which is not Json.
                                    statusJson.set(CruiseControlRebalanceKeys.SUMMARY.getKey(), jsonUserTask.get(CruiseControlRebalanceKeys.ORIGINAL_RESPONSE.getKey()));
                                    break;
                                default:
                                    throw new IllegalStateException("Unexpected user task status: " + taskStatus);
                            }
                            return CompletableFuture.completedFuture(new CruiseControlUserTasksResponse(userTaskID, statusJson));
                        }
                    } else if (statusCode == 500) {
                        JsonNode json = parseToJsonNode(response.body());
                        LOGGER.debugCr(reconciliation, "Got {} response to GET request to {} : userTaskID = {}", response.statusCode(), path, userTaskID);
                        String errorString;
                        if (json.has(CC_REST_API_ERROR_KEY)) {
                            errorString = json.get(CC_REST_API_ERROR_KEY).asString();
                        } else {
                            errorString = json.toString();
                        }
                        if (errorString.matches(".*" + "There are already \\d+ active user tasks, which has reached the servlet capacity." + ".*")) {
                            LOGGER.debugCr(reconciliation, errorString);
                            CruiseControlUserTasksResponse ccResponse = new CruiseControlUserTasksResponse(userTaskID, json);
                            ccResponse.setMaxActiveUserTasksReached(true);
                            return CompletableFuture.completedFuture(ccResponse);
                        } else {
                            return CompletableFuture.failedFuture(new CruiseControlRestException(
                                    "Error for request: " + host + ":" + port + path + ". Server returned: " + errorString));
                        }
                    } else {
                        return CompletableFuture.failedFuture(new CruiseControlRestException(
                                "Unexpected status code " + response.statusCode() + " for GET request to " +
                                        host + ":" + port + path));
                    }
                })
                .exceptionally(ex -> {
                    throw httpExceptionHandler(ex, request.method(), idleTimeout);
                });
    }

    @Override
    public CompletionStage<CruiseControlResponse> stopExecution(Reconciliation reconciliation, String host, int port) {
        String path = new PathBuilder(CruiseControlEndpoints.STOP)
                        .withParameter(CruiseControlParameters.JSON, "true").build();

        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(String.format("%s://%s:%d%s", apiSslEnabled ? "https" : "http", host, port, path)))
                .POST(HttpRequest.BodyPublishers.noBody());

        if (authHttpHeader != null) {
            builder.header(authHttpHeader.getName(), authHttpHeader.getValue());
        }

        if (idleTimeout != HTTP_DEFAULT_IDLE_TIMEOUT_SECONDS) {
            builder.timeout(Duration.ofSeconds(idleTimeout));
        }

        HttpRequest request = builder.build();
        LOGGER.traceOp("Request: {}", request);

        LOGGER.debugCr(reconciliation, "Sending POST request to {}", path);
        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .thenCompose(response -> {
                    // send request and handle response
                    LOGGER.traceCr(reconciliation, "Response: {}, body: {}", response, response.body());
                    int statusCode = response.statusCode();
                    if (statusCode == 200 || statusCode == 201) {
                        String userTaskID = response.headers().firstValue(CruiseControlHeaders.USER_TASK_ID_HEADER).orElse("");
                        JsonNode json = parseToJsonNode(response.body());

                        LOGGER.debugCr(reconciliation, "Got {} response to POST request to {} : userTaskID = {}", response.statusCode(), path, userTaskID);
                        if (json.has(CC_REST_API_ERROR_KEY)) {
                            return CompletableFuture.failedFuture(new CruiseControlRestException(
                                    "Error for request: " + host + ":" + port + path + ". Server returned: " +
                                            json.get(CC_REST_API_ERROR_KEY)));
                        } else {
                            return CompletableFuture.completedFuture(new CruiseControlResponse(userTaskID, json));
                        }
                    } else {
                        return CompletableFuture.failedFuture(new CruiseControlRestException(
                                "Unexpected status code " + response.statusCode() + " for request to " + host + ":" + port + path));
                    }

                })
                .exceptionally(ex -> {
                    throw httpExceptionHandler(ex, request.method(), idleTimeout);
                });
    }

    private RuntimeException httpExceptionHandler(Throwable ex, String requestMethod, long timeout) {
        if (ex.getCause() instanceof HttpTimeoutException) {
            return new StrimziTimeoutException("The timeout period of " + timeout * 1000 + "ms has been exceeded while executing " + requestMethod);
        } else if (ex.getCause() instanceof NoRouteToHostException || ex.getCause() instanceof ConnectException
                || ex.getCause() instanceof SocketException) {
            return new CruiseControlRetriableConnectionException(ex.getCause());
        } else {
            return (RuntimeException) ex.getCause();
        }
    }
}

