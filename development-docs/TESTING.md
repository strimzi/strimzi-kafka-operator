# Testing Strimzi

This document gives a detailed breakdown of the testing processes and testing options for Strimzi within system tests.
For more information about the build process, see [Dev guide document](DEV_GUIDE.md).

<!-- TOC depthFrom:2 -->

- [Pre-requisites](#pre-requisites)
- [Package Structure](#package-structure)
- [Test Phases](#test-phases)
- [Cluster Operator log check](#cluster-operator-log-check)
- [Available Test Groups](#available-test-groups)
- [System Test Documentation](#system-test-documentation)
- [Environment Variables](#environment-variables)
- [Use Remote Cluster](#use-remote-cluster)
- [Helper Script](#helper-script)
- [Running single test class](#running-single-test-class)
- [Skip Teardown](#skip-teardown)
- [Code coverage of the operators](#code-coverage-of-the-operators)
- [Accessing GitHub Actions logs](#accessing-github-actions-logs)
- [Running tests with custom images](#running-tests-with-custom-images)
- [Performance testing](#performance-testing)

<!-- /TOC -->

## Pre-requisites

You need a Kubernetes or Openshift cluster available in your active Kubernetes context to run any system tests.
You can use [minikube](https://kubernetes.io/docs/tasks/tools/install-minikube/) to have access to a cluster on your local machine.
You can also access a remote cluster on any machine you want, but make sure your active Kubernetes context points to it.
See the [remote cluster](#use-remote-cluster) section for more information about a remote cluster.

The following requirement is to have built the `systemtest` package dependencies, which are:

* test
* crd-annotations
* crd-generator
* api
* config-model
* operator-common
* kafka-oauth-client

You can achieve that with `mvn clean install -DskipTests` or `mvn clean install -am -pl systemtest -DskipTests` commands.
These dependencies are needed because we use methods from the `test` package and the strimzi model from the `api` package.

## Package Structure

The `systemtest` package is divided into `main` and `test` as usual.
In `main`, you can find all support classes, which are used in the tests.

Notable modules:

* **kafkaclients** — client implementations used in tests.
* **matchers** — contains our matcher implementation for checking cluster operator logs. For more info see [Cluster Operator log check](#cluster-operator-log-check).
* **utils** — many actions are the same for most of the tests, and we share them through utils class and static methods. You can find here most of the useful methods.
* **resources** —  you can find here all methods needed for deploying and managing the lifecycle of Strimzi, Kafka, Kafka Connect, Kafka Bridge, Kafka Mirror Maker and other resources using CRUD methods.
* **templates** - predefined templates that are used on a broader basis. When creating a resource it is necessary to provide a template for instance  `resource.createResource(extensionContext, template.build())`.

Notable classes:

* **Environment** — singleton class, which loads the test environment variables (see following section) used in tests.
* **TestConstants** — simple interface holding all constants used in tests.
* **resources/operator/SetupClusterOperator** - encapsulates the whole installation process of Cluster Operator (i.e., `RoleBinding`, `ClusterRoleBinding`,
* `ConfigMap`, `Deployment`, `CustomResourceDefinition`, preparation of the Namespace). The Environment class
  values decide how Cluster Operator should be installed (i.e., Olm, Helm, Bundle). Moreover, it provides `rollbackToDefaultConfiguration()`
  method, which basically re-install Cluster Operator to the default values. In case user wants to edit specific installation,
  one can use `defaultInstallation()`, which returns `SetupClusterOperatorBuilder`.
* **storage/TestStorage** - generate and stores values in the specific `ExtensionContext`. This ensures that if one want to retrieve data from
  `TestStorage` it can be done via `ExtensionContext` (with help of ConcurrentHashMap) inside `AbstractST`.
* **parallel/TestSuiteNamespaceManager** - This class contains additional namespaces will are needed for test suite before the execution of `@BeforeAll`. 
  By this we can easily prepare the namespace in the `AbstractST` class and not in the children.

## Test Phases

We generally use classic test phases: `setup`, `exercise`, `test` and `teardown`.

### Setup

In this phase, we perform:

* Setup Cluster Operator 
* Deploy the shared Kafka cluster and other components (optional)

The second point is optional because we have some test cases where you want to have a different Kafka configuration for 
each test scenario, so creating the Kafka cluster and other resources is done in the test phase.
Here is an example how to create an instance of Cluster Operator:
```java
@BeforeAll
void setup(ExtensionContext extensionContext){
    // deploy Cluster Operator using default configuration
    SetupClusterOperator
        .getInstance()
        .withDefaultConfiguration()
        .install();
}
```

We create resources in the Kubernetes cluster via classes in the `resources` package, which allows you to deploy all 
components and, if needed, change them from their default configuration using a builder.
You can create resources anywhere you want. Our resource lifecycle implementation will handle insertion of the resource 
on top of the stack and deletion at the end of the test method/class.
Moreover, you should always use `Templates` classes for pre-defined resources. 
For instance, when one want deploy Kafka cluster with three nodes it can be simply done by following code:
```java
final int numberOfKafkaBrokers = 3;

KubeResourceManager.get().createResourceWithWait(extensionContext, 
    // using KafkaTemplate class for pre-defined values
    KafkaTemplates.kafka(
        clusterName,
        numberOfKafkaBrokers).build()
    );
```

`ResourceManager` has `Map<String, Stack<ResourceItem>>`, which means that for each test case, we have a brand-new stack 
that stores all resources needed for specific tests. An important aspect is also the `ExtensionContext.class` with which
we can know which stack is associated with which test uniquely.

Example of setup shared resources in scope of the test suite:
```java
@BeforeAll
void setUp(ExtensionContext extensionContext) {
    // create resources without wait to deploy them simultaneously
    KubeResourceManager.get().createResourceWithoutWait(extensionContext, // we do not wait for readiness and therefore deploy all resources asynchronously
    // kafka with cruise control and metrics
    KafkaTemplates.kafkaWithMetricsAndCruiseControlWithMetrics(...).build(),
    KafkaTemplates.kafkaWithMetrics(...).build(),
    KafkaMirrorMaker2Templates.kafkaMirrorMaker2WithMetrics(...).build(),
    KafkaBridgeTemplates.kafkaBridgeWithMetrics(...).build()
    );
    
    // sync resources (barrier)
    KubeResourceManager.get().synchronizeResources(extensionContext);
}
```

### Exercise
In this phase, you specify all steps which you need to execute to cover some specific functionality.

### Test

When your environment is in place from the previous phase, you can add code for checks, msg exchange, etc.

### Teardown

Resource lifecycle implementation will ensure that all resources tied to a specific stack will be deleted in the correct order.
The teardown is triggered in `@AfterAll` of `AbstractST`:
```
    @AfterAll
    void tearDownTestSuite(ExtensionContext extensionContext) throws Exception {
        afterAllMayOverride(extensionContext);
    }
```

so if you want to change teardown from your `@AfterAll`, you must override method `afterAllMayOverride()`:
```
    @Override
    protected void tearDownTestSuite() {
        doSomethingYouNeed();
        super.afterAllMayOverride();
    }
    
    // default implementation for top AbstractST.class
    protected void afterAllMayOverride(ExtensionContext extensionContext) throws Exception {
        install.unInstall(); <- install is instance of SetupClusterOperator class
    }
```

To delete all resources from a specific test case, you can just do following:
```
    KubeResourceManager.get().deleteResources(true);
```
The Kubetest4j's `KubeResourceManager` will handle the rest - it will even know in which test and context we are currently at.
So you don't need to pass any `ExtensionContext` to the method.

## Adding brand-new test suite 

When you need to create a new test suite, firstly, make sure that it has the suffix `ST` (i.e., `KafkaST`, `ConnectBuilderST`).

## Parallel execution of tests

If you want to run system tests locally in parallel, you need to take a few additional steps. You have to modify
two JUnit properties and there are two approaches how to do it:
1) Using IDE (IntelliJ)
   1. on the left side between build project and run buttons you click on edit configuration
   2. then only one thing is to modify VM options and add these two:
      - `-Djunit.jupiter.execution.parallel.enabled=true`
      - `-Djunit.jupiter.execution.parallel.config.fixed.parallelism=4` 

2. Using Maven
- override it in mvn command using additional parameters:
  - `-Djunit.jupiter.execution.parallel.enabled=true`
  - `-Djunit.jupiter.execution.parallel.config.fixed.parallelism=4`
- for instance 
```
// to run 4 test cases in parallel in ListenersST test class
mvn verify -pl systemtest -P all -Dit.test=ListenersST -Djunit.jupiter.execution.parallel.enabled=true -Djunit.jupiter.execution.parallel.config.fixed.parallelism=4
```

### Parallelism architecture

Key aspects:
1. [JUnit5 parallelism](https://junit.org/junit5/docs/snapshot/user-guide/#writing-tests-parallel-execution)
2. **annotations** = overrides parallelism configuration in runtime phase (i.e., `@IsolatedTest`, `@ParallelTest`, `@ParallelNamespaceTest`).
3. **auxiliary classes** (i.e., `SuiteThreadController`, `TestSuiteNamespaceManager`)

#### 1. JUnit5 parallelism

Provides [ForkJoinPool](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/util/concurrent/ForkJoinPool.html)
class spawns as many threads as we specify in the `JUnit-platform.properties`.

#### 2. Annotations

- **@IsolatedTest** = using `@ResourceLock` (prohibit read-write mode), which ensures this test case is executed in isolation.
- **@ParallelTest** = overrides parallelism configuration by `@Execution(ExecutionMode.CONCURRENT)` and thus test case will
  run simultaneously with other parallel tests
- **@ParallelNamespaceTest** = same as @ParallelTest but with additional change. This type of test automatically creates
  its namespace where all resources will be deployed (f.e., needed where we deploy `Kafka` or `KafkaMirrorMaker2`).

#### 3. Auxiliary classes

- **TestSuiteNamespaceManager** = provides complete management of namespaces for specific test suites.
    1. **@ParallelSuite** - such a test suite creates its namespace (f.e., for TracingST creates `tracing-st` namespace).
       This is needed because we must ensure that each parallel suite runs in a separate namespace and thus runs in isolation.
    2. **@ParallelNamespaceTest** = responsible for creating and deleting auxiliary namespaces for such test cases.
- **SuiteThreadController** = provides synchronization between test cases (i.e., @ParallelTest, @ParallelNamespaceTest and @IsolatedTest). 
- ForkJoinPool spawns additional (unnecessary) threads (because of Work-Stealing algorithm), exceeding our configured parallelism limit:
    - synchronization provide by `waitUntilAllowedNumberTestCasesParallel()` and `notifyParallelTestToAllowExecution()` method
    - synchronize point where test suite end it in a situation when `ForkJoinPool` spawn additional threads,
      which can exceed the limit specified. Thus many threads can start executing test suites which could potentially
      destroy clusters. This mechanism will put all other threads (i.e., not needed) into the waiting room.
      After one of the `ParallelTest` is done with execution we release `notifyParallelTestToAllowExecution()`one test case
      setting `isParallelTestReleased` flag. This ensures that only one test case will continue execution, and others
      will still wait.

## Cluster Operator log check

After each test, there is a check for cluster operator logs, which searches for unexpected errors or exceptions.
You can see the code of the Hamcrest-based matcher in the `systemtest` [matchers module](systemtest/src/main/java/io/strimzi/systemtest/matchers/LogHasNoUnexpectedErrors.java).
There is a list of standard errors, which occasionally happen.
Standard errors don't have any problematic impact on cluster behaviour, and required action is usually executed during the subsequent reconciliation.

## Available Test groups

You need to use the `groups` system property to execute a group of system tests. For example, with the following values:

- `-Dgroups=integration` - to execute one test group
- `-Dgroups=acceptance,regression` - to execute many test groups
- `-Dgroups=all` - to run all test groups

If `-Dgroups` system property isn't defined, all tests without an explicitly declared test group will be executed.
The following table shows currently used tags:

|       Name        |                                      Description                                      |
|:-----------------:|:-------------------------------------------------------------------------------------:|
|    acceptance     | Acceptance tests, which guarantee that the basic functionality of Strimzi is working. |
|    regression     |                 Regression tests, which contains all non-flaky tests.                 |
|      upgrade      |                  Upgrade tests for specific versions of the Strimzi.                  |
|       smoke       |                                Execute all smoke tests                                |
|       flaky       |         Execute all flaky tests (tests, which are failing from time to time)          |
|    scalability    |                               Execute scalability tests                               |
| componentscaling  |                            Execute component scaling tests                            |
|     specific      |           Specific tests, which cannot be easily added to other categories            |
|     nodeport      |               Execute tests which use external lister of type nodeport                |
|   loadbalancer    |             Execute tests which use external lister of type loadbalancer              |
|  networkpolicies  |                  Execute tests that use Kafka with Network Policies                   |
|    prometheus     |                        Execute tests for Kafka with Prometheus                        |
|      tracing      |                               Execute tests for Tracing                               |
|       helm        |                Execute tests that use Helm for deploy cluster operator                |
|       oauth       |                             Execute tests that use OAuth                              |
|     recovery      |                                Execute recovery tests                                 |
| connectoroperator |                   Execute tests that deploy KafkaConnector resource                   |
|      connect      |                    Execute tests that deploy KafkaConnect resource                    |
|   mirrormaker2    |                 Execute tests that deploy KafkaMirrorMaker2 resource                  |
| connectcomponents |  Execute tests that deploy KafkaConnect, KafkaMirrorMaker2, KafkaConnector resources  |
|      bridge       |                          Execute tests that use Kafka Bridge                          |
|  externalclients  |          Execute tests that use external (from code) Kafka clients in tests           |
|        olm        |                Execute tests that test examples from Strimzi manifests                |
|      metrics      |                         Execute tests where metrics are used                          |
|   cruisecontrol   |                   Execute tests that deploy CruiseControl resource                    |
|   rollingupdate   |                    Execute tests where is rolling update triggered                    |
|    performance    |                               Execute performance tests                               |

If your Kubernetes cluster doesn't support Network Policies or NodePort services, you can easily skip those tests with `-DexcludeGroups=networkpolicies,nodeport`.

There is also a mvn profile for the main groups - `acceptance`, `regression`, `smoke`, `bridge`, `operators`, `components` and `all`. Still, we suggest using a profile with id `all` (default) and then including or excluding specific groups.
If you want to specify the profile, use the `-P` flag - for example `-Psmoke`.

All available test groups are listed in [Constants](systemtest/src/main/java/io/strimzi/systemtest/Constants.java) class.

## System Test Documentation

Each system test suite is documented in a dedicated Markdown file under [development-docs/systemtests](systemtests/).
These files are auto-generated from `@SuiteDoc` and `@TestDoc` annotations in the test source code and describe:

* The purpose of the test suite
* Setup steps executed before tests (`@BeforeAll`)
* Individual test methods with their step-by-step actions and expected results
* Labels assigned to each test suite and test method

Tests are also organized by label in the [systemtests/labels](systemtests/labels/) directory.
Each label file groups all test methods sharing that label (e.g., `kafka`, `connect`, `bridge`, `cruise-control`) and links back to the corresponding test suite documentation.

## Environment variables

System tests can be configured by several environment variables, which are loaded before test execution.

Variables can be defined via environmental variables or a configuration file; this file can be located anywhere on the file system as long as a path is provided to this file.
The path is defined by the environmental variable `ENV_FILE`; if the `ENV_FILE` environmental variable is not defined, the default config file location is used `systemtest/config.yaml`.
Loading of system configuration has the following priority order:
1. Environment variable
2. Variable defined in the configuration file
3. Default value

After every systemtest test run all env variables are automatically stored into `$TEST_LOG_DIR/test-run.../config.yaml` so each test run can be easily reproduced just by running
```commandline
ENV_FILE="path/to/config/file/config.yaml" mvn verify ...
```

All environment variables are defined in [Environment](systemtest/src/main/java/io/strimzi/systemtest/Environment.java) class:

| Name                                  | Description                                                                                                                                                                                                                                                          | Default                                                           |
|:--------------------------------------|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|:------------------------------------------------------------------|
| DOCKER_ORG                            | Specify the organization/repo containing the image used in system tests                                                                                                                                                                                              | strimzi                                                           |
| DOCKER_TAG                            | Specify the image tags used in system tests                                                                                                                                                                                                                          | latest                                                            |
| DOCKER_REGISTRY                       | Specify the docker registry used in system tests                                                                                                                                                                                                                     | quay.io                                                           |
| BRIDGE_IMAGE                          | Specify the Kafka bridge image used in system tests                                                                                                                                                                                                                  | quay.io/strimzi/kafka-bridge:latest                               |
| TEST_LOG_DIR                          | Directory for storing logs collected during the tests                                                                                                                                                                                                                | ../systemtest/target/logs/                                        |
| ST_KAFKA_VERSION                      | Kafka version used in images during the system tests                                                                                                                                                                                                                 | 3.6.0                                                             |
| ENV_FILE                              | Path to file where environment variables are defined in yaml format                                                                                                                                                                                                  | ../systemtest/config.yaml                                         |
| STRIMZI_FEATURE_GATES                 | Strimzi feature gates                                                                                                                                                                                                                                                | empty                                                             |
| STRIMZI_LOG_LEVEL                     | Log level for the cluster operator                                                                                                                                                                                                                                   | DEBUG                                                             |
| STRIMZI_COMPONENTS_LOG_LEVEL          | Log level for the components                                                                                                                                                                                                                                         | INFO                                                              |
| KUBERNETES_DOMAIN                     | Cluster domain                                                                                                                                                                                                                                                       | .nip.io                                                           |
| TEST_CLUSTER_CONTEXT                  | context which will be used to reach the cluster*                                                                                                                                                                                                                     | currently active Kubernetes context                               |
| SCRAPER_IMAGE_ENV                     | Scraper image                                                                                                                                                                                                                                                        | quay.io/strimzi/kafka:latest-kafka-3.6.1                          |
| SKIP_TEARDOWN                         | Variable for skip teardown phase for more debug if needed                                                                                                                                                                                                            | false                                                             |
| OPERATOR_IMAGE_PULL_POLICY            | Image Pull Policy for Operator image                                                                                                                                                                                                                                 | Always                                                            |
| COMPONENTS_IMAGE_PULL_POLICY          | Image Pull Policy for Kafka, Bridge, etc.                                                                                                                                                                                                                            | IfNotPresent                                                      |
| SYSTEM_TEST_STRIMZI_IMAGE_PULL_SECRET | Image pull secret                                                                                                                                                                                                                                                    | ""                                                                |
| STRIMZI_TEST_LOG_LEVEL                | Log level for system tests                                                                                                                                                                                                                                           | INFO                                                              |
| STRIMZI_TEST_ROOT_LOG_LEVEL           | Root Log level for system tests                                                                                                                                                                                                                                      | DEBUG                                                             |
| STRIMZI_RBAC_SCOPE                    | Set to 'CLUSTER' or 'NAMESPACE' to deploy the operator with ClusterRole or Roles, respectively                                                                                                                                                                       | cluster                                                           |
| OLM_OPERATOR_NAME                     | Operator name in manifests CSV                                                                                                                                                                                                                                       | strimzi                                                           |
| OLM_SOURCE_NAME                       | CatalogSource name which contains desired operator                                                                                                                                                                                                                   | strimzi-source                                                    |
| OLM_APP_BUNDLE_PREFIX                 | CSV bundle name                                                                                                                                                                                                                                                      | strimzi                                                           |
| OLM_OPERATOR_CHANNEL                  | Channel of the operator, from which will be the latest available version installed                                                                                                                                                                                   | v0.16.2                                                           |
| DEFAULT_TO_DENY_NETWORK_POLICIES      | Determines how will be network policies set - to deny-all (true) or allow-all (false)                                                                                                                                                                                | true                                                              |
| RESOURCE_ALLOCATION_STRATEGY          | Set memory allocation for strimzi pod set                                                                                                                                                                                                                            | SHARE_MEMORY_FOR_ALL_COMPONENTS                                   |
| CLUSTER_OPERATOR_INSTALL_TYPE         | Specify how the CO will be deployed. `OLM` option will install operator via OLM, and you just need to set other `OLM` env variables.                                                                                                                                 | bundle                                                            |
| CONNECT_BUILD_IMAGE_PATH              | Specify the registry together with org used by KafkaConnect build. For example `quay.io/strimzi/custom-connect-build`                                                                                                                                                | empty                                                             |
| CONNECT_BUILD_REGISTRY_SECRET         | Specify the registry secret used by KafkaConnect build. It has to be k8s secret deployed in `default` namespace and systemtests will handle the rest.                                                                                                                | empty                                                             |
| CONNECT_IMAGE_WITH_FILE_SINK_PLUGIN   | Connect image containing file sink plugin on right classpath.                                                                                                                                                                                                        | empty                                                             |
| KAFKA_TIERED_STORAGE_IMAGE            | Kafka image already containing Tiered Storage plugin - the Aiven one. In case that this and `KAFKA_TIERED_STORAGE_BASE_IMAGE` are both configured, this env takes precedence.                                                                                        | empty                                                             |
| KAFKA_TIERED_STORAGE_CLASSPATH        | Classpath to the libs for Tiered Storage plugin - inside the Kafka image. This is then configured inside the classpath field for Tiered Storage spec inside the Kafka CR.                                                                                            | /opt/kafka/plugins/tiered-storage/*                               |
| KAFKA_TIERED_STORAGE_BASE_IMAGE       | Base Kafka image that will be used for building a new custom one - adding the Aiven Tiered Storage plugin to it. If both this env variable and `KAFKA_TIERED_STORAGE_IMAGE` are configured, the `KAFKA_TIERED_STORAGE_IMAGE` takes precedence and no image is built. | quay.io/strimzi/kafka:latest-kafka-LATEST_SUPPORTED_KAFKA_VERSION |
| CLUSTER_SECURITY_ENCRYPTION           | Encryption used for the internal communication of the Kafka clusters deployed by the tests. Supported values are `tls` and `none`.                                                                                                                                   | tls                                                               |
| CLUSTER_SECURITY_AUTHENTICATION       | Authentication used for the internal communication of the Kafka clusters deployed by the tests. Supported values are `mtls`, `service-account` and `none`. `mtls` can be used only together with `tls` encryption.                                                   | mtls                                                              |

If you want to use your images with a different tag or from a separate repository, you can use `DOCKER_REGISTRY`, `DOCKER_ORG` and `DOCKER_TAG` environment variables.

`KUBERNETES_DOMAIN` should be specified only in case when you are using a specific configuration in your Kubernetes cluster.

`CLUSTER_SECURITY_ENCRYPTION` and `CLUSTER_SECURITY_AUTHENTICATION` configure the security of the internal Kafka cluster communication for the whole test run.
They are applied to every `Kafka` custom resource created by the tests through the `strimzi.io/internal-cluster-security` annotation.
When the default combination (`tls` encryption with `mtls` authentication) is used, the annotation is not set at all, so that the default behaviour of the Cluster Operator is covered as well.
Tests that verify a specific internal cluster security configuration (such as `ClusterSecurityST`) set the annotation on their own and are not affected by these environment variables.

The upgrade and downgrade tests (`AbstractKRaftUpgradeST` and its subclasses) and the OLM tests (`OlmAbstractST` and its subclasses) use these environment variables as well.
When the Kafka cluster is deployed or updated from the examples of a given Strimzi release or from the OLM examples, the `strimzi.io/internal-cluster-security` annotation is added to the Kafka custom resource from the examples.
The upgrade and downgrade tests are skipped when the Strimzi version they upgrade from or downgrade to does not support the configurable internal cluster security (versions older than 1.3.0).
The OLM tests use the Strimzi version available in the configured OLM catalog, so non-default configuration can be used only when this version is 1.3.0 or newer.

##### Specific Kafka version

To set the custom Kafka version in system tests, you need to set the Environment variable `ST_KAFKA_VERSION` to one of the values in [kafka-versions](kafka-versions.yaml).

#### Using private registries

If you want to use private registries, before executing the tests, you have to create a secret and then specify the name of the created secret in the env variable called
`SYSTEM_TEST_STRIMZI_IMAGE_PULL_SECRET` with the container registry credentials to be able to pull images. Note that a secret has to be created in the `default` namespace.

For tests that use `KafkaConnect` build feature, users can use their own registry to where the result image will be pushed.
The config is specified by two env variables: `CONNECT_BUILD_IMAGE_PATH` and `CONNECT_BUILD_REGISTRY_SECRET`.
`CONNECT_BUILD_IMAGE_PATH` has to be in format `<REGISTRY>/<ORGANIZATION>/<IMAGE_NAME>`.
The image format has to be without floating tag.
This is needed because our tests can be executed in parallel so each connect build needs unique tag.
The tag is generated and appended by tests during the execution.

In case the registry needs authorization, users can specify push-secret by `CONNECT_BUILD_REGISTRY_SECRET`.
Secret name should reference to k8s secret in `default` namespace.
In case any of the env vars are not specified, default Minikube or OpenShift registries will be used.

##### Cluster Operator Log level

To set the log level of Strimzi for system tests, you need to set the environment variable `STRIMZI_DEFAULT_LOG_LEVEL` with one of the following values: `ERROR`, `WARNING`, `INFO`, `DEBUG`, `TRACE`.

## Use Remote Cluster

The integration and system tests are run against a cluster specified in the environment variable `TEST_CLUSTER_CONTEXT`.
If this variable is unset, the Kubernetes client will use the currently active context.
Otherwise, it will use the context from KubeConfig with a name specified by the `TEST_CLUSTER_CONTEXT` variable.

For example, command `TEST_CLUSTER_CONTEXT=remote-cluster ./systemtest/scripts/run_tests.sh` will execute tests with cluster context `remote-cluster`.
However, since system tests use the command line `Executor` for some actions, make sure you use context from `TEST_CLUSTER_CONTEXT`.

## Helper script

The `./systemtest/scripts/run_tests.sh` script can be used to run the `systemtests` using the very similar configuration as we use in the GitHub Actions.
You can use this script to run the `systemtests` project efficiently.

Pass additional parameters to `mvn` by populating the `EXTRA_ARGS` env var.

    EXTRA_ARGS="-Dfoo=bar" ./systemtest/scripts/run_tests.sh

## Running single test class

Use the `verify` build goal and provide `-Dit.test=TestClassName[#testMethodName]` system property.

    mvn verify -pl systemtest -P all -Dit.test=KafkaST#testJvmAndResources

You can also run a test with a particular feature gate enabled via the feature gate environment variable.

    STRIMZI_FEATURE_GATES="+FeatureName" mvn verify -pl systemtest -P all -Dit.test=KafkaST#testJvmAndResources

## Skip Teardown

When debugging some types of test cases, the `SKIP_TEARDOWN` env variable can be beneficial.
Once this variable is set, the teardown phase will be skipped after the test finishes. In addition, if you keep it fixed,
the subsequent setup phase will be much faster because all components are already deployed.
Unfortunately, this approach is not applicable for tests where component configuration changes.

## Code coverage of the operators

You can measure which code of the Cluster Operator and of the Topic and User Operators (running in the Entity Operator Pod) the system tests exercise.
Add the `coverage` Maven profile to the test profile:

```
mvn verify -pl systemtest -P acceptance,coverage
```

Without the `coverage` profile, nothing changes in the deployed resources.
With it, the tests:

* create a ConfigMap with the JaCoCo agent in the Cluster Operator Namespace and in each Namespace with a Kafka cluster.
* add the agent to the operator JVM only, through the `JAVA_OPTS` environment variable (`output=tcpserver`, bound to the Pod's loopback interface).
  The Cluster Operator gets it when it is installed from the YAML files, the Topic and User Operators through `spec.entityOperator.template` of the `Kafka` resources.
* dump the coverage data through a port-forward before the operator Pods are deleted or restarted (at the end of each test and test class, before a `Kafka` is deleted or its Entity Operator configuration changes, and in the few tests that restart the Cluster Operator).
  Dumping is best-effort: failures are logged and never fail the tests.
* copy the operator jars from the first instrumented Pod, so the report is built from the exact class files the Pods ran.

The data is stored in `systemtest/target/coverage` (change it with `-Dcoverage.dir=<dir>`):

* `exec/` - one file per dump, named `<TestClass>[.<testMethod>]-<pod>-<container>-<timestamp>-<sequence>.exec`
* `exec-other-images/` - dumps of Pods running a different operator version (for example the older images in upgrade tests), not used in the report
* `classes/` - the operator jars copied from the Pod and the image they come from
* `report/` - the HTML, XML and CSV report with one group per module, generated in the `post-integration-test` phase (also when tests fail)

To generate the report again, for example from the data of several runs, run:

```
mvn -f systemtest/pom.xml antrun:run@coverage-report -Pcoverage -Dcoverage.dir=<dir>
```

Known limitations:

* Coverage since the last dump is lost when an operator Pod is restarted by something the tests do not hook into (for example when the Cluster Operator rolls the Entity Operator after a CA renewal).
* The Cluster Operator installed by Helm or OLM is not instrumented.
* Resources created outside of the `KubeResourceManager` (for example applied from the example YAML files) are not instrumented.

## Skip surefire tests

There are several tests, which are executed via Maven Surefire plugin.
Those tests are some unit tests for internal systemtest package tooling.
You can skip them by adding the `-Dskip.surefire.tests` option to the mvn command.

## Accessing GitHub Actions logs

When a GitHub Actions (GHA) job fails, you can examine the logs to debug the issue:

1. Click **View details** next to the failed check on the pull request. This redirects you to the workflow run page (e.g., `https://github.com/strimzi/strimzi-kafka-operator/actions/runs/<run-id>/`).
2. Scroll down to the **Artifacts** section at the bottom of the page, labeled _Produced during runtime_. Each artifact has a direct download link on the right side.
3. Download the relevant artifact and extract it to examine the logs for that specific run.

## Testing Cluster Operator deployment via OLM

Strimzi also supports the deployment of Cluster Operator through OperatorHub, which needs to have an updated manifest for each version and be tested.
We created a simple [OLM test suite](systemtest/src/test/java/io/strimzi/systemtest/olm), which deploys Cluster Operator and other needed components via OLM and examples from manifests.

You have to build an image with manifests and create a new `CatalogSource` resource to run these tests, pointing to the constructed image.
Dockerfile can have the following structure:
```
   FROM quay.io/openshift/origin-operator-registry:latest
   
   COPY /manifests /manifests
   
   RUN /usr/bin/initializer -m /manifests -o bundles.db
   ENTRYPOINT ["/usr/bin/registry-server"]
   CMD ["-d", "bundles.db", "-t", "termination.log"]
```

When you build a new image, you should create a new `CatalogSource` like this:

```
apiVersion: operators.coreos.com/v1alpha1
kind: CatalogSource
metadata:
  name: strimzi-source
  namespace: openshift-marketplace
  labels:
    app: Strimzi
spec:
  displayName: Strimzi Operator Source
  image: quay.io/myorg/myimage:latest
  publisher: Strimzi
  sourceType: grpc
```

Now you can efficiently run OLM tests.

## Running tests with custom images

Running STs with custom images for operator, Kafka, and other components is possible using few ways.

### Bundle installation (using YAML files)

In case that you want to run tests with Bundle installation type (which is the default), you can do two things:

1. Update the `packaging/install/cluster-operator/060-Deployment-strimzi-cluster-operator.yaml` file for everything related to the Cluster Operator.
   In case that you have also custom image for DrainCleaner, you should update `packaging/install/drain-cleaner/kubernetes/060-Deployment.yaml`
   (currently we are picking everything from the `kubernetes` part, even if you are running on OCP for example). In both you can update each of the images you
   have built. This is useful in case that you built just operator image, you can change only the references of operator image (and you can again pick where you need it to be changed).
2. Set `DOCKER_REGISTRY`, `DOCKER_ORG` and `DOCKER_TAG` which will change all the images inside `packaging/install/cluster-operator/060-Deployment-strimzi-cluster-operator.yaml`
   to reflect your configuration. This is useful for example in pipelines or if you are building everything. Keep in mind that Bridge image will be kept for the latest released Bridge
   available in our official Quay.io Strimzi repository. These envs are not changing the DrainCleaner file! That's because, again, you are not building DrainCleaner image in this repository.

**IMPORTANT**: In case that you want to use your own custom Bridge image, you need to configure the `BRIDGE_IMAGE` environment variable!
Changes to `packaging/install/cluster-operator/060-Deployment-strimzi-cluster-operator.yaml` will not be reflected.
That's because currently, the default value of `BRIDGE_IMAGE` is `latest-released`, preventing the rewrite of the image by the `DOCKER_*` environment variables
and using the officially released Bridge image in case that this environment variable is not specified.

### Helm installation

Similarly to Bundle installation type, you can do two things:

1. Update the `packaging/helm-charts/helm3/strimzi-kafka-operator/values.yaml` where you can configure each image separately.
   In STs we are configuring `defaultImageRegistry`, `defaultImageRepository`, and `defaultImageTag` to point on official images from Strimzi.
   So the values are `quay.io`, `strimzi`, `latest`. **Do not update these fields, as they will be overwritten to these defaults.**
2. Set `DOCKER_REGISTRY`, `DOCKER_ORG` and `DOCKER_TAG` which will change `defaultImageRegistry`, `defaultImageRepository`, and `defaultImageTag`.
   Again, this applies to **all of the images** but the Bridge image, which defaults to the official image supported by Strimzi.

**IMPORTANT**: Same as for Bundle installation, in case that you want to use custom Bridge image, please use `BRIDGE_IMAGE` environment variable.
Changes to the `values.yaml` will not be reflected and will be overwritten by the official Bridge image supported by Strimzi.

### OLM installation

For custom images inside OLM and running the tests with OLM installation please refer to [Testing Cluster Operator deployment via OLM section](#testing-cluster-operator-deployment-via-olm)
and to environment variables with `OLM_` prefix.

## Performance Testing

### Overview 

The performance tests in the Strimzi system test suite are categorized into two primary sets (i.e., capacity and scalability).
All performance reports are stored in the `systemtest/target/performance` folder, which contains detailed 
setup configurations and collected metrics, including JVM, memory, and CPU utilization (if enabled).
Moreover, each test generates a summary report table. 
Below is an example for the `scalabilityUseCase`.
```
Use Case: scalabilityUseCase
+------------+--------------------+-------------------------+----------------------+----------------------+---------------------------+------------------+-----------------------------------+
| Experiment | IN: MAX QUEUE SIZE | IN: MAX BATCH SIZE (ms) | IN: NUMBER OF TOPICS | IN: NUMBER OF EVENTS | IN: MAX BATCH LINGER (ms) | IN: PROCESS TYPE | OUT: Reconciliation interval (ms) |
| 1          | 2147483647         | 100                     | 25                   | 75                   | 100                       | TOPIC-CONCURRENT | 9156                              |
| 2          | 2147483647         | 100                     | 2                    | 8                    | 100                       | TOPIC-CONCURRENT | 6147                              |
| 3          | 2147483647         | 100                     | 250                  | 750                  | 100                       | TOPIC-CONCURRENT | 24730                             |
| 4          | 2147483647         | 100                     | 125                  | 375                  | 100                       | TOPIC-CONCURRENT | 26827                             |
+------------+--------------------+-------------------------+----------------------+----------------------+---------------------------+------------------+-----------------------------------+
```
- **IN:** parameters represent the input configuration settings used in the test, such as queue size, batch size, and the number of topics or events.
- **OUT:** parameters represent the resulting performance metrics, such as the reconciliation interval time in milliseconds.

### Performance Test Categories

#### 1. Capacity Tests

Capacity tests focus on measuring the system's ability to sustain increasing workloads. 
These tests provide insights into resource utilization and operational limits.

**Topic Operator Capacity Test**
- Measures the impact of different maxBatchSize and maxBatchLingerMs values on system throughput and responsiveness. 
- Evaluates Kafka topic creation, modification, and deletion performance under different batching strategies.
- Reports include details on:
  - Maximum batch size
  - Maximum batch linger time (ms)
  - Number of successfully created Kafka topics
  - Metrics history from topic operator components

**User Operator Capacity Test**

Evaluates user operator performance with different configurations, including:
- Controller thread pool size
- Cache refresh interval (ms)
- Batch queue size
- Maximum batch block size and time (ms)
- User operations thread pool size
- Reports include:
  - Worker queue size
  - Successful Kafka users created
  - Detailed system metrics and history

What is worth mentioning is that these capacity tests take on average **23 minutes** for the Topic Operator and **5 hours 22 minutes** for the User Operator, depending on your HW specs.

> [!IMPORTANT]
> When modifying performance attributes in test code (e.g., changing the `performanceAttributes` map in `TopicOperatorPerformance.java`, TopicOperatorScalabilityPerformance` and other performance test suites), you must also update the corresponding GitHub Actions (GHA) tests. 

See the [Performance Report Tests section in .github/docs/README.md](../.github/docs/README.md#performance-report-tests) for details on maintaining test input directories and expected outputs that match the constants defined in `PerformanceConstants.java`.

#### 2. Scalability Tests

Scalability tests assess how well Strimzi scales as the workload increases and help identify potential bottlenecks in the system.

**Topic Operator Scalability Test**

- Tests how the topic operator processes events concurrently when handling different numbers of Kafka topics.
- Uses batch processing to simulate real-world Kafka topic operations at scale.
- Measures reconciliation time and resource utilization for different batch sizes.
- Reports include:
  - Maximum queue size
  - Number of topics processed
  - Number of events handled per reconciliation cycle

This test case runs at most **5 minutes**. 

### Triggering Performance Tests

Performance tests can be triggered using either GHA or Jenkins. 
One can also run them locally as our standard system tests using some IDE or directly by maven.

#### GHA

You can trigger the performance tests by using:

```
/gha run pipeline=performance
```

#### Jenkins

To run performance tests in Jenkins, execute them as standard system tests e.g., for `TopicOperatorScalabilityPerformance`:
```
@strimzi-ci run tests --profile=performance --testcase=TopicOperatorScalabilityPerformance`
```