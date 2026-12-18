# KafkaRollerST

**Description:** Test suite verifying how the KafkaRoller behaves during rolling updates of Kafka nodes: when it rolls, when it is blocked, how it handles Pods that fail to start, and which node pools it rolls.

**Before test execution steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Cluster Operator with operation timeout set to 2 minutes. | Cluster Operator is deployed. |

**Labels:**

* [kafka](labels/kafka.md)

<hr style="border:1px solid">

## testKafkaDoesNotRollsWhenTopicIsUnderReplicated

**Description:** This test case verifies that a broker scale-down is reverted while the broker to be removed still hosts partition replicas, that a manual rolling update still works in this state, and that the scale-down finishes once the replicas are removed.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with 3 brokers and 3 controllers. | Kafka is deployed with 3 broker Pods. |
| 2. | Create a KafkaTopic with 3 replicas, then produce and consume messages. | Messages are produced and consumed successfully, the `__consumer_offsets` topic is placed on the first 3 brokers only. |
| 3. | Scale the broker KafkaNodePool up to 4 replicas and create a KafkaTopic with 4 replicas. | The new broker Pod is scheduled and started, and messages are produced and consumed through the new KafkaTopic. |
| 4. | Scale the broker KafkaNodePool back down to 3 replicas. | The scale-down is reverted, the KafkaNodePool status still shows 4 replicas, Kafka stays Ready and its status contains a 'Reverting scale-down' message. |
| 5. | Annotate all broker Pods with `strimzi.io/manual-rolling-update=true`. | All 4 broker Pods are rolled. |
| 6. | Delete the KafkaTopic with 4 replicas. | The scale-down finishes and 3 broker Pods remain. |

**Labels:**

* [kafka](labels/kafka.md)


## testKafkaPodCrashLooping

**Description:** This test case verifies that the Cluster Operator recovers Kafka when broker Pods are crash looping because of an invalid JVM option.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with 3 brokers and 3 controllers, with empty `-XX` JVM options. | Kafka is up and running. |
| 2. | Set the unsupported `-XX:+UseParNewGC` JVM option in the broker KafkaNodePool. | Broker Pod starts crash looping and Kafka becomes NotReady. |
| 3. | Remove the invalid JVM option from the broker KafkaNodePool. | Kafka becomes Ready again. |

**Labels:**

* [kafka](labels/kafka.md)


## testKafkaPodImagePullBackOff

**Description:** This test case verifies that the KafkaRoller stops after the first Pod that cannot pull its image, and that the Cluster Operator recovers Kafka once the image is fixed.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with 3 brokers and 3 controllers. | Kafka is up and running. |
| 2. | Change the Kafka image in the Kafka resource to a non-existent tag. | Kafka becomes NotReady and exactly one Kafka Pod is not running because of `ImagePullBackOff`. |
| 3. | Change the Kafka image back to the original value. | Kafka becomes Ready again. |

**Labels:**

* [kafka](labels/kafka.md)


## testKafkaPodPendingDueToRack

**Description:** This test case verifies that the Cluster Operator recovers Kafka when broker Pods are stuck in `Pending` state because of node affinity that no node matches.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with 3 brokers and 3 controllers, with a required node affinity for a node label that does not exist, set in both the broker KafkaNodePool and the Kafka resource. | Broker Pods stay in `Pending` state. |
| 2. | Remove the node affinity from the broker KafkaNodePool and the Kafka resource. | Kafka becomes Ready. |

**Labels:**

* [kafka](labels/kafka.md)


## testKafkaRollingUpdatesOfMixedNodes

**Description:** This test case verifies that a controller-only configuration change rolls all nodes of a KafkaNodePool with mixed broker and controller roles.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with a single mixed-role KafkaNodePool with 6 replicas. | Mixed-role Pods are ready. |
| 2. | Change the controller-only configuration `controller.quorum.fetch.timeout.ms` in the Kafka resource. | All mixed-role Pods are rolled. |

**Labels:**

* [kafka](labels/kafka.md)


## testKafkaRollingUpdatesOfSingleRoleNodePools

**Description:** This test case verifies that configuration and KafkaNodePool changes roll only the KafkaNodePools they apply to, when brokers and controllers are in separate KafkaNodePools.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with a broker KafkaNodePool and a controller KafkaNodePool, each with 3 replicas. | Broker and controller Pods are ready. |
| 2. | Change the controller-only configuration `controller.quorum.election.timeout.ms` in the Kafka resource. | Only controller Pods are rolled, broker Pods are not rolled. |
| 3. | Change the broker-only configuration `initial.broker.registration.timeout.ms` in the Kafka resource. | Only broker Pods are rolled, controller Pods are not rolled. |
| 4. | Add pod affinity to the controller KafkaNodePool. | Only controller Pods are rolled, broker Pods are not rolled. |

**Labels:**

* [kafka](labels/kafka.md)


## testKafkaRollingUpdatesWithDedicatedControllers

**Description:** This test case verifies that a configuration change that applies to both brokers and controllers rolls both KafkaNodePools, and that Kafka stays Ready afterwards.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with a controller KafkaNodePool and a broker KafkaNodePool, each with 3 replicas. | Kafka is up and running. |
| 2. | Set `auto.create.topics.enable` to `false` in the Kafka resource. | Controller Pods and broker Pods are rolled. |
| 3. | Check the Kafka status. | Kafka is Ready and the Cluster Operator is not stuck on a timeout. |

**Labels:**

* [kafka](labels/kafka.md)


## testKafkaTopicRFLowerThanMinInSyncReplicas

**Description:** This test case verifies that the KafkaRoller can roll the brokers when a KafkaTopic has `min.insync.replicas` set higher than its replication factor.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Kafka with 3 brokers and 3 controllers. | Kafka is up and running. |
| 2. | Create a KafkaTopic with 1 partition and 1 replica. | KafkaTopic is Ready. |
| 3. | Change `min.insync.replicas` of the KafkaTopic to 2, which is higher than its replication factor. | KafkaTopic configuration is changed. |
| 4. | Trigger a rolling update by changing the CPU request in the broker KafkaNodePool. | All broker Pods are rolled. |

**Labels:**

* [kafka](labels/kafka.md)

