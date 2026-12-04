# CruiseControlST

**Description:** This test suite validates the functionality and behavior of Cruise Control across multiple Kafka scenarios. It ensures correct operation under various configurations and conditions.

**Before test execution steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Deploy Cluster Operator with default installation | Cluster Operator is deployed and running |

**Labels:**

* [cruise-control](labels/cruise-control.md)

<hr style="border:1px solid">

## testAutoCreationOfCruiseControlTopicsWithResources

**Description:** Test verifying the automatic creation and configuration of Cruise Control topics with resources.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 2. | Set up Kafka brokers and Cruise Control with necessary configurations | Resources are created with the desired configurations |
| 3. | Validate Cruise Control pod's memory resource limits and JVM options | Memory limits and JVM options are correctly set on the Cruise Control pod |
| 4. | Create a Kafka topic and an AdminClient | Kafka topic and AdminClient are successfully created |
| 5. | Verify Cruise Control topics are present | Cruise Control topics are found present in the configuration |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testAutoKafkaRebalanceScaleUpScaleDown

**Description:** Test the Kafka Cruise Control auto-rebalance mechanism during scaling up and down of brokers.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools. | Both KafkaNodePools are successfully created. |
| 2. | Create KafkaRebalance templates for scale-up and scale-down operations. | KafkaRebalance templates are created and annotated as configuration templates. |
| 3. | Deploy Kafka cluster with Cruise Control using the defined templates for auto-rebalance. | Kafka cluster with Cruise Control is deployed, configured with the specified auto-rebalance templates. |
| 4. | Ensure the Kafka auto-rebalance status is Idle. | Kafka auto-rebalance status is confirmed to be Idle. |
| 5. | Scale Kafka up to a higher number of brokers. | Kafka brokers are scaled up, and Cruise Control initiates rebalancing in ADD_BROKERS mode. |
| 6. | Verify that Kafka auto-rebalance status transitions to RebalanceOnScaleUp and then back to Idle. | Auto-rebalance status moves to RebalanceOnScaleUp during scaling and returns to Idle after rebalancing completes. |
| 7. | Check that topic replicas are moved to the new brokers. | Topic replicas are distributed onto the newly added brokers. |
| 8. | Change number of replicas of Kafka cluster to initial replicas within KafkaNodePool (i.e., 3 brokers) | KafkaNodePool is set successfully to 3 replicas and auto-rebalance is triggered. |
| 9. | After auto-rebalance is done, Kafka cluster is scale-down to the original number of brokers. | Kafka brokers are scaled down because there are no hosted partitions anymore that would prevent such an operation. |
| 10. | Verify that Kafka auto-rebalance status transitions to RebalanceOnScaleDown and then back to Idle. | Auto-rebalance status moves to RebalanceOnScaleDown during scaling down and returns to Idle after rebalancing completes. |
| 11. | Confirm that the cluster is stable after scaling operations. | Cluster returns to a stable state with initial number of brokers and Cruise Control completed the rebalancing. |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testAutoRebalanceOnImbalanceCrashRecovery

**Description:** Test crash recovery: when the operator is restarted while a KafkaRebalance resource is in Rebalancing state, the operator resumes monitoring and continues the rebalance to completion.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools with 3 nodes each. | Both KafkaNodePools are successfully created. |
| 2. | Create KafkaRebalance template with a low replication throttle to slow partition moves. | KafkaRebalance template is created. |
| 3. | Deploy Kafka cluster with Cruise Control and imbalance auto-rebalance configured. | Kafka cluster is deployed. |
| 4. | Produce data to the topic to ensure partition moves remain in-flight during the operator restart. | Messages are produced successfully. |
| 5. | Scale brokers to 5 to create an imbalance and wait for scaled broker pods to be ready. | Cluster scaled to 5 brokers; imbalance created. |
| 6. | Wait for auto-rebalance state to transition to RebalanceOnImbalance, KafkaRebalance to be created, and reach Rebalancing state. | Auto-rebalance state is RebalanceOnImbalance, imbalance KR is in Rebalancing state. |
| 7. | Record the KR UID and simulate operator crash by deleting the operator pod. | Operator pod is deleted and restarted by the Deployment. |
| 8. | Wait for the operator to restart. | Operator pod is running again. |
| 9. | Verify the original KafkaRebalance (by UID) reached Ready state, confirming the interrupted rebalance succeeded. | KafkaRebalance with the recorded UID reaches Ready state. |
| 10. | Verify auto-rebalance state returns to Idle, KR is deleted, ConfigMap exists with lastRebalanceCompletionTime, and replicas are on new brokers. | Full recovery verified: Idle state, KR deleted, tracker ConfigMap present with timestamp, replicas on newly scaled brokers. |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testAutoRebalanceOnImbalanceMaintenanceWindow

**Description:** Test that auto-rebalance on imbalance does not trigger when the operator is outside the maintenance window, and does trigger once the cluster enters the maintenance window.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools with 3 nodes each. | Both KafkaNodePools are successfully created. |
| 2. | Create KafkaRebalance template for imbalance mode. | KafkaRebalance template is created. |
| 3. | Deploy Kafka cluster with Cruise Control and imbalance auto-rebalance configured with a future maintenance window. | Kafka cluster is deployed with maintenance window set to the future. |
| 4. | Scale brokers to 5 to create an imbalance and wait for scaled broker pods to be ready. | Cluster scaled to 5 brokers; imbalance created. |
| 5. | Wait for the operator to log that it detected the violation but deferred the rebalance due to the maintenance window. | Operator log confirms the violation was deferred — state stays Idle, no imbalance KafkaRebalance is created. |
| 6. | Update the maintenance window to always-active. | Maintenance window is now satisfied. |
| 7. | Verify auto-rebalance triggers within the maintenance window and completes. | Auto-rebalance mode is set, KafkaRebalance is created, state transitions to Idle and KafkaRebalance is deleted. |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testAutoRebalanceOnImbalanceSuccessful

**Description:** Test the full lifecycle of auto-rebalance on imbalance: Cruise Control detects a goal violation after scaling up the cluster, an auto-rebalancing KafkaRebalance CR is automatically created, rebalancing completes, and the auto-rebalance state returns to Idle.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools with 3 nodes each. | Both KafkaNodePools are successfully created. |
| 2. | Create KafkaRebalance template for imbalance mode with anomaly detection goals. | KafkaRebalance template is created. |
| 3. | Deploy Kafka cluster with Cruise Control configured for imbalance auto-rebalance and fast anomaly detection. | Kafka cluster with Cruise Control is deployed. |
| 4. | Ensure the auto-rebalance state is Idle. | Auto-rebalance state is Idle. |
| 5. | Scale brokers to 5 without add-brokers auto-rebalance and wait for scaled broker pods to be ready. | Cluster scaled to 5 brokers; new brokers have no topic replicas. |
| 6. | Cruise Control detects the goal violation and the operator creates the imbalance KafkaRebalance CR. | Auto-rebalance state transitions to RebalanceOnImbalance. |
| 7. | Wait for rebalance to complete and state to return to Idle. | KafkaRebalance CR is deleted and auto-rebalance state returns to Idle. |
| 8. | Verify the imbalance tracker ConfigMap exists and contains a lastRebalanceCompletionTime value. | ConfigMap is present and lastRebalanceCompletionTime is not null. |
| 9. | Verify replicas were moved to the newly scaled brokers. | Topic replicas are present on all newly added brokers. |
| 10. | Verify no new auto-rebalance is triggered after completion. | State remains Idle and no new KafkaRebalance CR is created. |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlChangesFromRebalancingtoProposalReadyWhenSpecUpdated

**Description:** Test that ensures Cruise Control transitions from Rebalancing to ProposalReady state when the KafkaRebalance spec is updated.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 2. | Create Kafka cluster with Cruise Control | Kafka cluster with Cruise Control is created and running |
| 3. | Create KafkaRebalance resource | KafkaRebalance resource is created and running |
| 4. | Wait until KafkaRebalance is in ProposalReady state | KafkaRebalance reaches ProposalReady state |
| 5. | Annotate KafkaRebalance with 'approve' | KafkaRebalance is annotated with approval |
| 6. | Update KafkaRebalance spec to configure replication throttle | KafkaRebalance resource's spec is updated |
| 7. | Wait until KafkaRebalance returns to ProposalReady state | KafkaRebalance re-enters ProposalReady state following the update |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlDuringBrokerScaleUpAndDown

**Description:** Testing the behavior of Cruise Control during both scaling up and down of Kafka brokers using KafkaNodePools.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 2. | Create initial Kafka cluster setup with Cruise Control and topic | Kafka cluster, topic, and scraper pod are created successfully |
| 3. | Scale Kafka up to a higher number of brokers | Kafka brokers are scaled up to the specified number of replicas |
| 4. | Create a KafkaRebalance resource with add_brokers mode | KafkaRebalance proposal is ready and processed for adding brokers |
| 5. | Check the topic's replicas on the new brokers | Topic has replicas on one of the newly added brokers |
| 6. | Create a KafkaRebalance resource with remove_brokers mode | KafkaRebalance proposal is ready and processed for removing brokers |
| 7. | Check the topic's replicas only on initial brokers | Topic replicas are only on the initial set of brokers |
| 8. | Scale Kafka down to the initial number of brokers | Kafka brokers are scaled down to the original number of replicas |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlIntraBrokerBalancing

**Description:** Test ensuring the intra-broker disk balancing with Cruise Control works as expected.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Initialize JBOD storage configuration | JBOD storage with specific disk sizes are initialized |
| 2. | Create Kafka broker and controller pools using the initialized storage | Kafka broker and controller pools are created and available |
| 3. | Deploy Kafka with Cruise Control enabled | Kafka deployment with Cruise Control is successfully created |
| 4. | Create Kafka Rebalance resource with disk rebalancing configured | Kafka Rebalance resource is created and configured for disk balancing |
| 5. | Wait for the Kafka Rebalance to reach the ProposalReady state | Kafka Rebalance resource reaches the ProposalReady state |
| 6. | Check the status of the Kafka Rebalance for intra-broker disk balancing | The 'provisionStatus' in the optimization result is 'UNDECIDED' |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlRemoveDisksMode

**Description:** Test verifying the 'remove-disks' mode in Cruise Control, which allows moving data between JBOD disks on the same broker.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Initialize JBOD storage configuration with multiple volumes (disks). | JBOD storage with disk IDs 0, 1, and 2 are initialized. |
| 2. | Deploy Kafka with Cruise Control enabled. | Kafka with Cruise Control is successfully created. |
| 3. | Create KafkaTopic resource and produce data to it. | KafkaTopic resource is created and data is produced to it. |
| 4. | Retrieve initial data directory sizes and partition replicas for the disks being removed. | Initial data directory sizes and partition replicas are retrieved. |
| 5. | Create a KafkaRebalance resource with 'remove-disks' mode, specifying the brokers and volume IDs. | KafkaRebalance resource is created with 'remove-disks' mode and moveReplicasOffVolumes settings. |
| 6. | Wait for the KafkaRebalance to reach the ProposalReady state. | KafkaRebalance reaches the ProposalReady state. |
| 7. | Approve the KafkaRebalance proposal. | KafkaRebalance is approved. |
| 8. | Wait for the KafkaRebalance to reach Ready state. | KafkaRebalance reaches the Ready state. |
| 9. | Verify that data has been moved off the specified disks by checking data directory sizes in the broker pods. | Data directories for the specified volumes are empty or have minimal data, confirming data has been moved off. |
| 10. | Verify that partitions have been moved off the specified disks. | Partitions are no longer present on the specified disks, confirming successful removal. |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlReplicaMovementStrategy

**Description:** Test that verifies the configuration and application of custom Cruise Control replica movement strategies.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 2. | Create Kafka and Cruise Control resources | Kafka and Cruise Control resources are created and deployed |
| 3. | Verify default Cruise Control replica movement strategy | Default replica movement strategy is verified in the configuration |
| 4. | Update Cruise Control configuration with non-default replica movement strategies | Cruise Control configuration is updated with new strategies |
| 5. | Ensure that Cruise Control pod is rolled due to configuration change | Cruise Control pod is rolled and new configuration is applied |
| 6. | Verify the updated Cruise Control configuration | Updated replica movement strategies are verified in Cruise Control configuration |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlTopicExclusion

**Description:** Verify that Kafka Cruise Control excludes specified topics and includes others.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Set topic names | Topic names are set |
| 2. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 3. | Deploy Kafka with Cruise Control enabled | Kafka cluster with Cruise Control is deployed |
| 4. | Create topics to be excluded and included | Topics 'excluded-topic-1', 'excluded-topic-2', and 'included-topic' are created |
| 5. | Create KafkaRebalance resource excluding specific topics | KafkaRebalance resource is created with 'excluded-.*' topics pattern |
| 6. | Wait for KafkaRebalance to reach ProposalReady state | KafkaRebalance reaches the ProposalReady state |
| 7. | Check optimization result for excluded and included topics | Excluded topics are in the optimization result and included topic is not |
| 8. | Approve the KafkaRebalance proposal | KafkaRebalance proposal is approved |
| 9. | Wait for KafkaRebalance to reach Ready state | KafkaRebalance reaches the Ready state |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlWithRebalanceResourceAndRefreshAnnotation

**Description:** Using Kafka cluster within a single namespace to test Cruise Control with rebalance resource and refresh annotation.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 2. | Create Kafka cluster | Kafka cluster with ephemeral storage is created and available |
| 3. | Deploy Kafka Rebalance resource | Kafka Rebalance resource is deployed and in NotReady state |
| 4. | Enable Cruise Control with optimized configuration | Cruise Control is enabled and configured |
| 5. | Perform rolling update on broker pods | All broker pods have rolled successfully |
| 6. | Execute rebalance process | Rebalancing process executed successfully |
| 7. | Annotate Kafka Rebalance resource with 'refresh' | Kafka Rebalance resource is annotated with 'refresh' and reaches ProposalReady state |
| 8. | Execute rebalance process again | Rebalancing process re-executed successfully |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testCruiseControlWithSingleNodeKafka

**Description:** Test verifying that Cruise Control cannot be deployed with a Kafka cluster that has only one broker and ensuring that increasing the broker count resolves the configuration error.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Set up the error message | Error message is set |
| 2. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 3. | Deploy single-node Kafka with Cruise Control | Kafka and Cruise Control deployment initiated |
| 4. | Verify that the Kafka status contains the error message related to single-node configuration | Error message confirmed in Kafka status |
| 5. | Increase the Kafka nodes to 3 | Kafka node count increased to 3 |
| 6. | Check that the Kafka status no longer contains the single-node error message | Error message resolved |

**Labels:**

* [cruise-control](labels/cruise-control.md)


## testKafkaRebalanceAutoApprovalMechanism

**Description:** Test the Kafka Rebalance auto-approval mechanism.

**Steps:**

| Step | Action | Result |
| - | - | - |
| 1. | Create broker and controller KafkaNodePools | Both KafkaNodePools are successfully created |
| 2. | Deploy Kafka cluster with Cruise Control | Kafka cluster with Cruise Control is deployed |
| 3. | Create KafkaRebalance resource with auto-approval enabled | KafkaRebalance resource with auto-approval is created |
| 4. | Perform re-balancing process with auto-approval | Re-balancing process completes successfully with auto-approval |

**Labels:**

* [cruise-control](labels/cruise-control.md)

