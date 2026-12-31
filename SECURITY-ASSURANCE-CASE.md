# Strimzi Security Assurance Case

## Table of Contents

* [Metadata](#metadata)
* [Relationship to the Security Self-Assessment](#1-relationship-to-the-security-self-assessment)
* [Scope](#2-scope)
* [Top-Level Claim](#3-top-level-claim)
* [Security Requirements](#4-security-requirements)
* [Assumptions and Shared Responsibilities](#5-assumptions-and-shared-responsibilities)
* [Assets](#6-assets)
* [Trust Boundaries](#7-trust-boundaries)
* [Threat Model](#8-threat-model)
* [Claims, Arguments, and Evidence](#9-claims-arguments-and-evidence)
* [Secure Design Principles](#10-secure-design-principles)
* [Common Implementation Weakness Countermeasures](#11-common-implementation-weakness-countermeasures)
* [Evidence Index](#12-evidence-index)
* [Residual Risks](#13-residual-risks)
* [Maintenance of the Assurance Case](#14-maintenance-of-the-assurance-case)
* [Conclusion](#15-conclusion)

## Metadata

|                       |                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
|-----------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Assessment Stage      | Complete                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Assessment Date       | 2026-12-14 |
| Software              | [Strimzi](https://github.com/strimzi/strimzi-kafka-operator)                                                                                                                                                                                                                                                                                                                                                                                         |
| Assessment Basis      | Strimzi `1.4.0` tag (`9c7d2e670`) |
| Target Release        | Strimzi 1.4.0 |
| Website               | https://strimzi.io                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Security Provider     | No — Strimzi manages Apache Kafka on Kubernetes; it is not a security product                                                                                                                                                                                                                                                                                                                                                                        |
| SBOM                  | Published per release via Syft, attached as attestations to container images using Sigstore                                                                                                                                                                                                                                                                                                                                                          |
| Included Repositories | [strimzi-kafka-operator](https://github.com/strimzi/strimzi-kafka-operator) (1.4.0), [drain-cleaner](https://github.com/strimzi/drain-cleaner) (1.8.0), [kafka-access-operator](https://github.com/strimzi/kafka-access-operator) (0.4.0), [strimzi-kafka-bridge](https://github.com/strimzi/strimzi-kafka-bridge) (1.3.0), [strimzi-kafka-oauth](https://github.com/strimzi/strimzi-kafka-oauth) (0.18.2), [metrics-reporter](https://github.com/strimzi/metrics-reporter) (0.5.0), [sova](https://github.com/strimzi/sova) (0.2.0) |
| Excluded from Scope   | Kubernetes control plane, CNI plugins, CSI drivers, external identity providers, third-party Kafka Connect plugins, client applications, cert-manager deployment                                                                                                                                                                                                                                                                                     |
| Purpose               | OpenSSF Best Practices Silver criterion `assurance_case`                                                                                                                                                                                                                                                                                                                                                                                             |

This assurance case is aligned with the [Strimzi Security Self-Assessment](SECURITY-SELF-ASSESSMENT.md) for the same release.
The assessment basis is the `1.4.0` tag rather than the release branch, which can change after the release.

### Security Links

| Doc                        | URL                                                                                     |
|----------------------------|-----------------------------------------------------------------------------------------|
| Security Policy            | https://github.com/strimzi/.github/blob/main/SECURITY.md                                |
| Security Documentation     | https://strimzi.io/docs/operators/latest/overview#security-overview_str                 |
| Security Self-Assessment   | [SECURITY-SELF-ASSESSMENT.md](SECURITY-SELF-ASSESSMENT.md)                              |
| OpenSSF Best Practices     | https://www.bestpractices.dev/en/projects/13184                                         |
| OpenSSF Scorecard          | https://scorecard.dev/viewer/?uri=github.com/strimzi/strimzi-kafka-operator             |
| GitHub Security Advisories | https://github.com/strimzi/strimzi-kafka-operator/security/advisories                   |
| Vulnerability Disclosure   | [cncf-strimzi-maintainers@lists.cncf.io](mailto:cncf-strimzi-maintainers@lists.cncf.io) |

### Identifier Prefixes

| Prefix | Meaning              |
|--------|----------------------|
| **AC** | Assurance Case claim |
| **SR** | Security Requirement |
| **A**  | Assumption           |
| **TB** | Trust Boundary       |
| **T**  | Threat               |
| **E**  | Evidence             |

> This document presents a concise security assurance case for Strimzi. 
> It is not an independent security audit or a claim that Strimzi is secure in every configuration. 
> It explains why the project considers its stated security requirements to be adequately met when Strimzi is deployed in a supported environment and the assumptions in this document hold.

## 1. Relationship to the Security Self-Assessment

This assurance case is intentionally narrower than the full Strimzi Security Self-Assessment.

The documents have different purposes:

| Document                     | Purpose                                                                                                                                                               |
|------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Security Self-Assessment** | Describes the project, architecture, actors, security features, development practices, vulnerability history, compliance-related activities, and operational context. |
| **Security Assurance Case**  | States security claims and provides arguments, evidence, assumptions, trust boundaries, threat analysis, and residual risks supporting those claims.                  |

The self-assessment is supporting context for this assurance case, but the assurance case should remain usable and reviewable on its own.

## 2. Scope

### 2.1 In scope

This assurance case covers the Strimzi Cluster Operator and the Strimzi-managed resources and operands represented by the following APIs and components:

- `Kafka` and `KafkaNodePool`;
- `KafkaConnect` and `KafkaConnector`;
- `KafkaMirrorMaker2`;
- `KafkaBridge`;
- `KafkaRebalance` and Cruise Control integration;
- `KafkaTopic` and the Topic Operator;
- `KafkaUser` and the User Operator;
- `StrimziPodSet`;
- Extra Metrics (Sova), the deprecated Kafka Exporter, and the Kafka Agent;
- Strimzi-generated certificates, Kubernetes RBAC resources, Services, and NetworkPolicy resources;
- Strimzi Drain Cleaner;
- the separately installed Strimzi Access Operator (`KafkaAccess`), limited to its shipped RBAC and credential-binding boundary;
- Strimzi OAuth for Apache Kafka;
- Strimzi Metrics Reporter;
- Strimzi release container images and their published SBOMs and signatures;
- the development and vulnerability-response practices of the included Strimzi repositories.

Externally maintained components are covered only where explicitly identified by evidence in this document.

### 2.2 Out of scope

The following are not secured or fully controlled by Strimzi and are outside the product assurance claim:

- the Kubernetes API server, etcd, nodes, CNI, CSI, admission controllers, and infrastructure configuration;
- Kubernetes audit logging and Kubernetes Secret encryption at rest, neither of which Strimzi enables or configures;
- encryption of Kafka data stored on persistent volumes;
- inspection or auditing of Kafka message content;
- security of customer applications and Kafka clients;
- security of third-party Kafka Connect plugins and systems reached by connectors;
- external identity providers, certificate authorities, proxies, registries, and artifact repositories;
- the cert-manager deployment and its Issuers when certificate issuance is delegated to cert-manager;
- custom authentication, authorization, PodSecurityProvider, and Gatekeeper plugins supplied by users;
- user-created listener configurations that disable TLS, authentication, authorization, or network restrictions;
- direct Kafka administration performed outside Strimzi custom resources;
- protection against a Kubernetes cluster administrator or an attacker with equivalent privileges.

## 3. Top-Level Claim

### AC-0 — Strimzi adequately meets its stated security requirements

**Claim:**

> When a patched Strimzi release is deployed on a supported and appropriately secured Kubernetes cluster, and the deployment assumptions in this document are satisfied, Strimzi provides reasonable protection for the confidentiality, integrity, and availability of its operator-managed control plane, credentials, and Kafka communication paths against the threats identified in this assurance case.

**Argument:**

The claim is supported because:

1. security responsibilities and deployment assumptions are explicitly identified;
2. trust boundaries and security-sensitive interfaces are documented;
3. likely threats are analysed using STRIDE;
4. security controls are applied at the Kubernetes, Kafka, container and pod security, and release-supply-chain layers;
5. secure design principles are reflected in the architecture and defaults where practical;
6. relevant common implementation weaknesses are prevented, reduced, detected, or explicitly assigned to the deployment environment;
7. known limitations and residual risks are documented rather than treated as fully mitigated;
8. the project maintains public vulnerability reporting and remediation processes.

AC-0 is supported by claims AC-1 through AC-7 below.

## 4. Security Requirements

| ID       | Security requirement                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
|----------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **SR-1** | Only authorized Kubernetes identities can create or modify Strimzi custom resources and the Kubernetes resources managed from them.                                                                                                                                                                                                                                                                                                                                                     |
| **SR-2** | Strimzi-managed component identities and credentials are generated, stored, distributed, and rotated without hard-coded shared credentials.                                                                                                                                                                                                                                                                                                                                             |
| **SR-3** | Security-sensitive Kafka communication paths support authenticated and encrypted communication. Communication inside a Strimzi-managed Kafka cluster is configured with TLS encryption and mTLS authentication by default, and can only be weakened by an explicit user change through the `strimzi.io/internal-cluster-security` annotation ([SIP-150](https://github.com/strimzi/proposals/blob/main/150-configurable-security-of-internal-communication.md), Early Access in 1.3.0). |
| **SR-4** | Strimzi components receive only the Kubernetes privileges required for their documented functions, subject to the limitations of the operator delegation model.                                                                                                                                                                                                                                                                                                                         |
| **SR-5** | Untrusted or invalid custom-resource input is structurally validated before storage where supported and semantically validated during reconciliation.                                                                                                                                                                                                                                                                                                                                   |
| **SR-6** | Strimzi releases provide integrity and transparency information that allows users to verify released container images and inspect their software composition.                                                                                                                                                                                                                                                                                                                           |
| **SR-7** | Security defects can be reported privately, assessed, fixed, and communicated through a documented vulnerability-response process.                                                                                                                                                                                                                                                                                                                                                      |
| **SR-8** | Reconciliation, rolling updates, and Kubernetes workload management reduce avoidable service disruption, while operational denial-of-service and infrastructure failures remain shared responsibilities.                                                                                                                                                                                                                                                                                |

These requirements describe what the project intends to provide. 
They do not imply that every user-created Kafka listener or every Kubernetes deployment is secure without additional configuration.

## 5. Assumptions and Shared Responsibilities

The top-level claim depends on the following assumptions.

| ID       | Assumption or responsibility                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **A-1**  | The Kubernetes cluster is within its supported version range and is maintained with security updates.                                                                                                                                                                                                                                                                                                                                                                                        |
| **A-2**  | Kubernetes authentication and RBAC prevent untrusted users from modifying Strimzi custom resources (which confers read access to all Secrets in the namespace and code execution as the operand ServiceAccounts), operator workloads, RBAC bindings, Secrets, admission policies, or release images.                                                                                                                                                                                         |
| **A-3**  | Kubernetes Secrets are protected using least-privilege RBAC and, where confidentiality at rest is required, Kubernetes encryption at rest or an equivalent platform control.                                                                                                                                                                                                                                                                                                                 |
| **A-4**  | The installed CNI enforces Kubernetes NetworkPolicy resources. Where source restrictions are required, users configure listener `networkPolicyPeers` or equivalent external controls.                                                                                                                                                                                                                                                                                                        |
| **A-5**  | Kafka listeners exposed to applications are configured with TLS and appropriate authentication and authorization for the deployment's risk level.                                                                                                                                                                                                                                                                                                                                            |
| **A-6**  | Component REST APIs, especially the Kafka Connect REST API and Kafka Bridge API, are not exposed to untrusted networks without appropriate network restrictions and an authentication layer where required. Users add their own restrictions for interfaces that Strimzi generates without peer restrictions — Prometheus metrics, JMX, and Entity Operator healthcheck ports — and are aware that the Kafka Connect NetworkPolicy is only generated when the Connector Operator is enabled. |
| **A-7**  | Kafka Connect plugin artifacts, build inputs, and output registries are trusted or independently verified.                                                                                                                                                                                                                                                                                                                                                                                   |
| **A-8**  | Persistent storage encryption, backup protection, node security, and infrastructure availability are provided by the Kubernetes platform or infrastructure operator.                                                                                                                                                                                                                                                                                                                         |
| **A-9**  | Users deploy a patched Strimzi release and respond to published Strimzi and Apache Kafka security advisories.                                                                                                                                                                                                                                                                                                                                                                                |
| **A-10** | Custom plugins and user overrides are reviewed because they can weaken or replace built-in controls. This includes Gatekeeper plugins, custom authentication and authorization plugins, and custom PodSecurityProviders, all of which execute inside an operator process holding that operator's Kubernetes credentials.                                                                                                                                                                     |
| **A-11** | Where certificate issuance is delegated to cert-manager, the cert-manager deployment, its Issuers, and custody of the CA private keys are the user's responsibility. For a Clients CA of `type: cert-manager`, the user also issues client certificates themselves and configures `KafkaUser` resources with `authentication.type: tls-external`.                                                                                                                                            |
| **A-12** | Where internal cluster security is reconfigured away from the default, the resulting exposure is assessed by the user. In particular, selecting `authentication: none` together with Kafka authorization requires granting the `ANONYMOUS` principal super-user rights, which also grants unrestricted access to any other connection Kafka identifies as `ANONYMOUS`.                                                                                                                       |

If these assumptions do not hold, compensating controls are required and AC-0 might not be justified for that deployment.

## 6. Assets

The primary assets considered by this assurance case are:

- desired-state configuration in Strimzi custom resources;
- Kafka topic metadata, user configuration, ACLs, and quotas managed through Strimzi;
- Kafka message data and cluster availability;
- Cluster CA and Clients CA private keys;
- broker, operator, and client certificates and passwords;
- Kubernetes ServiceAccount tokens and delegated RBAC authority;
- Kubernetes Secrets and ConfigMaps referenced by Strimzi workloads;
- Access Operator binding Secrets containing Kafka connection details and optional user credentials;
- Kafka Connect connector configuration and plugin code;
- container images, release artifacts, SBOMs, and signing identities;
- reconciliation status, logs, metrics, and audit records;
- the integrity of Strimzi-managed pods, Services, NetworkPolicies, and RBAC resources.

## 7. Trust Boundaries

A trust boundary exists where data, identity, configuration, or execution crosses into a context with a different level of trust.

| ID        | Boundary                                                           | Trust change and risk                                                                                                                                                                                                                                                                                           | Primary controls                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Responsibility                                                      |
|-----------|--------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------|
| **TB-1**  | User or automation → Kubernetes API                                | Untrusted or partially trusted users submit security-relevant desired state. Strimzi does not defend against a caller that already holds write access to a Strimzi custom resource: that access is equivalent to reading every Secret in the namespace and to code execution under the operand ServiceAccounts. | Kubernetes authentication and RBAC, CRD schema validation, admission controls, reconciliation-time validation.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Kubernetes administrator and Strimzi.                               |
| **TB-2**  | Cluster Operator → Kubernetes API                                  | A highly privileged controller creates workloads, Secrets, RBAC, Services, and policies.                                                                                                                                                                                                                        | ServiceAccount authentication, scoped Roles and ClusterRoles, namespace watch configuration, audit logging if enabled.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Strimzi and Kubernetes administrator.                               |
| **TB-3**  | Operand pod → Kubernetes API                                       | Managed workloads may receive API access for rack awareness, custom resources, or Secrets.                                                                                                                                                                                                                      | Dedicated ServiceAccounts, delegated RBAC, token-mount configuration, namespace scoping.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Strimzi and Kubernetes administrator.                               |
| **TB-4**  | Kafka client → Kafka listener                                      | External identities access Kafka data and administrative operations.                                                                                                                                                                                                                                            | Listener TLS, mTLS/SCRAM/OAuth/custom authentication, Kafka authorization, quotas, network restrictions.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Strimzi provides configuration; user selects and operates controls. |
| **TB-5** | Strimzi component → Kafka protocol endpoint | Operators and operands perform trusted Kafka operations. | TLS and mTLS by default; optional ServiceAccount authentication (OAUTHBEARER) validates the token audience and a listener-specific allowlist of subjects. SIP-150 also permits disabling authentication. CAs can be built-in or delegated to cert-manager; Kafka ACLs apply where relevant. | Strimzi and user configuration. |
| **TB-6**  | User, proxy, or operator → component HTTP/REST or metrics endpoint | REST, metrics, JMX, and health endpoints can expose data or administrative actions outside Kubernetes RBAC.                                                                                                                                                                                                     | Service exposure, NetworkPolicy, TLS where supported, authenticated proxy or service mesh where required. Generated policies restrict the Connect REST API, Cruise Control, and the Kafka Agent to specific peers; metrics, JMX, and Entity Operator healthcheck ports are generated without peer restrictions. The Kafka Agent (8443) authenticates callers in the `mtls` and `service-account` internal-security modes, and serves plain HTTP when encryption is `none`. Cruise Control's REST API uses HTTP Basic authentication by default. JMX supports password authentication when configured. | User and platform administrator.                                    |
| **TB-7**  | Kafka Connect build pod → artifact source and container registry   | External plugin code enters a privileged build and runtime supply chain.                                                                                                                                                                                                                                        | Explicit build configuration, digest/checksum verification where configured, trusted registries, pod security controls, image policy.                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | User and platform administrator.                                    |
| **TB-8**  | Pod → persistent volume                                            | Kafka data leaves process memory and is stored by external infrastructure.                                                                                                                                                                                                                                      | CSI/storage access control, volume encryption, node protection, backups.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Infrastructure administrator; outside Strimzi.                      |
| **TB-9**  | CI/release workflow → public registry and release hosting          | A compromised release process could publish malicious artifacts.                                                                                                                                                                                                                                                | Protected repository workflow, reviewed changes, GitHub OIDC keyless signing, SBOM publication, user verification.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Strimzi project and artifact consumer.                              |
| **TB-10** | Namespace-scoped resources → cluster-scoped resources              | Delegated permissions may cross namespace boundaries or access cluster-scoped objects.                                                                                                                                                                                                                          | Separate ClusterRoles, restricted RoleBindings/ClusterRoleBindings, feature controls, security regression tests.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Strimzi and Kubernetes administrator.                               |
| **TB-11** | User-supplied code → operator process                              | Gatekeeper plugins ([SIP-144](https://github.com/strimzi/proposals/blob/main/144-Strimzi-Gatekeeper-plugin-system.md)), custom authentication and authorization plugins, and custom PodSecurityProviders are loaded into a privileged process.                                                                  | Plugins are opt-in and must be placed on the operator classpath or baked into a custom image, so adding one requires the same authority as changing the operator Deployment. Plugin loading fails the operator start-up rather than continuing silently. No built-in plugins are enabled by default.                                                                                                                                                                                                                                                                                                  | User.                                                               |
| **TB-12** | `KafkaAccess` author → Access Operator → binding Secret | A privileged, separately installed controller reads Kafka and user information and can copy credentials across namespaces into binding Secrets. | Restrict `KafkaAccess` write and binding Secret read access. The shipped manifests grant cluster-wide Secret read and write permissions; do not assume Cluster Operator watch scope limits the Access Operator. | Kubernetes administrator and Strimzi. |

## 8. Threat Model

### 8.1 Method

The project applies STRIDE to the assets and trust boundaries above. 
Threats are considered from these attacker positions:

- an authenticated Kubernetes user with limited namespace permissions;
- a compromised application or operand pod;
- a network attacker able to reach an exposed listener or REST API;
- a malicious or compromised external plugin or artifact source;
- a compromised CI dependency or release workflow;
- an attacker who has obtained a credential but not cluster-administrator access.

A fully privileged Kubernetes cluster administrator is outside the threat model because that identity can replace Strimzi workloads, Secrets, RBAC, and admission controls.

### 8.2 Threats, controls, and residual risk

| ID       | STRIDE                                          | Threat                                                                                                                                                            | Boundary/assets                                                  | Argument and controls                                                                                                                                                                                                                                                                                                                                               | Residual risk                                                                                                                                                                                                                                                                                                                                                                   |
|----------|-------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **T-01** | Spoofing / Tampering                            | An unauthorized user creates or modifies a Strimzi custom resource to weaken security or execute operator actions.                                                | TB-1; custom resources and managed workloads.                    | Kubernetes RBAC controls write access. CRD schemas reject structurally invalid objects. The operator performs semantic checks during reconciliation. Admission policy can impose deployment-specific restrictions.                                                                                                                                                  | A user authorized to modify any Strimzi resource that accepts `template.pod.volumes`, `env.valueFrom`, or `image` can read any Secret in its namespace and execute arbitrary code under the operand ServiceAccount, and can intentionally choose insecure listener, image, plugin, template, or namespace settings. Fine-grained admission policy is a platform responsibility. |
| **T-02** | Elevation of privilege                          | The Cluster Operator ServiceAccount or pod is compromised and its reconciliation privileges are abused.                                                           | TB-2 and TB-10; Kubernetes resources, Secrets, and RBAC.         | The operator uses dedicated ServiceAccounts and separated ClusterRoles/RoleBindings. Namespace watch scope can reduce resource scope. Images are signed and deployments can pin immutable versions.                                                                                                                                                                 | Operator compromise remains high impact. Some cluster-scoped or delegated permissions are necessary for supported features. Runtime detection and admission policy are external controls.                                                                                                                                                                                       |
| **T-03** | Elevation of privilege / Information disclosure | An operand ServiceAccount accesses unrelated custom resources or Secrets.                                                                                         | TB-3 and TB-10; Secrets and namespace resources.                 | Roles are separated by component and recent advisories resulted in narrower privilege behaviour. Users can isolate sensitive deployments in separate namespaces and restrict token mounting.                                                                                                                                                                        | Namespace-level access can remain broader than a single object. Misconfigured or vulnerable RBAC may expose unrelated resources.                                                                                                                                                                                                                                                |
| **T-04** | Spoofing                                        | A rogue broker or component presents an untrusted identity to an internal Kafka endpoint.                                                                         | TB-5; cluster identity and Kafka traffic.                        | Strimzi-managed internal Kafka identities use certificates issued by the configured Cluster CA, and peers validate trusted CA material. Certificates are renewed and rotated. Where issuance is delegated to cert-manager (SIP-100), Strimzi holds no CA private key at all and removes any key Secret left over from a previous mode.                              | Compromise of a CA key or incorrectly configured custom CA chain can undermine identity. Delegating to cert-manager moves that exposure to the Issuer rather than removing it. Revocation and client trust-store update remain operational concerns.                                                                                                                            |
| **T-05** | Information disclosure / Tampering              | Kafka traffic is intercepted or altered.                                                                                                                          | TB-4 and TB-5; Kafka credentials and message data.               | Internal Kafka communication uses TLS encryption and mTLS authentication unless the `strimzi.io/internal-cluster-security` annotation is set; the operator rejects an mTLS configuration without TLS, and records the active mode in the `Kafka` resource status so that silent drift is detected. User listeners support TLS and authenticated client mechanisms.  | User listeners can be configured without TLS. Internal encryption and authentication can each be set to `none`. With `authentication: none` the operator adds no component to `super.users`, so enabling authorization then requires the user to grant `ANONYMOUS` super-user rights (A-12). TLS does not protect data at rest or a compromised endpoint.                       |
| **T-06** | Spoofing / Elevation of privilege | An attacker reaches Kafka Connect REST and creates or changes connectors to access credentials or external data. | TB-6 and TB-10; connector configuration, Secrets, and external systems. | Strimzi supports management through `KafkaConnector` resources. Where the Connector Operator is enabled, the generated NetworkPolicy restricts the REST port to the Cluster Operator and Connect pods. Strimzi 1.4.0 fixes cross-namespace Connect REST access (E-26). | When the Connector Operator is disabled, no Connect NetworkPolicy is generated. The API has no built-in authentication; operators must restrict network exposure and add authentication where needed. A compromised trusted caller or connector can still access data. |
| **T-07** | Information disclosure                          | TLS private keys, SCRAM passwords, or referenced credentials are read from Kubernetes Secrets.                                                                    | TB-2 and TB-3; credentials.                                      | Credentials are generated dynamically where applicable and stored in Kubernetes Secrets. Access is controlled using Kubernetes RBAC and namespace boundaries.                                                                                                                                                                                                       | Kubernetes Secrets require platform encryption-at-rest configuration for storage confidentiality. Any pod or user permitted to read a Secret can disclose it.                                                                                                                                                                                                                   |
| **T-08** | Tampering / Elevation of privilege              | A malicious Kafka Connect plugin or build artifact compromises the build pod, Connect process, node, or external systems.                                         | TB-7; build environment and runtime.                             | Builds are explicit user actions and can be constrained using pod security, image policy, trusted artifact sources, checksums, and isolated build infrastructure. Under the Restricted pod security provider, builds requiring incompatible privileges are rejected rather than executed.                                                                           | Strimzi does not validate the behaviour of third-party plugins. Plugin code executes with the Kafka Connect process's authority. Builds need elevated privileges under the default Baseline provider, and a user-supplied container security context overrides the Restricted provider's rejection.                                                                             |
| **T-09** | Tampering                                       | A Strimzi container image or release artifact is replaced during publication or distribution.                                                                     | TB-9; release artifacts.                                         | Release container images are signed using Sigstore-based signing, and SBOMs are published and signed. Users can verify signatures and pin immutable image digests.                                                                                                                                                                                                  | Signing does not enforce verification at deployment time. Consumers need admission or deployment policy that rejects unverified images.                                                                                                                                                                                                                                         |
| **T-10** | Denial of service                               | Excessive custom resources, expensive reconciliation, connector failures, or repeated updates exhaust operator or cluster resources.                              | TB-1, TB-2, and TB-6; operator and workload availability.        | Kubernetes quotas, admission policy, resource requests/limits, reconciliation locking and retry behaviour, and Kafka quotas reduce some exhaustion scenarios.                                                                                                                                                                                                       | The operator does not provide a universal tenant-level rate limiter. A user with broad write access can still create disruptive valid configurations.                                                                                                                                                                                                                           |
| **T-11** | Information disclosure                          | Kafka data is read from persistent volumes, snapshots, or backups.                                                                                                | TB-8; Kafka message data.                                        | Kubernetes storage access controls and infrastructure encryption can protect volumes and backups.                                                                                                                                                                                                                                                                   | Strimzi does not encrypt Kafka log segments at rest. This threat is outside the Strimzi product boundary and must be addressed by the platform.                                                                                                                                                                                                                                 |
| **T-12** | Repudiation                                     | Security-relevant custom-resource or Kafka-side changes cannot be attributed.                                                                                     | TB-1, TB-2, TB-4; configuration and metadata.                    | Kubernetes audit logs can record API activity when configured. Resource status and operator logs provide operational evidence. Kafka authorization and external audit tooling can add Kafka-side records.                                                                                                                                                           | Kubernetes auditing is platform-configured and does not capture all direct Kafka Admin API activity. Kubernetes resources do not provide a permanent history of every prior value.                                                                                                                                                                                              |
| **T-13** | Information disclosure / Elevation of privilege | An exposed Kafka Bridge API is used by an unauthorized caller.                                                                                                    | TB-6 and TB-4; Kafka data and client authority.                  | The Bridge's Kafka connection supports TLS and authentication. Exposure can be limited using Services, ingress/proxy controls, and NetworkPolicy.                                                                                                                                                                                                                   | HTTP caller authentication and authorization must be evaluated separately from the Bridge's identity toward Kafka.                                                                                                                                                                                                                                                              |
| **T-14** | Tampering                                       | A custom authentication, authorization, PodSecurityProvider, Gatekeeper plugin, or template override weakens generated controls.                                  | TB-1, TB-4, TB-10, TB-11; generated workloads and access policy. | Extension points are explicit configuration and are subject to CR validation and Kubernetes admission controls. Installing a Gatekeeper plugin or custom provider requires modifying the operator image or classpath, which is itself a privileged change.                                                                                                          | User-provided code and overrides are trusted inputs. Strimzi cannot guarantee their security. A mutating Gatekeeper plugin changes the configuration used during reconciliation without persisting it, so Kubernetes audit records show the submitted resource rather than the effective one; operator logs are the only record of the difference.                              |
| **T-15** | Information disclosure / Tampering              | An attacker who reaches a Kafka Connect or MirrorMaker 2 worker pod moves laterally through unauthenticated worker-to-worker traffic.                             | TB-6; connector configuration, offsets, and Kafka credentials.   | Worker pods are placed behind generated NetworkPolicies where the Connector Operator is enabled — MirrorMaker 2 always enables it, so it always receives a policy — and can be further isolated with tighter peer selectors, a service mesh, or an authenticated proxy.                                                                                             | The configurable internal cluster security of SIP-150 covers only the Kafka cluster itself. Worker-to-worker coordination traffic and the internal Connect REST API are neither encrypted nor authenticated by Strimzi, so network controls are the only boundary.                                                                                                              |
| **T-16** | Elevation of privilege | A component with automatic super-user status is compromised and used for unrestricted Kafka access. | TB-5; all Kafka topics, groups, and administrative operations. | When Kafka authorization and internal authentication are enabled, automatic grants are bound to certificate or ServiceAccount identities. Only deployed optional components get those grants (E-22). | Granted identities bypass Kafka ACLs by design. This includes metrics-only workloads such as Extra Metrics and Kafka Exporter; their grants cannot be narrowed to the operations they need. |
| **T-17** | Information disclosure                          | An unauthorized workload scrapes unauthenticated metrics, JMX, or healthcheck endpoints to learn cluster, topic, and consumer-group metadata.                     | TB-6; reconciliation status, metrics, and Kafka metadata.        | Metrics are opt-in per component. Where they are enabled, exposure can be narrowed with user-defined NetworkPolicies, and metrics collection can be scoped with the Strimzi Metrics Reporter allow-list.                                                                                                                                                            | The NetworkPolicies Strimzi generates for metrics, JMX, and Entity Operator healthcheck ports carry no peer restriction, so by default these endpoints are reachable from every namespace. They are served over plain HTTP with no authentication.                                                                                                                              |
| **T-18** | Tampering / Spoofing                            | A deployment relies on an Early Access security feature whose behaviour or configuration interface changes, leaving the intended control absent or misconfigured. | TB-5; internal Kafka identity and encryption.                    | Early Access status is stated in the documentation for both affected features. Defaults remain the established secure modes, so a deployment that does not opt in is unaffected. The active internal security mode is reported in the `Kafka` resource status.                                                                                                      | Internal cluster security (SIP-150) is configured through an annotation that is explicitly described as a temporary interface, and cert-manager integration (SIP-100) is documented as not recommended for production. Both have had less production exposure than the defaults they replace.                                                                                   |

## 9. Claims, Arguments, and Evidence

### AC-1 — Control-plane changes are mediated by Kubernetes authorization

**Claim:** Unauthorized identities cannot normally change Strimzi desired state or operator-managed resources.

**Argument:**

- Strimzi custom resources are Kubernetes API resources and therefore use Kubernetes authentication and RBAC.
- The Cluster Operator uses its own ServiceAccount and role bindings to reconcile only within its configured authority.
- CRD OpenAPI schemas reject structurally invalid custom resources before storage.
- Semantic errors are detected during reconciliation and reported through resource status and events.
- Deployment-specific rules can be enforced before reconciliation using Kubernetes admission policy.

**Evidence:** E-01, E-02, E-03, E-08.

**Limitations:** Write access to a Strimzi custom resource is equivalent to read access to every Secret in that namespace and to code execution under the operand ServiceAccounts.
A resource author can mount any Secret through `template.pod.volumes` or `env.valueFrom.secretKeyRef`, which are validated by volume name only, and can run any container image through `spec.image`.
Only identities that already hold these privileges should be granted `create`, `update`, or `patch` on Strimzi resources.
Kubernetes administrators and identities granted write access to Strimzi resources are therefore trusted.
Reconciliation-time validation is not equivalent to rejecting the original Kubernetes API request.

### AC-2 — Component and Kafka identities are managed without hard-coded credentials

**Claim:** Strimzi generates or references unique credentials for managed identities and automates certificate lifecycle operations.

**Argument:**

- Strimzi generates Cluster CA and Clients CA material by default, or accepts supported externally managed CA configurations.
- Broker and component certificates are generated for their intended identities.
- `KafkaUser` resources can cause TLS or SCRAM credentials to be generated and stored in Kubernetes Secrets.
- Certificate renewal and CA rotation are reconciled by the operator.
- `clusterCa.keySize` and `clientsCa.keySize` control newly generated RSA keys (4096 bits by default, 2048 minimum); changing the setting does not rotate existing keys or change externally managed keys.
- Each CA can instead be delegated to cert-manager ([SIP-100](https://github.com/strimzi/proposals/blob/main/100-external-certificate-manager.md)), in which case Strimzi holds no CA private key and the operator removes any key Secret retained from a previous mode.
- Internal Kafka authentication can alternatively use short-lived, audience-scoped Kubernetes ServiceAccount tokens instead of long-lived certificates ([SIP-150](https://github.com/strimzi/proposals/blob/main/150-configurable-security-of-internal-communication.md)).

**Evidence:** E-01, E-02, E-09, E-17, E-18, E-21.

**Limitations:** Secret confidentiality depends on Kubernetes RBAC and encryption-at-rest configuration.
Custom CA configuration and trust-store management introduce deployment-specific risk.
Credential revocation and client trust updates may require operational coordination.
cert-manager integration is Early Access in 1.3.0 and is documented as not recommended for production.
A Clients CA of `type: cert-manager` is not used by the operator to issue client certificates: `KafkaUser` resources must use `authentication.type: tls-external` and the user issues those certificates themselves.

### AC-3 — Network communication can be authenticated and encrypted

**Claim:** Strimzi provides secure communication mechanisms for internal Kafka traffic and user-facing Kafka listeners.

**Argument:**

- Communication inside a Strimzi-managed Kafka cluster uses TLS encryption and mTLS authentication with Strimzi-managed certificates unless the user changes it, and the operator rejects an mTLS configuration that is not backed by TLS.
- In the Early Access ServiceAccount mode, internal Kafka listeners check both the token audience and a listener-specific allowlist of ServiceAccount subjects. The control-plane listener allows only Kafka nodes and the Cluster Operator; the replication listener also allows deployed components that need it. The Kafka Agent checks allowed ServiceAccount subjects during token validation.
- Kafka listeners support TLS and mTLS, SCRAM-SHA-512, and custom authentication mechanisms; OAuth 2.0 is supported through `type: custom`, as are OPA and Keycloak authorization.
- Kafka authorization can be enabled at the cluster level through the `Kafka` custom resource.
- Strimzi generates NetworkPolicy resources, and listener peer restrictions can be configured.
- Component REST APIs are treated as separate trust boundaries and require interface-specific exposure controls.

**Evidence:** E-01, E-02, E-04, E-05, E-17, E-22, E-23, E-26.

**Limitations:** User-facing listeners can be configured without TLS or authentication.
NetworkPolicy enforcement depends on the CNI.
Generated listener NetworkPolicies do not by themselves guarantee least-access source restrictions, and the generated policies for metrics, JMX, and Entity Operator healthcheck ports carry no peer restriction at all.
REST API authentication is not universally provided by Kubernetes RBAC.
The configurable internal cluster security of SIP-150 covers the Kafka cluster only — brokers, controllers, the Cluster Operator, the Topic and User Operators running in the Entity Operator, Cruise Control, Extra Metrics, Kafka Exporter, and the Kafka Agent.
It does not cover worker-to-worker communication between Kafka Connect or MirrorMaker 2 pods, their internal REST API, or standalone Topic and User Operator deployments.

### AC-4 — Privileges and workload security are limited where practical

**Claim:** Strimzi applies least privilege and workload hardening controls appropriate to its operator architecture.

**Argument:**

- Components use dedicated or intentionally shared ServiceAccounts based on their functions.
- ClusterRoles are separated by purpose, including operator, watched-resource, broker, entity-operator, client, and leader-election responsibilities.
- Namespace-scoped watch configuration can reduce the set of namespace resources controlled by the operator.
- With `rbac.preferNamespaced` enabled and `watchAnyNamespace` disabled, the Helm chart uses namespace-scoped RBAC where possible.
- Extra Metrics uses a dedicated ServiceAccount with read access scoped to the named TLS Secrets it needs when internal TLS is enabled.
- Strimzi-provided container images run as non-root (UID 1001) by default.
- Since Strimzi 1.2.0, the Cluster, Topic, and User Operator installation files and the Cluster Operator Helm chart run the operators' own containers with a security context that matches the restricted Kubernetes Pod Security Standard: non-root execution, disabled privilege escalation, all Linux capabilities dropped, a read-only root filesystem, and the runtime-default seccomp profile.
- For managed operands, Strimzi provides both a Baseline and a Restricted pod security provider. The default is `BaselinePodSecurityProvider`; `RestrictedPodSecurityProvider` applies restricted controls to operand pods — disabled privilege escalation, non-root execution, the `RuntimeDefault` seccomp profile, and all Linux capabilities dropped, but no read-only root filesystem — and is selected through the `STRIMZI_POD_SECURITY_PROVIDER_CLASS` configuration.

**Evidence:** E-01, E-03, E-10, E-11, E-23, E-24, E-25.

**Limitations:** Some features require cluster-scoped access or additional Linux capabilities.
The default operand pod security provider is Baseline, not Restricted, so operand containers do not receive a restricted security context unless the deployment opts in or supplies its own.
User templates and custom PodSecurityProviders can override generated settings.
Under the Restricted provider, Kafka Connect builds using Buildah are rejected rather than run with elevated privileges — but a user-supplied container security context in the build template is honoured instead, which reinstates those privileges.
The operator remains a high-value privileged controller.

### AC-5 — Common unsafe input and implementation patterns are reduced

**Claim:** Strimzi reduces common implementation weaknesses through typed APIs, validation, safe libraries, review, automated testing, and analysis.

**Argument:**

- Custom resources use generated Java model classes and Kubernetes CRD schemas.
- The Fabric8 Kubernetes client provides typed serialization for Kubernetes API interaction.
- Semantic validation occurs during reconciliation.
- Pull requests require approval from at least two maintainers, or one maintainer and one component owner, and run unit, integration, and system tests.
- CodeQL runs on every push to `main`, on pull requests, and on a weekly schedule; Snyk and FOSSA scan dependencies and container images on pushes to `main` and during releases, and their GitHub integrations also report on pull requests.
- Third-party GitHub Actions are generally pinned by commit SHA, with a documented tag-pinned exception for the OSPS Baseline publisher. Workflow permissions are configured per workflow and narrowed per job where needed.
- Snyk and FOSSA scan after successful `main` builds from the project repository and during release workflows.
- Dependency and base-image vulnerabilities can be remediated through normal releases or the CVE rebuild process.

**Evidence:** E-06, E-07, E-12, E-13, E-19.

**Limitations:** Static analysis and testing cannot prove the absence of vulnerabilities.
Java reduces exposure to common memory-corruption errors in project source but does not eliminate vulnerabilities in native libraries, the JVM, Kafka, operating-system packages, or third-party plugins.

### AC-6 — Published artifacts can be independently verified

**Claim:** Consumers can verify the origin of Strimzi container images and inspect published software composition information.

**Argument:**

- Strimzi documents verification of container image signatures.
- Current releases use GitHub OIDC-based keyless signing.
- SBOMs are generated with Syft and published as signed attestations covering container images, release archives, and the Helm chart.
- Container images are built and published for `amd64`, `arm64`, `ppc64le`, and `s390x` through the same attested workflow.
- Users can pin image digests and enforce verification using deployment or admission policy.

**Evidence:** E-06, E-14, E-19.

**Limitations:** Strimzi publication of signatures does not force a Kubernetes deployment to verify them.
Provenance attestations should be claimed only when an exact published artifact and verification procedure are linked.

### AC-7 — Security defects are handled through a public process

The 1.4.0 release provides concrete remediation evidence (E-26): two Cluster Operator fixes cover Cruise Control credential disclosure in error messages and cross-namespace Connect REST API access.
The bundled Bridge 1.3.0 update fixes two separate startup logging disclosures affecting inbound HTTP TLS and outbound Kafka credentials.

**Claim:** The project provides a mechanism to report, assess, fix, and disclose security vulnerabilities.

**Argument:**

- Security reports are accepted privately through the documented maintainer channel.
- The security policy tells users not to report active vulnerabilities publicly.
- Security advisories identify affected and fixed versions.
- Patch or minor releases are used to deliver fixes based on severity and upstream availability.
- Public advisories provide evidence that identified weaknesses have resulted in corrective changes.

**Evidence:** E-08, E-09, E-15, E-26.

**Limitations:** Response times and supported-version commitments should not be inferred beyond the published security policy.
Vulnerabilities in Apache Kafka and external components may depend on upstream fixes.

## 10. Secure Design Principles

The following table provides the assurance argument that commonly accepted secure design principles have been applied.
These are design arguments, not claims that the principles are perfectly achieved in every configuration.

| Principle                       | Application and argument                                                                                                                                                                                                          | Evidence                | Qualification                                                                                                                                                                                                                                                                                                                          |
|---------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Least Privilege**             | Operator and operand permissions are divided across purpose-specific roles and ServiceAccounts. Watch scope and feature controls can reduce effective authority.                                                                  | E-01, E-03, E-09.       | Some cluster-scoped and delegation permissions are intrinsic to the operator model. Historical advisories show that role design requires continuing review.                                                                                                                                                                            |
| **Fail-Safe Defaults**          | Internal Kafka communication is encrypted and mutually authenticated unless a user changes it. Certificates are generated automatically. NetworkPolicy generation is enabled by default.                                          | E-01, E-02, E-17.       | User listeners, REST APIs, and listener source restrictions require explicit security decisions. The operand pod security provider defaults to Baseline rather than Restricted, and generated policies for listeners, metrics, and JMX carry no peer restriction. The default is not universally the strongest possible configuration. |
| **Complete Mediation**          | Kubernetes API changes pass through Kubernetes authentication and authorization; Kafka access passes through listener authentication and optional authorization; operator changes are reconciled from declared resources.         | E-01, E-02.             | Direct Kafka administration and component REST APIs are separate paths and are not fully mediated by Kubernetes RBAC.                                                                                                                                                                                                                  |
| **Separation of Privilege**     | Cluster and Clients CAs separate component identity from client identity. Operator, broker, entity-operator, and client permissions are represented by separate roles. Release publication requires repository and CI identities. | E-03, E-06.             | Some components share pods or ServiceAccounts. Compromise of a CA, operator, or shared identity can have broad impact.                                                                                                                                                                                                                 |
| **Economy of Mechanism**        | Strimzi reuses Kubernetes RBAC, Secrets, Services, NetworkPolicy, and standard TLS instead of introducing independent security subsystems for each concern.                                                                       | E-01, E-02, E-03.       | The combination of Kubernetes, Kafka, operators, and extensibility remains operationally complex.                                                                                                                                                                                                                                      |
| **Open Design**                 | Source code, design proposals, documentation, release processes, and vulnerability advisories are publicly available. Security does not rely on secret algorithms or undocumented protocols.                                      | E-06, E-08, E-09, E-16. | Public design does not replace review, secure configuration, or testing. The Gatekeeper plugin interfaces ship in 1.3.0 without user documentation, so that extension point is open in source but not yet publicly specified.                                                                                                          |
| **Least Common Mechanism**      | Major controllers and operands are separated into different workloads where practical, with communication through defined APIs and Kafka protocols.                                                                               | E-01, E-03.             | Entity Operator containers and some shared Kubernetes mechanisms create common dependencies and shared failure domains.                                                                                                                                                                                                                |
| **Psychological Acceptability** | Certificates and many security resources are generated declaratively from the same custom resources used for deployment. Secure client mechanisms are exposed through typed API fields.                                           | E-01, E-02.             | The large configuration surface can still lead to insecure choices. Clear documentation and examples are part of the control.                                                                                                                                                                                                          |
| **Defense in Depth**            | Identity, TLS, Kafka authorization, Kubernetes RBAC, NetworkPolicy, pod security, signed releases, scanning, and vulnerability response operate at different layers.                                                              | E-01 through E-15.      | No individual layer is sufficient. Several controls depend on user or platform configuration.                                                                                                                                                                                                                                          |

## 11. Common Implementation Weakness Countermeasures

The project uses relevant entries from the CWE Top 25 and related CWE classes as a checklist. 
Entries are selected based on Strimzi's Java/Kubernetes/operator architecture.

| CWE         | Weakness                                                 | Countermeasure argument                                                                                                                                                                                                         | Evidence and limitations                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
|-------------|----------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **CWE-20**  | Improper Input Validation                                | CRD schemas validate structure and generated model types constrain input shape. The operator performs semantic validation during reconciliation.                                                                                | E-01, E-02. Semantic failures may occur after the API server stores the resource. Admission policy is needed for organization-specific constraints.                                                                                                                                                                                                                                                                                                                                                                                                     |
| **CWE-287** | Improper Authentication                                  | Kubernetes authenticates API callers. Kafka listeners support mTLS, SCRAM-SHA-512, and custom authentication; OAuth 2.0 is provided through `type: custom`. Internal Kafka identities use managed certificates in secure modes. | E-01, E-02. Authentication of component REST API callers must be considered separately.                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| **CWE-306** | Missing Authentication for Critical Function             | Critical Kubernetes mutations require authenticated Kubernetes API access. Kafka authentication can be enabled on listeners. Security guidance identifies REST APIs that must not be exposed without controls.                  | E-01, E-04. Prometheus metrics, JMX, and Entity Operator healthcheck endpoints are served over plain HTTP with no authentication, and the Kafka Connect REST API has no HTTP-level authentication. Of the remaining interfaces, the Kafka Agent authenticates callers in the `mtls` and `service-account` internal-security modes, Cruise Control's REST API uses HTTP Basic authentication by default, and JMX supports password authentication when configured. The unauthenticated interfaces depend on network controls rather than authentication. |
| **CWE-862** | Missing Authorization                                    | Kubernetes RBAC controls custom resources and managed resource access. Kafka authorization can enforce ACLs and other supported broker-authorizer policies.                                                                     | E-01, E-02, E-03. Kafka authorization is optional and cluster-scoped, not a per-listener guarantee.                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| **CWE-863** | Incorrect Authorization                                  | Roles are separated by function, namespace watch scope is configurable, and authorization defects are tracked through advisories and regression fixes.                                                                          | E-03, E-09. The operator delegation model requires careful review and has had historical cross-namespace and excessive-Secret-access defects — CVE-2025-66623 and CVE-2026-55226 (Secret access beyond need) and CVE-2026-55225 (cross-namespace privilege escalation through `Kafka.spec.entityOperator`). The full advisory list, including CVE-2026-27133 and CVE-2026-27134, is in the [Security Self-Assessment](SECURITY-SELF-ASSESSMENT.md#known-issues-over-time).                                                                              |
| **CWE-269** | Improper Privilege Management                            | Dedicated ServiceAccounts, separated roles, non-root images, and a restricted security context on the operators' own containers reduce privilege. A Restricted pod security provider is available for operands.                 | E-01, E-03, E-10. The operand default is the Baseline provider, so operand containers are not restricted unless the deployment opts in. Builds and some Kubernetes features require broader capabilities; templates can override generated security contexts.                                                                                                                                                                                                                                                                                           |
| **CWE-200** | Exposure of Sensitive Information                        | Credentials are generated dynamically and stored in Kubernetes Secrets; Kafka connections can use TLS; network exposure can be restricted.                                                                                      | E-01, E-02. Secret encryption at rest and protection from authorized namespace readers are Kubernetes responsibilities. Data at rest on Kafka volumes is outside scope.                                                                                                                                                                                                                                                                                                                                                                                 |
| **CWE-798** | Use of Hard-Coded Credentials                            | Cluster, broker, operator, and managed user credentials are generated or supplied through referenced Secrets rather than embedded in source code or default images.                                                             | E-01, E-02. User-supplied external systems and plugins may contain their own credentials.                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **CWE-400** | Uncontrolled Resource Consumption                        | Kubernetes resource requests/limits, quotas, Kafka quotas, reconciliation controls, and scoped watch configuration provide layers of resource control.                                                                          | E-01, E-02. Strimzi does not implement a universal per-tenant API rate limiter, and valid configurations can still be operationally expensive.                                                                                                                                                                                                                                                                                                                                                                                                          |
| **CWE-502** | Deserialization of Untrusted Data                        | Kubernetes resources are deserialized through generated models and maintained serialization libraries rather than arbitrary Java object deserialization.                                                                        | E-02, E-12. Parser and dependency vulnerabilities remain possible and are addressed through updates and scanning.                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| **CWE-829** | Inclusion of Functionality from Untrusted Control Sphere | Kafka Connect plugin installation is explicit and can use trusted artifacts, checksums, controlled registries, and admission policy. Third-party plugins are documented as outside Strimzi's security guarantee.                | E-01. Plugin behaviour is not sandboxed by Strimzi and remains a significant residual risk.                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| **CWE-494** | Download of Code Without Integrity Check                 | Published Strimzi images and SBOMs are signed and can be verified. Connect build artifacts should be pinned or checksum-verified where supported.                                                                               | E-06, E-14. Verification must be performed or enforced by the consumer; the existence of a signature alone is not enforcement.                                                                                                                                                                                                                                                                                                                                                                                                                          |

### Memory-safety weaknesses

Most Strimzi operator source code is Java, which prevents many direct buffer-overflow and use-after-free errors in project code. 
This does not make memory-safety vulnerabilities irrelevant to the deployed system: the JVM, operating-system packages, native libraries, Apache Kafka dependencies, and third-party components remain part of the runtime supply chain. 
Dependency and container scanning are therefore used as compensating detection controls rather than treating all memory-safety CWEs as categorically impossible.

## 12. Evidence Index

Release-specific evidence uses the `1.4.0` tag and versioned 1.4.0 documentation.
Project-wide policies, public advisories, and upstream references are maintained separately.

| ID       | Evidence |
|----------|----------|
| **E-01** | [Deploying and Managing Strimzi 1.4.0](https://strimzi.io/docs/operators/1.4.0/deploying) |
| **E-02** | [Custom Resource API/configuration reference](https://strimzi.io/docs/operators/1.4.0/configuring.html) |
| **E-03** | [Cluster Operator installation and RBAC manifests](https://github.com/strimzi/strimzi-kafka-operator/tree/1.4.0/install/cluster-operator) |
| **E-04** | [Guidance for limiting Kafka Connect API access](https://strimzi.io/docs/operators/1.4.0/deploying#con-securing-kafka-connect-api-str) |
| **E-05** | [Listener NetworkPolicy guidance](https://strimzi.io/docs/operators/1.4.0/deploying#proc-restricting-access-to-listeners-using-network-policies-str) |
| **E-06** | [Image signature and SBOM verification](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/README.md#container-signatures) |
| **E-07** | [GitHub Actions workflows](https://github.com/strimzi/strimzi-kafka-operator/tree/1.4.0/.github/workflows) |
| **E-08** | [Strimzi security policy](https://github.com/strimzi/.github/blob/main/SECURITY.md) |
| **E-09** | [Kafka Operator advisories](https://github.com/strimzi/strimzi-kafka-operator/security/advisories) and [Kafka Bridge advisories](https://github.com/strimzi/strimzi-kafka-bridge/security/advisories) |
| **E-10** | [Pod security provider documentation](https://strimzi.io/docs/operators/1.4.0/deploying#con-config-security-providers-str) |
| **E-11** | [Kubernetes RBAC good practices](https://kubernetes.io/docs/concepts/security/rbac-good-practices/) |
| **E-12** | [Strimzi source and generated models](https://github.com/strimzi/strimzi-kafka-operator/tree/1.4.0) |
| **E-13** | [Contributor guide](https://github.com/strimzi/.github/blob/main/CONTRIBUTING.md) and [developer guide](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/development-docs/DEV_GUIDE.md) |
| **E-14** | [Strimzi 1.4.0 release, including published provenance and SBOM assets](https://github.com/strimzi/strimzi-kafka-operator/releases/tag/1.4.0) |
| **E-15** | [CVE container rebuild workflow](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/.github/workflows/cve-rebuild.yml) |
| **E-16** | [Strimzi proposals repository](https://github.com/strimzi/proposals) |
| **E-17** | [Internal cluster encryption and authentication (SIP-150)](https://strimzi.io/docs/operators/1.4.0/deploying#assembly-internal-cluster-security-str) |
| **E-18** | [cert-manager certificate issuance (SIP-100)](https://strimzi.io/docs/operators/1.4.0/deploying#security-using-cert-manager-str) |
| **E-19** | Analysis, scanning, and release workflows: [CodeQL](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/.github/workflows/codeql-analysis.yml), [Snyk](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/.github/workflows/snyk.yml), [FOSSA](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/.github/workflows/fossa.yml), [Scorecard](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/.github/workflows/scorecards.yml), [OSPS Baseline](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/.github/workflows/osps-baseline.yml), and [release](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/.github/workflows/release.yml) |
| **E-20** | [Strimzi 1.4.0 changelog at the release tag](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/CHANGELOG.md) |
| **E-21** | [Certificate key sizing and renewal](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/security/con-certificate-renewal.adoc) |
| **E-22** | Internal listener allowlists and deployed-component grants: [broker configuration tests](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/cluster-operator/src/test/java/io/strimzi/operator/cluster/model/KafkaBrokerConfigurationBuilderTest.java) and [Kafka Agent token validation tests](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/kafka-agent/src/test/java/io/strimzi/kafka/agent/ServiceAccountAuthenticationHandlerTest.java) |
| **E-23** | Extra Metrics [documentation](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/configuring/con-extra-metrics.adoc) and [model tests](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/cluster-operator/src/test/java/io/strimzi/operator/cluster/model/ExtraMetricsTest.java) |
| **E-24** | [Helm RBAC tests](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/packaging/helm-charts/helm3/strimzi-kafka-operator/tests/operator_rbac_test.yaml) |
| **E-25** | Access Operator [installation manifests](https://github.com/strimzi/strimzi-kafka-operator/tree/1.4.0/install/access-operator) and [credential-binding procedure](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/deploying/proc-using-access-operator.adoc) |
| **E-26** | 1.4.0 fixes: Operator [GHSA-mh47-7843-39r6](https://github.com/strimzi/strimzi-kafka-operator/security/advisories/GHSA-mh47-7843-39r6) and [GHSA-97gx-2h3j-xxp4](https://github.com/strimzi/strimzi-kafka-operator/security/advisories/GHSA-97gx-2h3j-xxp4); bundled Bridge 1.3.0 [GHSA-g27x-chq5-27gf](https://github.com/strimzi/strimzi-kafka-bridge/security/advisories/GHSA-g27x-chq5-27gf) and [GHSA-p9pv-x3wv-xj3r](https://github.com/strimzi/strimzi-kafka-bridge/security/advisories/GHSA-p9pv-x3wv-xj3r) |

## 13. Residual Risks

The project accepts or shares responsibility for the following residual risks:

1. **Cluster Operator compromise:** The operator necessarily has powerful reconciliation and delegation authority. Compromise can have broad impact within its configured Kubernetes authority.
2. **Kubernetes platform compromise:** A cluster administrator or compromised control plane can replace Strimzi images, Secrets, RBAC, policies, and custom resources.
3. **Insecure user configuration:** Strimzi intentionally supports plaintext listeners, custom images, custom plugins, template overrides, and other flexible configurations that can weaken security. In particular, write access to any Strimzi custom resource confers read access to all Secrets in the namespace and code execution under the operand ServiceAccounts.
4. **Kafka Connect REST and plugins:** Kafka Connect exposes a powerful administrative API and loads third-party code into its runtime. These require strong network isolation and artifact trust. No NetworkPolicy is generated for Connect at all when the Connector Operator is disabled.
5. **Kafka Connect and MirrorMaker 2 worker traffic:** Worker-to-worker coordination traffic and the internal Connect REST API are outside the scope of configurable internal cluster security and are neither encrypted nor authenticated by Strimzi. Network controls are the only boundary.
6. **Automatic super-user grants:** When Kafka authorization and internal authentication are enabled, Strimzi grants Kafka super-user status to the Cluster Operator, Kafka nodes, and deployed optional internal components that need Kafka access, including Extra Metrics and Kafka Exporter. These identities bypass ACLs; grants cannot be narrowed to individual Kafka operations.
7. **Unauthenticated observability endpoints:** Prometheus metrics (including Extra Metrics) and Entity Operator healthchecks are unauthenticated, and their generated NetworkPolicies do not restrict peers. JMX is also unrestricted by those policies, but supports optional password authentication.
8. **Credential exposure within Kubernetes:** Kubernetes Secrets can be read by any identity granted access, and storage encryption is not enabled by Strimzi.
9. **Kafka data at rest:** Persistent Kafka data is not encrypted by Strimzi.
10. **Direct Kafka administration:** Changes made directly through Kafka APIs may bypass Kubernetes desired-state and audit mechanisms.
11. **Denial of service:** Broadly authorized users and compromised clients can create high operational load even when requests are syntactically valid.
12. **External dependencies:** Apache Kafka, JVM, base images, Cruise Control, Sova, Kafka Exporter, Bridge, plugins, and other dependencies may contain vulnerabilities requiring upstream remediation.
13. **Custom extensions:** Custom security providers and authentication/authorization implementations are trusted code outside the default control set. Gatekeeper plugins extend this to the operator process itself, and in 1.3.0 that interface ships without user documentation; mutating plugins also change the effective configuration without leaving a record in the Kubernetes audit log.
14. **Early Access features:** Configurable internal cluster security (SIP-150) and cert-manager integration (SIP-100) remain Early Access in 1.4.0. Automatic rebalancing on Cruise Control goal violations is also Early Access and is not recommended for production use.
15. **Verification enforcement:** Signed images and SBOMs only provide protection when consumers verify or enforce them.
16. **Optional Access Operator:** Its shipped RBAC gives it cluster-wide Secret access. A compromise can affect Secrets beyond those referenced by `KafkaAccess`; protect the operator, its custom resources, and the resulting binding Secrets (TB-12).

These residual risks do not invalidate the top-level claim when the assumptions and recommended controls are satisfied, but they define the limit of that claim.

## 14. Maintenance of the Assurance Case

This document should be reviewed:

- for every Strimzi minor release;
- whenever a security-relevant proposal is implemented or a default changes;
- after publication of a Strimzi security advisory;
- after material RBAC, certificate-management, listener, build, or release-workflow changes;
- before submitting or renewing the OpenSSF Best Practices Silver badge evidence.

Each review should:

1. update the assessed release and source commit;
2. re-pin every evidence link to the new release tag and versioned documentation, and verify that each one resolves;
3. confirm that security requirements still match documented behaviour, and that the metadata, feature status, and advisory list agree with the [Security Self-Assessment](SECURITY-SELF-ASSESSMENT.md) for the same release;
4. add new trust boundaries and threats introduced by new components, and re-check the maturity of features previously recorded as Early Access;
5. map new advisories to failed or improved controls, and link the regression tests that cover them;
6. reassess residual risk and shared-responsibility assumptions.

## 15. Conclusion

Strimzi's security case is based on layered controls rather than a single security mechanism.
Kubernetes RBAC and workload isolation protect the control plane; certificates, TLS, authentication, and Kafka authorization protect communication and identity; validation and reconciliation constrain desired state; signed images, SBOMs, automated analysis, review, and vulnerability response protect the development and release lifecycle.

The assurance is conditional.
Strimzi is a highly configurable Kubernetes operator, and several essential controls are provided or enforced by the Kubernetes platform or selected by the user.
The project therefore considers its security requirements adequately met only for supported, patched deployments that satisfy the assumptions and responsibilities stated in this document.
