# ArcadeDB Kubernetes operator - phase 1 (MVP) design

Source of truth for scope and behaviour: ArcadeData/arcadedb-operator#1 (moved from ArcadeData/arcadedb#15627).
This document records the decisions taken on top of it and the boundary of phase 1.

## Intent

Day-2 operations of an ArcadeDB HA cluster on Kubernetes (upgrade, scale, survive disruption) must not depend on a
person following a runbook, and must apply the same policy to many clusters (SaaS "cells"). Helm renders manifests once
and cannot react to Raft state; the operator does.

## Goals (phase 1)

- `ArcadeDBCluster` CRD (`arcadedb.com/v1alpha1`) with the spec and status of issue #1.
- Status from `GET /api/v1/cluster`: phase, leader, per-member peerId / version / capabilities / appliedIndex / lag /
  ready, conditions `Available`, `Progressing`, `Upgrading`, `Degraded`, `QuorumLost` (detect only), observedGeneration.
- Generated PodDisruptionBudget (`maxUnavailable: 1`) and zone spread (on for `replicas >= 3`).
- Scaling with membership: scale up without restarting existing pods; scale down moves leadership off, removes the
  peer, then shrinks the StatefulSet; refuses to go below a majority without a force annotation.
- Ordered, leader-aware upgrade: followers one at a time via StatefulSet `RollingUpdate.partition`, wait Ready + caught
  up + capabilities, transfer leadership to an upgraded follower, upgrade the old leader last. One leader change.
  Pause and set `Degraded` on any failure.
- Kubernetes Events for every membership change, leadership transfer and upgrade step; operator metrics.
- The operator's own Helm chart (CRDs, Deployment, RBAC), with a namespace-scoped install option.

## Non-goals (phase 1)

- Backup / restore CRDs (phase 2). The `upgradePolicy.preUpgradeBackup` field exists in the API but is rejected by
  the webhook / validation until phase 2 (it needs ArcadeData/arcadedb#15629 to get the archive out).
- Node replacement, quorum-loss recovery, upgrade finalize / rollback (phase 3).
- OLM / OperatorHub (phase 4). A per-tenant database CRD (never in v1).

## Anti-goals

- Never exec into pods; talk to ArcadeDB only over its HTTP API.
- Never force anything when the majority is at risk.
- Never restart existing members to change the peer list.

## Constraints

- Minimum ArcadeDB server: 26.12.1 (the contract the pinned client is generated from). During an upgrade members run
  mixed versions: what the operator calls on a member is decided by that member's advertised capabilities, not by the
  client version.
- Apache-2.0 compatible dependencies only.
- Least-privilege RBAC: StatefulSets, Pods, PVCs, PDBs, Services, Secrets (read), Events, Leases, its CRDs.

## Approaches considered

1. **In the main repo** (Java Operator SDK, reuse server classes): ties operator releases to DB releases and adds a
   kind e2e lane to the heaviest build. Rejected.
2. **In arcadedb-helm**: a shell + helm-unittest repo; CRDs would sit away from the code that generates them. Rejected.
3. **Dedicated repo, Go + Kubebuilder (controller-runtime), ArcadeDB calls through the generated Go client of
   ArcadeData/arcadedb-drivers** - chosen: independent release cadence and support matrix, standard operator layout
   for OLM later, and the client is kept in step with the server's OpenAPI contract by the drivers repo's drift gate.

## Decisions taken

- Repo `ArcadeData/arcadedb-operator`, Apache-2.0, public.
- Go, Kubebuilder layout, controller-runtime.
- `github.com/ArcadeData/arcadedb-drivers/go/arcadedb` v0.5.0, the generated `ClientWithResponses`, behind a small
  `ArcadeClient` interface owned by the operator so controllers are tested against a fake.
- Pod membership reuses the server's own k8s join (`arcadedb.ha.k8s=true`, `arcadedb.ha.serverList` fixed to the
  initial replicas, as arcadedb-helm#81 does), so the peer list never depends on `spec.replicas`.

## Left to the builder

- Exact CRD field names beyond issue #1, status update cadence (requeue intervals), metric names.
- Whether the "caught up" threshold is lag-based, appliedIndex-vs-leaderCommit based, or both (default: both,
  `upgradePolicy.maxLag`).
