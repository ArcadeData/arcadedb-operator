# ArcadeDB Operator

A Kubernetes operator for [ArcadeDB](https://arcadedb.com). It runs Raft-replicated ArcadeDB clusters described by an
`ArcadeDBCluster` custom resource (`arcadedb.com/v1alpha1`) and carries out their day-2 operations - scaling,
upgrades, surviving voluntary disruption - by watching the Raft state of the members, so none of it depends on a
person following a runbook.

Status: phase 1 (MVP). The design and its boundaries are in
[`docs/superpowers/specs/2026-12-18-operator-mvp-design.md`](docs/superpowers/specs/2026-12-18-operator-mvp-design.md).

## What it does

For each `ArcadeDBCluster` the operator:

- creates a StatefulSet (one pod per member, HA always on, `OnDelete` update strategy so the operator alone decides
  when a pod restarts), a headless Service (`<name>-headless`), a client Service (`<name>`, HTTP port 2480) and a
  PodDisruptionBudget (`maxUnavailable: 1`), all owned by the cluster;
- spreads members over zones and hosts when there are 3 or more;
- reads `GET /api/v1/cluster` from every member and reports leader, members, lag, versions and conditions in
  `status`;
- **scales up** by adding members without restarting the existing ones;
- **scales down** one member at a time, highest ordinal first: it moves the leadership off the member, removes it
  from the Raft group through the leader, waits until the leader confirms it is gone, then shrinks the StatefulSet
  and handles its volumes. It refuses to go below a majority of the current members unless forced;
- **upgrades** (any change of the pod template, e.g. `version` or `image`) one pod at a time: followers first,
  highest ordinal first, each one waited for until it is Ready, caught up with the leader and reporting its
  capabilities; then it transfers the leadership to an upgraded follower and restarts the old leader last - one
  leader change per upgrade. Before every restart it checks that the cluster is Available and that the other Ready
  members are a majority;
- emits Kubernetes Events for every membership change, leadership transfer and upgrade step, and Prometheus metrics
  (`arcadedb_operator_actions_total`, `arcadedb_operator_reconcile_errors_total`,
  `arcadedb_operator_upgrade_step_seconds`).

It never execs into pods, never restarts a member to change the peer list, and never acts without a healthy
majority of the old and the new configuration.

Minimum ArcadeDB version: **26.12.1**.

## Install

The chart is in [`charts/arcadedb-operator`](charts/arcadedb-operator). The operator image is
`arcadedata/arcadedb-operator`, tagged with the chart's `appVersion`.

### Cluster-wide (default)

Watches every namespace, with a ClusterRole:

```sh
helm install arcadedb-operator ./charts/arcadedb-operator -n arcadedb-operator --create-namespace
```

### Namespace-scoped

Watches one namespace, with a namespaced Role and RoleBinding and no cluster-scoped object besides the CRD:

```sh
helm install arcadedb-operator ./charts/arcadedb-operator -n team-a --set watchNamespace=team-a
```

In this mode the metrics endpoint is plain, unauthenticated HTTP (the authenticated filter needs a ClusterRole):
restrict it with a NetworkPolicy. See `values.yaml` for every option.

### CRDs

- The CRD is cluster-scoped. Installing it needs cluster-admin **once**. A team without that right asks an admin to
  apply it, then installs the chart with `--skip-crds`:

  ```sh
  kubectl apply --server-side -f charts/arcadedb-operator/crds/   # admin, once
  helm install arcadedb-operator ./charts/arcadedb-operator -n team-a --set watchNamespace=team-a --skip-crds
  ```

- `helm upgrade` **does not update** the CRDs in `crds/` (Helm installs them only on first install). Apply them by hand
  before upgrading the chart:

  ```sh
  kubectl apply --server-side -f charts/arcadedb-operator/crds/
  helm upgrade arcadedb-operator ./charts/arcadedb-operator -n arcadedb-operator
  ```

## Create a cluster

The root password comes from a Secret, under the key `rootPassword`:

```sh
kubectl create secret generic arcadedb-root --from-literal=rootPassword='<choose-one>'
```

```yaml
apiVersion: arcadedb.com/v1alpha1
kind: ArcadeDBCluster
metadata:
  name: demo
spec:
  version: "26.12.1"
  replicas: 3
  credentialsSecret: arcadedb-root
  storage:
    size: 20Gi
  resources:
    requests: {cpu: "1", memory: 2Gi}
    limits: {memory: 2Gi}
```

Clients connect to `http://demo.<namespace>.svc:2480`. Watch it with `kubectl get arcadedbcluster demo` (phase,
leader, replicas) and `kubectl describe arcadedbcluster demo` (conditions, members, events).

## Spec reference

| Field | Default | Description |
|---|---|---|
| `version` | - | ArcadeDB release; the image is `arcadedata/arcadedb:<version>`. One of `version` or `image` is required. |
| `image` | - | Full container image; takes precedence over `version`. |
| `replicas` | required, >= 1 | Number of members. Changing it scales the cluster (see below). |
| `credentialsSecret` | required | Secret holding the root password under the key `rootPassword`. The operator logs in as `root` with it; the pods read it from a file. |
| `resources` | none | Compute resources of each ArcadeDB container. |
| `storage.size` | `10Gi` | Size of each member's database volume (also holds the Raft log). **Immutable.** |
| `storage.storageClassName` | cluster default | Storage class of the volumes. **Immutable.** |
| `storage.backupsSize` | unset | Size of a separate backups volume per member; without it backups go to the data volume. **Immutable.** |
| `ha.clusterName` | the resource name | Raft cluster name. **Immutable.** |
| `ha.extraArgs` | `[]` | Extra arguments appended to the ArcadeDB server command line. A change restarts the members (an upgrade). |
| `tls` | - | Reserved. **Rejected in phase 1**: TLS arrives in a later phase. |
| `topology.zoneSpread` | on when `replicas >= 3` (counted at creation) | Spread members over `topology.kubernetes.io/zone` and hosts. |
| `podDisruptionBudget.enabled` | `true` | Create the PodDisruptionBudget. Disabling it deletes it. |
| `podDisruptionBudget.maxUnavailable` | `1` | Members that may be voluntarily disrupted at once (>= 1). |
| `upgradePolicy.pauseOnFailure` | `true` | Pause the upgrade when a step times out (see annotations). `false` moves on and keeps the cluster Degraded. |
| `upgradePolicy.maxLag` | `0` | Largest replication lag, in log entries, a restarted member may have before the next step. |
| `upgradePolicy.stepTimeout` | `10m` | Bound of one upgrade step, and of an unconfirmed peer removal during a scale-down. |
| `upgradePolicy.preUpgradeBackup` | `false` | Reserved. **Rejected in phase 1** (backups arrive in phase 2). |
| `pvcRetention` | `Retain` | What happens to the volumes. `Retain`: kept when the cluster is deleted and when a member is scaled away; a later scale-up reuses them. `Delete`: deleted with the cluster (the StatefulSet's `persistentVolumeClaimRetentionPolicy.whenDeleted`), and the volumes of a scaled-away member are deleted by the operator once the member is out of the Raft group and its pod is gone. |

### Immutable fields

`storage.*` and `ha.clusterName` cannot change after creation; the API server rejects the update. The volume claim
templates of a StatefulSet are immutable, and the members of a running Raft group keep its name. To change them,
create a new cluster and move the data.

The initial peer list is fixed at creation too (`status.initialPeers`): scaling never changes the pod template, so it
never restarts existing members.

## Scaling

Change `spec.replicas`.

- **Up**: the StatefulSet grows; the new members join the Raft group on their own. `Progressing` is `True`
  (`ScalingUp`) until they are Ready.
- **Down**: one member at a time, highest ordinal first, each through the steps recorded in `status.scaleDown` (so an
  operator restart resumes where it stopped): `TransferLeader` (only if it leads) -> `RemovePeer` (through the leader,
  only while the cluster is Available and the remaining Ready members are a majority of the new configuration; the
  leader must confirm the peer is gone, otherwise the removal is asked again and after `stepTimeout` the cluster is
  Degraded `PeerStillPresent`) -> `ShrinkStatefulSet` -> `HandlePVC`.
- Going **below a majority** of the current members (for example 5 -> 2) is refused (Degraded `BelowMajority`) unless
  the cluster carries `arcadedb.com/force-scale-down: "true"`.
- A replica change during an upgrade waits until the upgrade completes (`ScaleDeferred`), and an upgrade waits for a
  running scale-down.

## Upgrading

Change `version` or `image` (or anything else in the pod template: `resources`, `ha.extraArgs`, ...). The upgrade
state lives in `status.upgrade`. Each step must finish within `upgradePolicy.stepTimeout`.

- **3 or more members**: followers one at a time, then a leadership transfer, then the old leader. No restart happens
  unless the cluster is Available and the Ready members other than the restarting one are a majority.
- **1 member**: the single pod restarts directly, with no transfer. The cluster is unavailable during the restart (the
  `UpgradePod` event says so).
- **2 members**: an upgrade without downtime needs at least 3 members, so the operator waits with `Upgrading` reason
  `NeedsThreeMembers`. Set `arcadedb.com/allow-disruptive-upgrade: "true"` to restart one member at a time with a
  write outage: the follower first, then the leader after a leadership transfer; only the majority check is skipped.

## Annotations

All are set on the `ArcadeDBCluster` with the value `"true"`, and all are one-shot: the operator removes them once
used, after the status that used them is stored.

| Annotation | Effect | Removed |
|---|---|---|
| `arcadedb.com/force-scale-down` | Lets a scale-down go below a majority of the current members. Members are still removed one at a time, each through the leader. | When the forced scale-down finishes. |
| `arcadedb.com/resume-upgrade` | Resumes an upgrade paused by a step timeout; the timed-out step gets a fresh `stepTimeout`. Set while nothing is paused it is left alone and **pre-arms** the next pause: the next step timeout resumes at once instead of pausing. | When it resumes a step. |
| `arcadedb.com/allow-disruptive-upgrade` | Lets a two-member cluster upgrade with a write outage (see Upgrading). Ignored with 3 or more members. | When the upgrade completes. |

```sh
kubectl annotate arcadedbcluster demo arcadedb.com/resume-upgrade=true
```

## Status

`kubectl get arcadedbcluster` shows the phase, the leader and the replicas. `status` also carries `members` (per pod:
peer id, leader id, version, capabilities, applied index, lag, ready), `observedGeneration`, `initialPeers`,
`scaleDown` and `upgrade`.

Phases:

| Phase | Meaning |
|---|---|
| `Pending` | No member exists yet. |
| `Running` | A leader is known and a majority of the members are Ready. |
| `QuorumLost` | No agreed leader, or fewer than a majority Ready. |
| `Unknown` | The operator could not ask any member because of its own access (Secret missing, password rejected). |

Conditions:

| Condition | True when | Reasons |
|---|---|---|
| `Available` | A leader is known and a majority is Ready. `Unknown` when no member could be observed. | `LeaderElected`, `NoLeader`, `MajorityUnreachable`, `NoMembers`, `CannotObserve` |
| `QuorumLost` | The opposite of `Available` (detection only: phase 1 does not recover a lost quorum). | same as `Available` |
| `Progressing` | A scale is in progress. | `ScalingUp`, `ScalingDown`, `WaitingForLeader`, `WaitingForQuorum`, `ScaleDeferred`, `AsExpected` |
| `Upgrading` | An upgrade is in progress, paused or waiting. | `UpgradeStarted`, `UpgradingPod`, `TransferringLeader`, `WaitingForQuorum`, `WaitingForScaleDown`, `NeedsThreeMembers`, `Paused`, `AsExpected` |
| `Degraded` | Something needs attention; a Warning Event names it. | `CredentialsMissing`, `Unauthorized`, `BelowMajority`, `PeerUnresolved`, `PeerStillPresent`, `UpgradePaused`, `UpgradeStepTimedOut`, `AsExpected` |

## Known limits (phase 1)

- **No TLS.** `spec.tls` is rejected. The operator talks to the members over **plain HTTP** inside the cluster, with
  the root password in a basic-auth header; restrict pod traffic with NetworkPolicies.
- **No cluster token.** No `arcadedb.ha.clusterToken` is configured, so the server derives the token the members use
  to authenticate each other from the cluster name and the root password: choose a strong root password, and know
  that the token cannot be rotated on its own.
- **Editing the credentials Secret does not change the root password.** The members read it only on their first start;
  after that the password is kept with the other users on the data volume. Change it in ArcadeDB first, then put the
  same value in the Secret: in between, the operator cannot log in and reports `Unauthorized`. The members also derive
  their shared token from that Secret, so they all have to be restarted on the new value, which is an outage.
- **Users, groups and API tokens** are on each member's data volume (`config/`), so they survive restarts, but no
  ArcadeDB database backup contains them.
- **1 and 2 members** cannot upgrade without downtime (see Upgrading).
- **`pauseOnFailure: false`** moves past a timed-out step, but the upgrade completes only once every member runs the
  new revision and the cluster is Available: a timed-out pod that never comes back keeps the upgrade, and the
  `Degraded` condition (`UpgradeStepTimedOut`), open until it recovers or is fixed by hand.
- **Foreign edits of the StatefulSet are reverted.** The operator owns the pod template and rewrites it on every
  reconcile, so `kubectl rollout restart` (which only adds an annotation to the template) or a hand-edited template is
  undone, and with the `OnDelete` strategy nothing restarts. To restart a member, delete its pod (one at a time, and
  never the leader without moving the leadership first).
- **Volumes on delete**: with the default `pvcRetention: Retain`, deleting the cluster keeps every volume. Delete the
  `data-<name>-<n>` (and `backups-<name>-<n>`) claims by hand, or set `pvcRetention: Delete` first.
- No backup and restore (phase 2), no node replacement, quorum-loss recovery, rollback (phase 3), no OLM (phase 4).

## Build and test

Requires Go 1.26 or later.

```sh
make build                 # build the manager binary
make test                  # unit and envtest tests (downloads the envtest binaries on first run)
make lint                  # golangci-lint
make manifests generate    # regenerate the CRD, RBAC and deepcopy code after editing api/ or the markers
hack/sync-chart-crds.sh    # copy the CRD and RBAC rules into the chart
helm unittest charts/arcadedb-operator
make test-e2e              # end-to-end on a local kind cluster (its own kubeconfig; deleted afterwards)
```

## License

Apache License 2.0, see [LICENSE](LICENSE).
