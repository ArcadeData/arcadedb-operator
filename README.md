# ArcadeDB Operator

A Kubernetes operator for [ArcadeDB](https://arcadedb.com). It runs Raft-replicated ArcadeDB clusters described by an
`ArcadeDBCluster` custom resource (`arcadedb.com/v1alpha1`) and carries out their day-2 operations - scaling,
upgrades, backups, restores, surviving voluntary disruption - by watching the Raft state of the members, so none of it
depends on a person following a runbook.

Status: phase 2 (backup and restore), and node replacement of phase 3. The designs and their boundaries are in
[the phase 1 design](docs/superpowers/specs/2026-12-18-operator-mvp-design.md),
[the phase 2 design](docs/superpowers/specs/2026-12-19-backup-restore-design.md) and
[the node replacement design](docs/superpowers/specs/2026-12-24-node-replacement-design.md).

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
- **backs up** every database to S3 or an S3-compatible store, on demand, on a schedule and before an upgrade, and
  **restores** from there, also into a new cluster (see [Backup and restore](#backup-and-restore));
- **replaces a member whose node is gone**, together with the volume on it, when you turn that on (see
  [Node replacement](#node-replacement));
- encrypts HTTPS and the Raft replication with certificates from a Secret or cert-manager, renews them without
  stopping the cluster, and gives the cluster a token of its own (see [TLS and cluster token](#tls-and-cluster-token));
- lets Prometheus collect the metrics of every member, with a `ServiceMonitor` that follows the cluster (see
  [Monitoring](#monitoring));
- emits Kubernetes Events for every membership change, leadership transfer, upgrade step and backup, and Prometheus
  metrics (`arcadedb_operator_actions_total`, `arcadedb_operator_reconcile_errors_total`,
  `arcadedb_operator_upgrade_step_seconds`, and four for [scheduled backups](#metrics-and-alerts)).

It never execs into pods, never restarts a member to change the peer list, and never acts without a healthy
majority of the old and the new configuration.

### Supported versions

| Operator | Clusters and restores | Backups and [encrypted replication](#tls-and-cluster-token) | Tested with |
|---|---|---|---|
| 0.1 | ArcadeDB 26.12.1 or later | ArcadeDB 27.1.1 or later | 26.12.1, 27.1.1-SNAPSHOT |

## Install

Each [release](https://github.com/ArcadeData/arcadedb-operator/releases) has a chart,
`oci://ghcr.io/arcadedata/charts/arcadedb-operator`, and an image with the same version, `arcadedata/arcadedb-operator`, for amd64
and arm64. In the commands below put the version of a release, without the `v`, for `<version>`. As long as there is no release,
install a [snapshot](#snapshots). The source of the chart is in [`charts/arcadedb-operator`](charts/arcadedb-operator).

### Cluster-wide (default)

Watches every namespace, with a ClusterRole:

```sh
helm install arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
  -n arcadedb-operator --create-namespace
```

### Namespace-scoped

Watches one namespace, with a namespaced Role and RoleBinding and no cluster-scoped object besides the CRDs:

```sh
helm install arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
  -n team-a --set watchNamespace=team-a
```

There is one exception: [node replacement](#node-replacement) reads nodes and PersistentVolumes, which are cluster-scoped, so
the Role cannot grant that. The value `nodeReplacement.clusterRole: true` adds a ClusterRole for just these two and its
binding, and installing it takes the right to create them. To set it on an install that exists:

```sh
helm upgrade arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
  -n team-a --reset-then-reuse-values \
  --set nodeReplacement.clusterRole=true
```

Without `--reset-then-reuse-values` (Helm 3.14 or later), `--set` puts every other value that you have set back to its default,
such as `watchNamespace`. Without that ClusterRole no member is replaced, and a cluster that has the feature on and a member
without a node says `NodeLossUnknown`.

In this mode the metrics endpoint is plain, unauthenticated HTTP (the authenticated filter needs a ClusterRole):
restrict it with a NetworkPolicy. See `values.yaml` for every option.

### Snapshots

Before a release, and to test what is on `main`, use a snapshot image. Each push to `main` publishes one, for amd64 and arm64,
with three tags:

| Tag | Image |
| --- | --- |
| `main-<commit>`, with the first 7 characters of the commit | Of that commit; it never changes. Of several pushes in a row, only the last may have one, and a commit with `[skip ci]` in its message gets one only from the nightly run, if it is still the newest then. |
| `latest`, `<version>-SNAPSHOT` | Of the newest commit that was published. |

Install the chart from a checkout of the same commit, as the CRDs and the RBAC rules belong to it:

```sh
helm install arcadedb-operator ./charts/arcadedb-operator -n arcadedb-operator --create-namespace \
  --set image.tag="main-$(git rev-parse HEAD | cut -c1-7)"
```

To go to a newer one, take the CRDs from the checkout too. Those of a release can be older, and the API server then drops the
fields that they do not have, also from the status:

```sh
kubectl apply --server-side --force-conflicts -f charts/arcadedb-operator/crds/
helm upgrade arcadedb-operator ./charts/arcadedb-operator -n arcadedb-operator --reset-then-reuse-values \
  --set image.tag="main-$(git rev-parse HEAD | cut -c1-7)"
```

To go from a snapshot to a release, apply the [CRDs](#crds) of the release and clear the tag. Helm keeps the values of the install,
so an upgrade without this goes on running the snapshot:

```sh
helm upgrade arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
  -n arcadedb-operator --reset-then-reuse-values --set image.tag="" --set image.pullPolicy=IfNotPresent
```

Prefer this tag to the ones that move. The Jobs of backups and restores run the image of the operator too, so with `latest`
they can get a newer one than the operator that started them, and with `<version>-SNAPSHOT` an older one that a node still
has. With either, also set `image.pullPolicy=Always`, or a node keeps the operator image that it has. Snapshots are not for
production.

### CRDs

- The CRDs are cluster-scoped. Installing them needs cluster-admin **once**. A team without that right asks an admin to
  apply them, then installs the chart with `--skip-crds`:

  ```sh
  helm show crds oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
    | kubectl apply --server-side -f -   # admin, once
  helm install arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
    -n team-a --set watchNamespace=team-a --skip-crds
  ```

- `helm upgrade` **does not update** the CRDs in `crds/` (Helm installs them only on first install). Apply them by hand
  before upgrading the chart. `--force-conflicts` is needed because Helm owns the fields of the CRDs that it installed; without it
  the apply fails when a schema has changed:

  ```sh
  helm show crds oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
    | kubectl apply --server-side --force-conflicts -f -
  helm upgrade arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
    -n arcadedb-operator
  ```

  Backups and restores bring three new CRDs. An operator of this version does not start its work without them.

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
| `ha.extraArgs` | `[]` | Extra arguments appended to the ArcadeDB server command line, at most 256 of at most 4096 characters. A change restarts the members (an upgrade). With `tls` they may not set `arcadedb.ssl.*` or `arcadedb.ha.tls.*`, with `ha.clusterToken` no `arcadedb.ha.clusterToken*`, and with `monitoring.enabled` neither `arcadedb.serverMetrics` nor `arcadedb.serverMetrics.prometheus.*`. |
| `ha.clusterToken` | unset | Gives the cluster a token of its own. Unset: a new cluster gets a generated token, a cluster that predates tokens keeps the derived one. Set it, even as `{}`, and the operator generates one; `ha.clusterToken.secretName` names a Secret with the key `clusterToken` instead (see [TLS and cluster token](#tls-and-cluster-token)). |
| `tls.secretName` | - | A Secret you manage, with `tls.crt`, `tls.key` and `ca.crt`. Exactly one of `tls.secretName` and `tls.issuerRef`. |
| `tls.issuerRef` | - | A cert-manager issuer (`name`, `kind` default `Issuer`, `group` default `cert-manager.io`). The operator owns the `Certificate`. |
| `tls.extraDnsNames` | `[]` | Names added to the `Certificate`, for example the one of an Ingress. Only with `issuerRef`. |
| `tls.replication` | `true` | Encrypts the Raft replication between members. `false` encrypts HTTPS only. |
| `backup.destination` | - | Where backups of this cluster go when they name no destination, and where the backup before an upgrade goes (see [Backup and restore](#backup-and-restore)). Setting or changing it restarts no pod. |
| `topology.zoneSpread` | on when `replicas >= 3` (counted at creation) | Spread members over `topology.kubernetes.io/zone` and hosts. |
| `podDisruptionBudget.enabled` | `true` | Create the PodDisruptionBudget. Disabling it deletes it. |
| `podDisruptionBudget.maxUnavailable` | `1` | Members that may be voluntarily disrupted at once (>= 1). |
| `upgradePolicy.pauseOnFailure` | `true` | Pause the upgrade when a step times out (see annotations). `false` moves on and keeps the cluster Degraded. |
| `upgradePolicy.maxLag` | `0` | Largest replication lag, in log entries, a restarted member may have before the next step. |
| `upgradePolicy.stepTimeout` | `10m` | Bound of one upgrade step, of an unconfirmed peer removal during a scale-down, of a full restart, of each step of a [node replacement](#node-replacement), and of the wait for the start of the backup before an upgrade. At least `1m`. A cluster that has a shorter one from before keeps it until you change it, but before Kubernetes 1.30 raise it first: the API server then refuses every write to such a cluster once the new CRD is applied, also the status that the operator stores. |
| `upgradePolicy.preUpgradeBackup` | `false` | Back up every database before the image changes (see [Backup before an upgrade](#backup-before-an-upgrade)). Needs `backup.destination`. |
| `nodeReplacement.enabled` | `false` | Give a member whose volume was on a node that is gone an empty volume on another node (see [Node replacement](#node-replacement)). It deletes the volume claims of that member. |
| `nodeReplacement.gracePeriod` | `10m` | How long a member has to be lost before it is replaced. At least `1m`. |
| `monitoring.enabled` | `false` | Turn on `/prometheus` on every member and create a `ServiceMonitor` (see [Monitoring](#monitoring)). A change restarts the members (an upgrade). |
| `monitoring.credentialsSecret` | - | A Secret with the keys `username` and `password`, which Prometheus logs in with. Without it the endpoint needs no login. Setting or removing it restarts the members (an upgrade); another name does not. |
| `monitoring.labels` | `{}` | Labels added to the `ServiceMonitor`. They do not replace those of the operator. |
| `pvcRetention` | `Retain` | What happens to the volumes. `Retain`: kept when the cluster is deleted and when a member is scaled away; a later scale-up reuses them. `Delete`: deleted with the cluster (the StatefulSet's `persistentVolumeClaimRetentionPolicy.whenDeleted`), and the volumes of a scaled-away member are deleted by the operator once the member is out of the Raft group and its pod is gone. The exception to `Retain` is `nodeReplacement`, which deletes the claims of a member whose node is gone. To keep its disk, use a storage class with `reclaimPolicy: Retain`. |

### Immutable fields

`storage.*` and `ha.clusterName` cannot change after creation; the API server rejects the update. The volume claim
templates of a StatefulSet are immutable, and the members of a running Raft group keep its name. To change them,
create a new cluster and move the data.

The initial peer list is fixed at creation too (`status.initialPeers`): scaling never changes the pod template, so it
never restarts existing members.

## Scaling

Change `spec.replicas`.

- **Up**: the StatefulSet grows; the new members join the Raft group on their own. `Progressing` is `True`
  (`ScalingUp`) until they are Ready. It waits for a pod that an earlier scale-down removed and that is still being
  deleted, for example on a lost node, when that pod has a token of before in its arguments.
- **Down**: one member at a time, highest ordinal first, each through the steps recorded in `status.scaleDown` (so an
  operator restart resumes where it stopped): `TransferLeader` (only if it leads) -> `RemovePeer` (through the leader,
  only while the cluster is Available and the remaining Ready members that the leader lists are a majority of the new
  configuration; the leader must confirm the peer is gone, otherwise the removal is asked again and after `stepTimeout` the cluster is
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

An upgrade or a scale-down waits for a running backup or restore (`Upgrading` or `Progressing` has the reason
`WaitingForRun`), and a backup or restore waits for them. All of them wait for the [replacement of a member](#what-waits)
(`WaitingForNodeReplacement`).

When a new cluster was created with an image that does not exist, correct the image and then delete the pods by hand:
the operator restarts no pod while the cluster has never been available.

## Node replacement

With storage that is bound to one node, such as local disks, the pod of a member stays Pending when its node dies, and the
cluster runs without a spare. With `nodeReplacement` the operator gives the member an empty volume on another node, and the
member gets the data from the others. It is off by default, because it deletes volume claims, also with `pvcRetention: Retain`.

```yaml
spec:
  nodeReplacement:
    enabled: true
    gracePeriod: 10m   # default
```

A node is **dead when its Node object is gone**. One that is only `NotReady` is not, however long: it may come back, and the
member may still run on it. In a cloud the cloud controller deletes the Node of a machine that no longer exists. On your own
machines you do it, with `kubectl delete node`.

> **Delete a Node only when its machine is off, or will never run again.** If the machine still runs without a connection, the
> old member goes on there, and clients that reach it read old data. The new member has the same name: when the old one gets its
> connection back, two servers act as one member of the Raft group. The operator cannot see this.

Before you turn it on:

- **Have at least three members.** The others must be a majority of all members, so one of one or two is never replaced:
  `Degraded` says so.
- **Keep a spare node**, or add one before the grace period ends. Members are spread over nodes only if possible: without a
  spare, the new member shares a node with another one, and the loss of that node costs the majority.
- **Use a storage class with `reclaimPolicy: Retain`** if you want to keep the disk of a dead node. The operator deletes the
  claims and never a PersistentVolume, so with `Delete` its fate is up to the provisioner. A volume that is kept stays
  `Released` until you remove it. The storage class of a cluster cannot change, so for one that exists, set the policy on its
  PersistentVolumes. The volumes that are made later, by a scale-up or a replacement, have that of the class again:

  ```sh
  kubectl patch pv <volume> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
  ```
- **Archives on the volume are lost with it**: those in `backups-<pod>`, or in the backup directory of the data volume.

### What happens

1. Kubernetes removes the pod of the deleted Node, which takes about a minute, and the StatefulSet makes one that stays
   Pending. The operator sees that the volume asks for a node that does not exist: `Degraded` is True with the reason
   `NodeLost`, and the grace period starts.
2. After the grace period the operator starts, if the cluster is `Available` and the other Ready members are a majority of
   all. It waits for what is under way: a backup or restore, a scale-down that has asked for the removal of its member, a pod
   that an upgrade is restarting, and a full restart. After a full restart that failed, it waits until all other members run
   the new pod template. `Degraded` says what it waits for. Then it takes the member out of the Raft group through the
   leader, deletes the claims, and then the pod.
3. The StatefulSet makes the claims and the pod again. The replacement is over when the new member is Ready, listed by the
   leader, and has caught up with it. `Progressing` has the reason `ReplacingMember` until then. `Degraded` ends earlier, with
   the deletion of the first claim, so watch both.

No other member restarts. Members are replaced one at a time, the lowest ordinal first. Until the new member has caught up, a
cluster of three survives no other failure. **Drain no node in that time**: a PodDisruptionBudget sees only that the new member
is Ready, not that it is still catching up, and lets another one go.

Before the first claim is deleted, a replacement can be dropped, with the Event `NodeReplacementCancelled` that says why:

- the node came back, or you turned `nodeReplacement` off. The member starts on its old volume once its node is there;
- the member did not leave the Raft group, or its claims could not be deleted, within the step timeout. The grace period starts
  again, and then the next attempt;
- nodes or volumes could not be read or judged for longer than the step timeout, so that nobody knew whether the volume is lost. The
  grace period starts again, and the next attempt also needs an answer. Failures from before a gap of about two minutes, in which
  the operator did not run or could not look at the cluster, do not count;
- a full restart that cannot wait goes first, such as one for an expired certificate. The grace period starts again too.
  A held change of the image still comes after that restart, also when somebody deletes the StatefulSet meanwhile;
- the grace period is not over any more: you made `gracePeriod` longer, or the node came back and went again, which starts a new one.
  The next attempt starts when that period ends.

After that deletion the replacement is finished in any case, unless you scale the member away, which gives the same Event. Such a
scale-down acts only after [`NodeReplacementTimedOut`](#when-it-takes-too-long): until then every scale waits for the replacement.

> **Never delete the claim of a lost member by hand.** While the member is still in the Raft group, a new claim starts an empty
> server under its old identity, which has lost the record of what it voted for and acknowledged. Acknowledged writes can be lost.
> This is so with `nodeReplacement` off, during the grace period, and after an attempt was dropped. The operator does not step in
> then: without the claim nothing says that the member was lost. Turn `nodeReplacement` on and leave it to the
> operator, which first removes the member from the group.

### What waits

While a member is lost or being replaced, other changes wait, so that the new member is not the first one on a new image or on
new settings:

| Change | Waits |
|---|---|
| `image`, `version`, `resources` and every other change of the pod template, rolling restarts, full restarts, the backup before an upgrade | From the moment the member is lost. |
| An upgrade that has started | Stands still, and its step timeout with it. A pod that is restarting comes back first. A new member then starts on the new image. |
| Scaling | From the end of the grace period. A scale-down that removes the lost member, also after other ones, goes first, but only before its replacement has started. The lost member is replaced after all when the scale-down cannot remove the ones before it, as too few other members are Ready and listed by the leader, and when an upgrade goes ahead of its removal. |
| Backups and restores | From the end of the grace period. |

A full restart after a certificate has expired does not wait, but changes only the settings of TLS and the token. The other
changes follow after the replacement.

The wait ends:

- when the replacement is over;
- when it could not start for longer than `upgradePolicy.stepTimeout`, for example without a majority, or in a cluster of one or
  two members (`lostMembers[].holdEnded`). The grace period and a running backup do not count. After about two minutes in
  which the operator did not run, or could not look at the cluster, this time starts anew;
- when an attempt was dropped, until the next one starts;
- when it takes too long after the deletion of the claims: see `NodeReplacementTimedOut` below.

**It does not end while the claims cannot be read at the step `DeleteVolumes`**: the operator cannot know then whether it has
deleted one already. `Degraded` says so. Repair that, or turn `nodeReplacement` off, which ends the replacement once the claims can
be read. When something else cannot be read or judged, such as the nodes, the replacement is dropped after the step timeout.

A scale-down that has not removed its member from the Raft group yet is taken back for the replacement of another member that
stays, or that goes later when too few others are Ready for the removals before it. It starts again after that.
The annotation `arcadedb.com/force-scale-down` is kept for it. If you give that scale-down up in the meantime, remove the
annotation by hand, or a later scale-down below a majority is not refused.

### When it takes too long

Each step has `upgradePolicy.stepTimeout`. `Degraded` then has one of these reasons:

| Reason | Meaning | How long |
|---|---|---|
| `NodeLost` | A member is lost. The message says when it is replaced, or why not. Also after an attempt was dropped, for example because the claims could not be deleted in time: nothing was deleted, and the message says why. | Until the first claim is deleted, or the node is back. |
| `PeerStillPresent` | The member did not leave the Raft group in time. Nothing was deleted, and the grace period started again. | Until the next attempt starts (`lostMembers[].droppedReason`). |
| `NodeLossUnknown` | It cannot be known whether the volume is lost: nodes or volumes cannot be read, or a node key does not name one node. Nothing is deleted. | Until it is known. |
| `NodeReplacementTimedOut` | The claims are deleted, and the new member is not back yet. A big database may just need longer. Otherwise the message says what is in the way, such as a claim that a finalizer keeps. | Until the replacement is over. |

**Do not alert on the reason `NodeLost` alone.** When the cluster is `Degraded` for another reason already, that one stays, and the
loss is only added to the message. The Event `NodeLost` comes once for each loss.

After `NodeReplacementTimedOut` the replacement goes on, and nothing waits for it any more: backups, scaling, upgrades and
restarts follow their own rules. No other member is replaced before it is over. The new member counts for the majority of the
others only once it has caught up, so an upgrade of three members waits for it, and pauses after the step timeout, also with
`pauseOnFailure: false`. You can scale the new member away, if it has the highest ordinal.

A pause that the lost member alone has caused ends by itself after the replacement, or once the member is scaled away.
Every other pause needs `arcadedb.com/resume-upgrade`. The scale-down of that member does not wait for the paused upgrade. From
three members to two, the upgrade then stops with `NeedsThreeMembers`, and backups wait until you set
`arcadedb.com/allow-disruptive-upgrade`.

### Which volumes count

A volume is lost only if it asks for one node, by the label `kubernetes.io/hostname` or by the name of the node, and no Node
fits. A volume that is bound to a zone, or to nothing, never is: Kubernetes attaches it elsewhere.

Some CSI drivers name the node with a label of their own, such as `topology.topolvm.io/node`. Add it to the chart value
`nodeReplacement.nodeKeys` (the flag `--node-keys` of the operator):

```sh
helm upgrade arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
  -n arcadedb-operator --reset-then-reuse-values \
  --set 'nodeReplacement.nodeKeys={topology.topolvm.io/node}'
```

Without `--reset-then-reuse-values` (Helm 3.14 or later), `--set` puts every other value that you have set back to its default,
such as `watchNamespace` and `image.tag`.

- The label must have another value on every node. When two nodes have the same one, the label proves nothing: unless
  something else decides it, the member is reported as `NodeLossUnknown` and not replaced. A label that ends in `/zone` or
  `/region` is refused, and the operator does not start: a zone without a node for a while would make its volumes look lost.
- Add it only if the driver soon labels a Node that was made anew, or uses node names as values. With a driver that does
  neither, and whose label is missing on some nodes, a volume can look lost although its node is there.

### Limits of node replacement

- A node that comes back **under its old name with an empty disk** is not handled: its Node exists, so nothing says that the
  volume is lost. The member may start there empty under its old identity, while it is still in the Raft group, and
  acknowledged writes can be lost. So do not let such a machine join under the old name: turn it off, delete its Node, and
  let it join again under a new name.
- It does not move a member away from a node that works, and does not help a cluster that has lost its majority.
- The metric `arcadedb_operator_actions_total` counts a replacement as `replace_member` when it is over, next to its
  `remove_peer`, `delete_pvc` and `delete_pod`. `remove_peer` can miss a removal that the leader confirms late.

## TLS and cluster token

`spec.tls` encrypts HTTPS and, unless `tls.replication` is `false`, the Raft replication between members. The members
verify each other with certificates (mutual authentication). `spec.ha.clusterToken` gives the cluster a token of its own,
which the members use to authenticate each other, instead of one derived from the root password. The two do not depend
on each other. The design is in [the TLS and cluster token design](docs/superpowers/specs/2026-12-20-tls-cluster-token-design.md).

Encrypted replication (`tls.replication`, on by default) needs ArcadeDB **27.1.1** or later. On amd64, 26.12.1 hangs when
Raft starts TLS: no leader is elected and no member becomes Ready. On 26.12.1, set `tls.replication: false` (HTTPS only)
or leave out `spec.tls`. The operator does not block such a cluster, but says so with a Warning Event
(`ReplicationTLSNeedsNewerServer`) when the image tag is a version older than 27.1.1.

### The certificate

**From a Secret you manage** (`tls.secretName`). It has three keys:

| Key | Content |
|---|---|
| `tls.crt` | The certificate first, then its intermediates. |
| `tls.key` | The private key, RSA or ECDSA. |
| `ca.crt` | One or more CAs. The members trust exactly these. |

```yaml
spec:
  tls:
    secretName: demo-tls
```

**From cert-manager** (`tls.issuerRef`). The operator owns a `Certificate` named like the cluster, which writes the Secret
`<name>-tls-source`. It asks for the usages server auth and client auth, an ECDSA P-256 key in PKCS#8, cert-manager's default
duration and renewal time, and these names:

- `<name>`, `<name>.<namespace>`, `<name>.<namespace>.svc`, `<name>.<namespace>.svc.cluster.local`
- `*.<name>-headless.<namespace>.svc` and `*.<name>-headless.<namespace>.svc.cluster.local`, which cover every member, so a
  scale-up needs no new certificate
- `localhost`, and `tls.extraDnsNames`

```yaml
spec:
  tls:
    issuerRef: {kind: ClusterIssuer, name: my-ca}   # kind defaults to Issuer
    extraDnsNames: [db.example.com]
```

Clusters without `issuerRef` work where cert-manager is not installed. With it and without cert-manager, `TLSReady` says
`CertManagerMissing`.

**`ca.crt` is required**, because the members verify each other against it. An ACME issuer (Let's Encrypt) writes no
`ca.crt`, so it does not work for this; use a CA or self-signed issuer of your own. Use a CA or an Issuer for this cluster
only: the Raft port accepts any certificate with client auth from the same CA.

For a Secret you manage, the certificate needs the names above (both forms of every member's pod name, as a wildcard or
listed), and the usages server auth and, with replication, client auth. A missing client Service name is only a Warning
Event (`ServiceNameNotCovered`).

**What the operator checks** before it uses a certificate: the key matches the certificate; it is RSA or ECDSA; it is valid
now (a certificate that is not valid yet is refused, and used once it is, without an edit); its chain verifies against
`ca.crt` (a missing intermediate gives a message that says so); and the names and usages above. A bad certificate never
restarts a pod: `TLSReady` is `False` (`CertificateInvalid`), the members keep running on the material they have, and the
operator recovers by itself when the source is good. Replacing `tls.crt` and `tls.key` in two edits is therefore safe.

A PEM block that cannot be decoded is refused too, and `TLSReady` names the file and the block, as in `PEM block 2 in ca.crt`.
The usual cause is two files joined without a newline between them (`cat a.crt b.crt` when `a.crt` does not end with one).
Text around the blocks, such as comments or the `subject=` lines of openssl, is fine.

The operator reads the source on every reconcile, at least once a minute, and writes an immutable copy of its own,
`<name>-tls-<hash>`, which the pods mount (the PEM files and both PKCS12 stores with a random password). A copy that no pod
uses any more is deleted.

### The cluster token

- A **new cluster** gets a random token: 32 random bytes as hex, in the Secret `<name>-cluster-token` under the key
  `clusterToken`. If that Secret is deleted, the operator restores it from the copy in use.
- With `ha.clusterToken.secretName` the token comes from your Secret, under the key `clusterToken`.
- A token from a Secret must have at least 32 characters. A token in `ha.extraArgs` (`-Darcadedb.ha.clusterToken=...`) is
  passed through as written: the minimum applies only to tokens from Secrets, generated or `secretName`. The API server can
  quote these arguments when it refuses the StatefulSet, so with any `extraArgs` the operator logs only the
  reason and the code of its answer, and without them the full message.
- Members read the token from a file of an immutable copy, `<name>-cluster-token-<suffix>`, so editing your Secret in
  place cannot split the cluster: the change shows as `RestartRequired`.
- A cluster that exists without a token **keeps the derived one**. `ha.clusterToken: {}` or a `secretName` asks for the
  change.
- Once the cluster has restarted on an explicit token, removing `ha.clusterToken` changes nothing. Before that, removing it
  undoes the change.
- Without TLS the token crosses the network in clear.

Move a running cluster off the derived token:

```sh
kubectl patch arcadedbcluster demo --type=merge -p '{"spec":{"ha":{"clusterToken":{}}}}'
kubectl annotate arcadedbcluster demo arcadedb.com/allow-full-restart=true   # see below
```

### Changing a running cluster

A **new cluster** with `tls` waits for a valid certificate before it creates the StatefulSet; HTTPS, replication TLS and the
token are on from the first start. A change of a running cluster is applied in one of two ways, one change at a time, and an
image change always goes first, as its own upgrade.

**Rolling restart**: the [upgrade logic](#upgrading), one member at a time, leader last, without the backup before an
upgrade. It is used for:

| Change | Notes |
|---|---|
| Renewal of the certificate | When the new one verifies against the CAs the members trust now, and the one in use against the new `ca.crt`. |
| A new CA | In two rolls: first every member trusts the old and the new CA, then every member gets the new certificate. The old CA is dropped at the next renewal. |
| Turning HTTPS on | The leadership moves to the first restarted member at once, not at the end. |
| Turning HTTPS off | Only when the replication is not encrypted. |

**Full restart**: every pod stops, then all start on the new template. It is used when members in the old and the new state
cannot work together:

- turning replication TLS on or off,
- any change of the cluster token on a running cluster: `ha.clusterToken` added or changed, and a token argument in
  `ha.extraArgs` added, changed or removed,
- renewal after the certificate in use has expired, because the operator cannot reach the members any more.

A full restart needs the annotation `arcadedb.com/allow-full-restart: "true"` (a one-member cluster needs none: every change is
one restart). Until it is set, `TLSReady` (for the token, `Progressing`) has the reason `RestartRequired` and says what will
be unavailable. While `Progressing` is about the [replacement of a member](#node-replacement), its message says so instead.
The operator removes the annotation once the restart has started, and removes one that is set while no change waits for it.
Do not keep it in Git. The restart waits for a running backup or restore (`Upgrading` has the reason
`FullRestartWaitingForRun`) and holds back new ones (a waiting backup or restore says `WaitingForFullRestart`). It also waits
for an upgrade, with its backup, and for a scale-down: `TLSReady` says so. For the token of a cluster without TLS the reason
is `FullRestartWaiting`, on `Progressing` or, during a scale-down, on `Upgrading`. Its progress is in `status.fullRestart`,
so a restarted operator goes on with it. Events: `FullRestartStarted`, `FullRestartPods`, `FullRestartComplete`.

It starts only from an `Available` cluster, with two exceptions: the certificate in use has expired, or the last full restart
failed. A restart has failed when the members are not back within `upgradePolicy.stepTimeout`, or when the StatefulSet
controller has not observed the new pod template by then, and no member was stopped yet. The cluster is then `Degraded`
(`FullRestartFailed`) and `status.fullRestart` stays open with the settings used before. **Any further change of the pod
template**, with the annotation, starts another full restart; setting the spec back, with the annotation, restores the earlier
settings. A one-member cluster whose restart failed needs no annotation. If somebody changes the pod template during a
restart (for example `kubectl rollout undo`), the change is adopted only when it carries the settings of the restart.
Otherwise nothing is stopped, `Degraded` has the reason `FullRestartTemplateChanged`, and after the step timeout the restart
has failed. Set the annotation only then: one that is set earlier is removed.

There is one exception to that reason: a restart for a token in `ha.extraArgs` that failed before it stopped a member. If you
then edit or remove that token, or somebody replaces only the token arguments in the pod template with others, the reason is
`FullRestartFailed`, and the restart does not go on by itself. Set the annotation to start another one with the token that the
spec asks for. If that token cannot be used, `Progressing` says why: another restart, such as one for a new image, then keeps
the token arguments of the pod template, and the token changes later, by a restart of its own. To go on with the failed restart
instead, make the token arguments in `ha.extraArgs` and in the pod template both those it was started with. If you have set
`ha.clusterToken` meanwhile, remove it first.

While a full restart is recorded, `Degraded` has the reason `FullRestartTokenMissing` when the token arguments that the members run
on are neither in `ha.extraArgs` nor in the pod template any more: the restart would start the members on the derived token.
The pod template stays as it is and no member is stopped, until you put the arguments back or the spec asks for a token that
can be used. The message says how: if members were stopped already, the arguments have to go back into the pod template too,
and after a failure another restart takes the annotation. A full restart that has not started yet waits as well, and `TLSReady`
says so.

Outside a full restart, the operator undoes a change of the token arguments in the pod template: it puts back those that
the members run with, with the Event `ClusterTokenRestored`. If the members differ, because some restarted on the
changed template, it goes by the oldest pod when that one runs the arguments of `ha.extraArgs`, and by most of the pods
otherwise. When somebody deleted the StatefulSet, it is created again with the members that the cluster had, and a
change of `replicas` follows as a normal scale. It gets the token arguments of the pods that still run, or else those in
`ha.extraArgs`. If there are neither, and no pod is left, all members start on the token that the spec asks for, without
a full restart. If that token cannot be used, or if a full restart was recorded and `ha.extraArgs` has no token
arguments, the StatefulSet is not created, and `Degraded` has the reason `ClusterTokenMissing` and says what to do. A
full restart that waits like this fails after the step timeout. If it has not stopped the members yet, it then goes on
only with the annotation `arcadedb.com/allow-full-restart: "true"`. Backups and restores can start meanwhile, once a
full restart has failed, and a recorded upgrade or scale-down goes on after them. Only the
[backup before an upgrade](#backup-before-an-upgrade) still goes first, and the other runs then wait for its upgrade.

After an expiry the restart goes ahead of a [backup before an upgrade](#backup-before-an-upgrade) and of a scale-down, because
neither gets anywhere while the members cannot be reached. Behind a backup it changes only the TLS and token settings of the
pods: the image and every other change follow with the upgrade. If somebody else changed the template so that the operator
does not recognise it, only the image waits, and a Warning Event `PodTemplateReplaced` says so. The scale-down follows the
restart. After a failed restart, another one still waits for the backup (`Upgrading` has the reason `FullRestartWaiting`). If
the backup cannot run on the broken cluster, set the image back, or set `upgradePolicy.preUpgradeBackup` to `false` to go on
without a backup.

So adding `tls` to a running cluster turns HTTPS on by a roll, and replication TLS waits for the annotation; with the
annotation set together, one full restart does both. Removing `tls` while the replication is encrypted waits for it too, and
until then the members keep TLS and the operator keeps renewing from the source in the status.

**Renewal in small clusters.** A renewal, also one with a new CA, restarts the members of one- and two-member clusters without
the annotation, because a short outage is better than an expired certificate. One member: a short full outage. Two members:
one after the other, the second only when the first is back and caught up. Writes stop during each restart, so twice, or four
times for a new CA. `allow-disruptive-upgrade` is not needed for a renewal and is not used up by one. Every other roll of a
two-member cluster, turning HTTPS on or off included, needs it as before.

### Expiry

From 14 days before the certificate in use expires, and while a renewal has not reached every member, the cluster is
`Degraded` with the reason `CertificateExpiring` and a Warning Event. This also covers a renewal held back by a paused
upgrade. The gauge `arcadedb_operator_certificate_expiry_timestamp_seconds{namespace,cluster}` has the expiry of the first
certificate a member runs on, as a Unix time. There is no series without TLS.

```yaml
- alert: ArcadeDBCertificateExpiresSoon
  expr: arcadedb_operator_certificate_expiry_timestamp_seconds - time() < 7 * 86400
  for: 15m
  labels: {severity: warning}
```

### Rights of the operator

TLS and the token add `create` and `delete` on Secrets (today only `get`) and `get`, `create` and `patch` on
`certificates.cert-manager.io`. Kubernetes cannot limit `create` to certain names, so the operator can create a Secret
with any name in the namespaces it watches. In [namespace mode](#namespace-scoped) the rights stay in the watched
namespace. The operator never watches Secrets or Certificates: it reads them when it reconciles.

### Close the plain port

The server always opens port 2480, so a client can still send its password over it. The operator uses HTTPS for every member
that serves it, never falls back to plain HTTP for one that does, and never skips verification (TLS 1.2 or later). To keep
clients off 2480, use a NetworkPolicy: [`config/samples/networkpolicy_close_plain_http.yaml`](config/samples/networkpolicy_close_plain_http.yaml).
It lets the operator reach 2490 and 2480, so adjust the namespace and pod labels of the operator in it to your install. The
namespace is the one the operator is installed in, also in [namespace mode](#namespace-scoped).
More samples: [`config/samples/arcadedb_v1alpha1_arcadedbcluster_tls_secret.yaml`](config/samples/arcadedb_v1alpha1_arcadedbcluster_tls_secret.yaml)
and [`..._tls_certmanager.yaml`](config/samples/arcadedb_v1alpha1_arcadedbcluster_tls_certmanager.yaml).

### Known limits of TLS and the token

- Port 2480 stays open by design: there is no server setting to close it yet. A backup or restore Job keeps the URLs it
  started with, also when a plain member is recreated with HTTPS while it runs.
- Any certificate with client auth from the same CA is accepted on the Raft port: use a CA or Issuer for this cluster only.
- The server logs a warning that the key is readable by the group. Kubernetes sets that mode with `fsGroup`.
- A certificate and a CA are read only when the server starts, so every renewal restarts the members.
- A certificate that is renewed less than 14 days before it expires keeps the cluster `Degraded` (`CertificateExpiring`) for
  the days between 14 days before expiry and the renewal. This is the case for every certificate with a lifetime under 14
  days, and with cert-manager's default `renewBefore` (a third of the lifetime) for every duration under 42 days. To avoid
  it, set `renewBefore` to a little more than 14 days, such as `360h`, so that the renewal and the restarts fit in before. With `tls.secretName`, set it on the
  `Certificate` that writes your Secret. With `tls.issuerRef`, set it on the `Certificate` that the operator owns, named like
  the cluster. The operator leaves the field as it is, but the `Certificate` goes with the cluster: repeat the patch when you
  create the cluster again.

  ```sh
  kubectl patch certificate demo --type=merge -p '{"spec":{"renewBefore":"360h"}}'
  ```

  The members restart every lifetime minus `renewBefore`, so do this only when the lifetime is much longer than that, such as
  30 days or more. Raise a shorter one: with `duration` in the same place, or at the issuer if that limits it. If you cannot,
  keep the default `renewBefore` and accept `CertificateExpiring`: it does less harm than frequent restarts.
- Changing `issuerRef` to `secretName`, or removing `tls`, leaves the cert-manager `Certificate` behind. Delete it by hand.
- TLS covers HTTPS and the replication. Bolt, Postgres, gRPC and the metrics endpoint of the operator are not covered, and
  there are no HTTPS client certificates.

## Monitoring

```yaml
spec:
  monitoring:
    enabled: true
    credentialsSecret: arcadedb-metrics   # optional: without it the endpoint needs no login
    labels:
      release: prometheus                 # optional: what your Prometheus selects by
```

This turns on the Prometheus plugin of ArcadeDB, which serves the metrics of a member on `/prometheus`, and creates a
`ServiceMonitor` named like the cluster, which needs the [Prometheus Operator](https://prometheus-operator.dev). It scrapes
every member once, also one that is not Ready. With `spec.tls` it uses HTTPS and verifies the members, and it follows every
renewal of the certificate. The label `app_kubernetes_io_instance` of the metrics has the name of the cluster. The interval is
that of your Prometheus.

- **Turning it on or off restarts the members**, like an upgrade: one at a time, and with 1 or 2 members only with
  [`allow-disruptive-upgrade`](#annotations). Until every member is restarted, the scrapes of some of them fail.
- **Taking `credentialsSecret` away from a running cluster stops all scrapes at first.** Prometheus does not log in any more from
  then on, but a member asks for the login until it is restarted. With 1 or 2 members, or while the upgrade is paused or waits,
  that can take long, and `MonitoringReady` stays `True`.
- **Prometheus has to select the `ServiceMonitor`.** kube-prometheus-stack takes by default only those with the label
  `release: <name of its Helm release>`: put it in `monitoring.labels`.
- **Other plugins** in `ha.extraArgs` (`-Darcadedb.server.plugins=...`) stay on: the operator adds its own to the last such
  argument.
- The `ServiceMonitor` belongs to the operator, which undoes changes of its labels and its spec. Turning monitoring off deletes it.

### Who can read the metrics

Without `credentialsSecret`, whoever reaches port 2480, or 2490 with TLS, can read `/prometheus`, also through an Ingress. The
rest of the API still asks for a login. The metrics show **the names of the databases** and of time series types, with how often
they are used and how long the queries and requests take. They contain no records. So set `credentialsSecret` for a cluster that
can be reached from outside, and wherever the name of a database says something, such as the name of a customer.

Give Prometheus a user of its own without any database, never `root`. Create it in ArcadeDB, with the command
`create user {"name":"metrics","password":"<password>","databases":{}}` on `POST /api/v1/server`, and put the same values in
the Secret, in the namespace of the cluster:

```sh
kubectl create secret generic arcadedb-metrics --from-literal=username=metrics --from-literal=password='<password>'
```

The operator never reads this Secret, so it does not notice when it is missing or wrong, and `MonitoringReady` stays `True`:

- **Wrong user or password:** Prometheus shows the targets as down.
- **The Secret or one of its keys is missing:** the Prometheus Operator leaves out the whole `ServiceMonitor`. There are no
  targets, so an alert on `up == 0` does not fire. A Warning Event `InvalidConfiguration` on the `ServiceMonitor` says why.

Without `spec.tls` Prometheus sends the password in clear.

### When the ServiceMonitor is not there

The condition `MonitoringReady` says why, with a Warning Event once for each problem. It is about the `ServiceMonitor` only:
`True` does not say that Prometheus scrapes the members. A problem never makes the cluster `Degraded` and holds nothing back.

| Reason | What to do |
|---|---|
| `PrometheusOperatorMissing` | The kind `ServiceMonitor` does not exist. Install the Prometheus Operator; the operator then goes on by itself. Without it, `/prometheus` works all the same, for a scrape configuration of your own. |
| `ServiceMonitorConflict` | A `ServiceMonitor` with the name of the cluster belongs to somebody else. The operator does not touch it: delete or rename it. |
| `ServiceMonitorFailed` | The API server refused to read, write or delete it; the message says why. The operator tries again. |

The operator has the rights `get`, `create`, `patch` and `delete` on `servicemonitors.monitoring.coreos.com`, in
[namespace mode](#namespace-scoped) only in the watched namespace. A sample:
[`config/samples/arcadedb_v1alpha1_arcadedbcluster_monitoring.yaml`](config/samples/arcadedb_v1alpha1_arcadedbcluster_monitoring.yaml).
The metrics of the operator itself are not part of this.

## Backup and restore

Three resources, all in the namespace of the cluster:

| Resource | What it does |
|---|---|
| `ArcadeDBBackup` | One backup of all or some databases to S3. |
| `ArcadeDBBackupSchedule` | Creates an `ArcadeDBBackup` at the times of a cron expression. |
| `ArcadeDBRestore` | Creates databases from a backup in S3. |

A backup or restore is a Kubernetes Job. It runs the image of the operator, reads each archive from the database pod
that wrote it, and stores it in the bucket. The database pods never get the S3 credentials, and the operator never reads
them. An archive is compared with the size and SHA-256 that the server reports before it appears in the bucket. After
that it is deleted from the database pod.

Backups need ArcadeDB **27.1.1** or later. On an older server a backup fails at once with the reason `ServerTooOld`.

> These objects give their author more than they seem to:
>
> - Who may create an `ArcadeDBBackup` or an `ArcadeDBBackupSchedule` in a namespace can copy every database there to any
>   bucket. Give that right only to people who may read all the data.
> - Who may create an `ArcadeDBRestore` can create databases in every cluster of the namespace, with any content.
> - The author of any of them can use every Secret and every ServiceAccount of the namespace as the identity for S3,
>   without the right to read it.

### Access to the bucket

**With a Secret.** It has the keys `accessKeyId` and `secretAccessKey`, and optionally `sessionToken`:

```sh
kubectl create secret generic s3-credentials \
  --from-literal=accessKeyId='<id>' --from-literal=secretAccessKey='<secret>'
```

**With a service account** (IAM roles for service accounts on EKS, or another workload identity that the AWS SDK knows).
Create the account in the namespace of the cluster, and name it in `serviceAccountName` instead of `credentialsSecretRef`.
Exactly one of the two must be set:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: arcadedb-backup
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/arcadedb-backup
```

**Permissions.** This IAM policy is enough. Replace `my-backups` with your bucket:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::my-backups"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::my-backups/*"
    }
  ]
}
```

- A backup needs only `s3:PutObject` and `s3:AbortMultipartUpload`.
- A restore needs `s3:GetObject`. The restore of a whole backup also needs `s3:ListBucket`.
- Nothing needs `s3:DeleteObject`: the operator never deletes from the bucket.
- With a customer managed KMS key on the bucket, add `kms:GenerateDataKey` and `kms:Decrypt` for that key.

**Network.** The Jobs must reach the HTTP port of the database pods and the S3 endpoint: port 2490 (HTTPS) of a member
that serves HTTPS, port 2480 of one that does not (see [TLS and cluster token](#tls-and-cluster-token)). For a restore the **database pods**
must reach the S3 endpoint too: they download the archive themselves, through a signed URL that ends with the run.

### Back up once

Set the destination once on the cluster. This restarts no pod:

```yaml
apiVersion: arcadedb.com/v1alpha1
kind: ArcadeDBCluster
metadata:
  name: demo
spec:
  version: "27.1.1"
  replicas: 3
  credentialsSecret: arcadedb-root
  storage:
    size: 20Gi
  backup:
    destination:
      bucket: my-backups
      prefix: production
      region: eu-west-1
      credentialsSecretRef: s3-credentials
```

Then create a backup:

```yaml
apiVersion: arcadedb.com/v1alpha1
kind: ArcadeDBBackup
metadata:
  name: demo-manual
spec:
  clusterRef: demo
  # databases: [orders, customers]   # default: every database
  # timeout: 12h                     # default
  # destination: {...}               # default: the one of the cluster
```

```sh
kubectl wait arcadedbbackup demo-manual --for=jsonpath='{.status.endTime}' --timeout=1h
kubectl get arcadedbbackup demo-manual \
  -o jsonpath='{.status.phase}: {.status.conditions[?(@.type=="Succeeded")].message}{"\n"}'
```

This waits for the end, good or bad, and needs kubectl 1.28 or newer. Do not wait for `condition=Succeeded`: that goes on
until the timeout when the backup has failed.

The status (`-o yaml`) has the result of every database: size, SHA-256, object key, and a message when something went wrong.

| Phase | Meaning |
|---|---|
| `Pending` | Waits for its turn, or for the cluster. The condition `Succeeded` says for what. |
| `Running` | At work. |
| `Succeeded` | Every database is in the bucket. |
| `PartiallyFailed` | Some databases are in the bucket, some are not. The status names them. |
| `Failed` | Nothing was stored. |

- The spec cannot change, and a finished backup never runs again. Create a new one.
- One backup or restore runs per cluster at a time. The others wait, the oldest goes first.
- A database is tried twice. `timeout` bounds the whole run. The death of a leader can use up both attempts. The run then
  ends without that database: create it again.
- Deleting an `ArcadeDBBackup` stops it when it runs. It never deletes archives from the bucket. The server still finishes
  the archive it is writing, and that one stays on the database pod (see [the limits](#known-limits-of-backup-and-restore)).
- A backup of a cluster without databases fails with the reason `NoDatabases`.

For an S3-compatible store set `endpoint` (`https://...`), and usually `forcePathStyle: true`. Set `region` only if the
store checks it: with an `endpoint` the default is `us-east-1`, unless the environment of the Job names a region.

### What is in the bucket

```
production/<namespace>/demo/demo-manual-1a2b3c4d/run.json       what the backup should contain
production/<namespace>/demo/demo-manual-1a2b3c4d/orders.zip     the archive
production/<namespace>/demo/demo-manual-1a2b3c4d/orders.json    its size and SHA-256, written after the check
```

`1a2b3c4d` is the start of the uid of the `ArcadeDBBackup`. A backup is complete when every database in `run.json` has
its `.zip` and its `.json`. Characters other than letters, digits, `.`, `_` and `-` in a database name are percent-encoded.

### Back up on a schedule

```yaml
apiVersion: arcadedb.com/v1alpha1
kind: ArcadeDBBackupSchedule
metadata:
  name: demo-nightly
spec:
  schedule: "0 2 * * *"       # minute, hour, day of month, month, day of week
  timeZone: Europe/Rome       # default: UTC
  template:                   # the spec of each ArcadeDBBackup
    clusterRef: demo
  successfulHistoryLimit: 3   # default
  failedHistoryLimit: 3       # default
```

- A time is skipped, with a Warning Event, while the previous backup of the schedule is still running or waiting.
- After a time without an operator, only the latest missed time is made up for.
- `suspend: true` stops new backups. A running one goes on.
- The history limits delete old `ArcadeDBBackup` objects, never archives. Deleting the schedule deletes its
  `ArcadeDBBackup` objects, and stops one that runs. The archives stay.
- A time that the change to daylight saving time leaves out gives no backup. One that occurs twice gives one backup.

### How long archives are kept

The operator never deletes from the bucket. Use a lifecycle rule of the bucket. This one keeps archives for 35 days and
removes uploads that were never finished:

```json
{
  "Rules": [
    {
      "ID": "arcadedb-backups",
      "Status": "Enabled",
      "Filter": {"Prefix": "production/"},
      "Expiration": {"Days": 35},
      "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}
    }
  ]
}
```

```sh
aws s3api put-bucket-lifecycle-configuration --bucket my-backups --lifecycle-configuration file://lifecycle.json
```

- The rule goes by age only. If backups stop working, it deletes the last good one too. Watch `BackupFailing`, and keep
  archives for much longer than you need to notice.
- `DaysAfterInitiation` must be longer than the `timeout` of your backups.
- On a bucket with versioning, add `NoncurrentVersionExpiration`.

### Restore

```yaml
apiVersion: arcadedb.com/v1alpha1
kind: ArcadeDBRestore
metadata:
  name: demo-restore-orders
spec:
  clusterRef: demo
  source:
    backupRef: demo-manual
  databases:                  # default: every database of the backup, under its own name
    - name: orders
      targetName: orders_restored
```

A restore **never overwrites**. A database whose target name exists fails, and the others go on. To replace a database,
restore it under a new name, check it, and then drop the old one; or drop the old one first.

The members copy a restored database from the leader. For a moment after `Succeeded`, longer for a big database, a member that
does not have it yet can answer that it does not exist or is not available.

Without `databases` the whole backup is restored, and only a complete one is accepted. For an incomplete backup the
restore fails and names what is missing. List the databases you want to get the ones that are there.

`source.backupRef` needs the `ArcadeDBBackup` object. When it is gone, use `source.s3`, as in the next section.

### Rebuild a lost cluster from the bucket

You need the bucket, access to it, and nothing else. No object of the old cluster has to exist.

1. Install the operator, and create the namespace.
2. Create the Secret with the root password, and the one for S3. The root password may be a new one, but not
   when the new cluster takes over volumes of the old one (see step 3): they keep the old password, so use that one.

   ```sh
   kubectl create secret generic arcadedb-root --from-literal=rootPassword='<choose-one>'
   kubectl create secret generic s3-credentials \
     --from-literal=accessKeyId='<id>' --from-literal=secretAccessKey='<secret>'
   ```

3. Create the new `ArcadeDBCluster`, and wait for it:

   ```sh
   kubectl wait arcadedbcluster demo --for=condition=Available --timeout=10m
   ```

   Use the ArcadeDB version that wrote the backup, or a newer one. `serverVersion` in `run.json` has it.
   If the store has a private address, set `-Darcadedb.server.restoreImportAllowLocalUrls=true` in `ha.extraArgs` now (see
   [the limits](#known-limits-of-backup-and-restore)). Adding it later restarts the members.
   If volumes of the old cluster are left (`data-demo-0`, ...), the new cluster takes them over. Delete them first if you
   do not want that.
4. Find the newest complete backup. Its path is everything before `/run.json`:

   ```sh
   aws s3 ls --recursive s3://my-backups/production/<old namespace>/demo/ | grep run.json | sort | tail -5
   ```

5. Restore all of it. `path` is used as it is, `prefix` is not put in front of it:

   ```yaml
   apiVersion: arcadedb.com/v1alpha1
   kind: ArcadeDBRestore
   metadata:
     name: rebuild
   spec:
     clusterRef: demo
     source:
       s3:
         bucket: my-backups
         region: eu-west-1
         credentialsSecretRef: s3-credentials
         path: production/<old namespace>/demo/demo-nightly-29961905-1a2b3c4d
   ```

   ```sh
   kubectl wait arcadedbrestore rebuild --for=jsonpath='{.status.endTime}' --timeout=12h
   kubectl get arcadedbrestore rebuild \
     -o jsonpath='{.status.phase}: {.status.conditions[?(@.type=="Succeeded")].message}{"\n"}'
   ```

   The first command waits for the end, good or bad (kubectl 1.28 or newer). The second one must say `Succeeded`.
   If it says that the backup is incomplete, take the one before it, or list the databases that are there.
6. Check the data, for example with a count per type.
7. Create the users, groups and API tokens again, and repeat your server settings (see below).
8. Create the backup schedule again.

Try this before you need it, with a second cluster in another namespace.

### What is not in a backup

A backup contains databases: schema, records, indexes. It does **not** contain:

| Not in the backup | What to do |
|---|---|
| Users and their passwords | Keep a script that creates them (`create user {...}` on `POST /api/v1/server`). After a rebuild only `root` exists, with the password from the Secret. |
| Groups and their permissions | Keep them in the same script. |
| API tokens | Create new ones, and give them to the applications. The old ones cannot be recovered. |
| Server settings | Keep the `ArcadeDBCluster`, with its `ha.extraArgs`, in version control. |
| The Secrets with the root password and the S3 keys | Keep them in your secret store, outside of the Kubernetes cluster. |

Each archive is consistent in itself. Two databases of one backup are not from the same moment.

### Backup before an upgrade

```yaml
spec:
  backup:
    destination: {...}
  upgradePolicy:
    preUpgradeBackup: true
```

When the **image** changes, the operator first creates an `ArcadeDBBackup` named `<cluster>-preupgrade-<hash>` of every
database, and starts the upgrade when it has succeeded. Until then:

- The pods keep their old template. A pod that crashes comes back on the old image. Other changes of the pod template
  that you make now wait too.
- The backup goes ahead of every other backup and restore that waits.
- `Upgrading` has the reason `WaitingForBackup`.

If the backup fails, or does not start within `upgradePolicy.stepTimeout`, the upgrade is paused: `Degraded` is True with
the reason `UpgradePaused`, and no pod restarts. `pauseOnFailure: false` does not change that. A backup has started when
it is `Running`. From then on `stepTimeout` does not count, but a worker pod that has not started within 15 minutes fails
the backup (see [the limits](#known-limits-of-backup-and-restore)). There are two ways out:

1. **Correct the problem and take another backup:**

   ```sh
   kubectl annotate arcadedbcluster demo arcadedb.com/resume-upgrade=true
   ```

2. **Upgrade without a backup:**

   ```sh
   kubectl patch arcadedbcluster demo --type=merge -p '{"spec":{"upgradePolicy":{"preUpgradeBackup":false}}}'
   ```

   This is the only way for the upgrade from a version before 27.1.1, which cannot be backed up (`ServerTooOld`).

Good to know:

- Going back to the old image while the upgrade is not finished needs no backup, and takes none. A broken new version
  cannot keep you from leaving it.
- One upgrade has one backup. If the upgrade is paused for days after the backup, the backup is days old. Take one by hand
  if that matters.
- The operator never deletes these `ArcadeDBBackup` objects. They go with the cluster object. The archives stay.
- A cluster without databases upgrades without a backup.
- A two-member cluster takes no backup until `arcadedb.com/allow-disruptive-upgrade` allows the upgrade.

### BackupFailing

The condition `BackupFailing` is on the `ArcadeDBCluster` as soon as the cluster has a schedule. It is `True` when, for any
schedule:

| Reason | Meaning |
|---|---|
| `BackupFailed` | The last finished backup was not `Succeeded`. |
| `NoRecentBackup` | No backup has succeeded while two were due. This also finds backups that never start or never end. |
| `InvalidSchedule`, `InvalidTimeZone`, `NameTaken` | The schedule cannot create backups. |

The message names the schedules and the databases. Backups that you create by hand do not count.
When a backup takes longer than the interval of its schedule, the condition can be `True` for a while between two
successes. Choose a longer interval.

### Metrics and alerts

Four gauges per schedule, with the labels `namespace`, `cluster` and `schedule`:

| Metric | Meaning |
|---|---|
| `arcadedb_operator_backup_last_success_timestamp_seconds` | End of the last backup that succeeded, as a Unix time. **`0` means that backups have finished and none has ever succeeded.** |
| `arcadedb_operator_backup_duration_seconds` | Time the last finished backup took. |
| `arcadedb_operator_backup_bytes` | Size of all archives of the last finished backup. |
| `arcadedb_operator_backup_failed_databases` | Databases the last finished backup did not store. `0` only when it succeeded. |

There is no series before the first backup of a schedule has finished. `BackupFailing` covers that time.

```yaml
groups:
  - name: arcadedb-backups
    rules:
      - alert: ArcadeDBBackupTooOld
        # For a daily schedule. The value 0 is 1970, so this also fires when no backup has ever succeeded.
        expr: time() - arcadedb_operator_backup_last_success_timestamp_seconds > 2 * 86400
        for: 15m
        labels: {severity: critical}
        annotations:
          summary: "No backup by schedule {{ $labels.schedule }} of ArcadeDB cluster {{ $labels.cluster }} for two days"
      - alert: ArcadeDBBackupFailed
        expr: arcadedb_operator_backup_failed_databases > 0
        labels: {severity: warning}
        annotations:
          summary: "{{ $value }} databases missing in the last backup by {{ $labels.schedule }} of {{ $labels.cluster }}"
```

Prometheus renames the label `namespace` to `exported_namespace` unless the scrape configuration sets `honor_labels: true`
(`honorLabels` in a ServiceMonitor).

### Known limits of backup and restore

Space and network:

- The archive of one database at a time lies on the volume of the leader until it is uploaded. That volume needs free space
  for the largest one. `storage.backupsSize` gives archives their own volume. Set it
  when you create the cluster: storage cannot change later.
- Without `spec.tls`, archives cross the cluster network over plain HTTP, with the root password in a basic-auth header.
  With it the Jobs use HTTPS and verify the members (see [TLS and cluster token](#tls-and-cluster-token)). The traffic to
  S3 uses HTTPS unless `endpoint` says `http://`.
- A backup or restore Job keeps the URLs it started with. When a member that was plain is recreated with HTTPS while the
  Job runs, the Job still uses plain HTTP for it, and that works because port 2480 stays open.
- ArcadeDB does not download from private addresses. To restore from a store inside the cluster or the company network, add
  `-Darcadedb.server.restoreImportAllowLocalUrls=true` to `ha.extraArgs`. This restarts the members once. It also lets
  everybody who may restore read `file://` URLs on the server, so the operator never sets it by itself. Backups do not need
  it.
- A worker pod may use up to 1 GiB of memory. Archives up to about 140 GiB need far less. No archive can be larger than
  5 TiB.

Names and credentials:

- ArcadeDB cannot restore to a name with a space. Such a database is backed up under its name. To restore it, list it in
  `databases` with a `targetName` without spaces.
- The signed URL of a restore is valid until the end of the run, for at most 7 days. With temporary credentials (service
  account, `sessionToken`) it ends with their session, which can be earlier. Give the role a session that is long enough for
  the largest database.
- If the operator image is in a private registry, the namespace of the cluster needs the pull secret too, on the service
  account that the Jobs use (`default`, or the one in `serviceAccountName`). `imagePullSecrets` of the chart is for the
  operator only.

When something breaks:

- A worker pod that has not started 15 minutes after its Job was created ends the run with the reason `WorkerNotStarted`:
  a Secret that is missing or lacks a key, an image that cannot be pulled, no node for the pod, a quota. The message says
  what Kubernetes knows, and names the Secrets that the pod needs. Databases that earlier Jobs of the run have finished
  keep their result; the others are `Failed`. Correct the cause and create the run again. The 15 minutes are fixed. They
  do not count for a worker that has started, or for a pod whose node is lost.
- When the connection to the server breaks, for example because the leader restarts, the worker looks for what the server
  did before it tries again. A restore then waits **ten minutes** for the database to appear before it sends the command
  again, so it takes that much longer. It does the same when the server answers that it does not know the outcome. Such a
  restore counts as `Succeeded` only when the server has finished it and a majority of the members has the database. If
  that cannot be confirmed, the restore is `Failed`, although the server may still finish it. The message says so. Look
  for the database before you try again.
- After such a lost answer, a database of the same name that somebody else creates during the wait counts as the restored
  one. Create no database under the target name while a restore runs.
- The death of a leader can use up both attempts of a database, for example when the second one meets a cluster that has not
  settled yet. The backup or restore is then `Failed` or `PartiallyFailed`. The operator does not start it again: create a
  new one when the cluster is `Available`.
- An archive can stay on the volume of a database pod: when a running backup is deleted or reaches its `timeout` while the
  server writes, when the leader changes or restarts at that moment, or when a worker is killed without notice (node lost, out
  of memory). `leftOnNode` or the message of the database says so, and after a deletion the Event `Cancelled`. Look on the
  pods in `/home/arcadedb/backups/<database>` when the cluster has `storage.backupsSize`, and in
  `/home/arcadedb/data/backups/<database>` when it has not. Remove the file there, or send the server command
  `delete backup <database> <file>` to the pod that leads, if it is on that one. Files that end in `.partial` are unfinished;
  the server removes them after a later backup, when they are older than an hour.
- After a lost answer the worker can take an archive for its own that the server's own backup schedule wrote at the same
  moment, and delete it after the upload. Do not use both kinds of schedule for one database.
- When the node of a worker is lost, the run keeps the cluster until its `timeout`, because nobody can say whether the worker
  still runs. Force-deleting the pod ends the wait.
- Members added by a scale-up during a run are not known to its worker. If one of them becomes the leader, the databases that
  are left can fail.
- A scale-down that is stuck holds up backups and upgrades too, and does not set `Degraded`. Look at `Progressing`.
- An upgrade that is stuck holds up every backup and restore without a limit when `upgradePolicy.pauseOnFailure` is
  `false`: it never pauses, and only a paused upgrade lets them go. `Degraded` has the reason `UpgradeStepTimedOut` then.
  Repair the pod, or set `pauseOnFailure: true`.
- **Uninstall the operator only when no backup or restore is `Pending` or `Running`.** Such an object has a finalizer that
  only the operator removes. Without an operator it cannot be deleted, and neither can its namespace. Install the operator
  again, or remove the finalizer by hand:

  ```sh
  kubectl patch arcadedbbackup <name> --type=merge -p '{"metadata":{"finalizers":null}}'
  ```

Very large numbers of databases:

- One restore takes up to 100 databases by name. The restore of a whole backup takes about 1000, fewer with long names.
  Above that, restore in parts.
- When a worker of a whole restore ends without a report, the databases after it are not tried. The status says how many have
  no result.

## Annotations

All are set on the `ArcadeDBCluster` with the value `"true"`, and all are one-shot: the operator removes them once
used, after the status that used them is stored.

| Annotation | Effect | Removed |
|---|---|---|
| `arcadedb.com/force-scale-down` | Lets a scale-down go below a majority of the current members. Members are still removed one at a time, each through the leader. | When the forced scale-down finishes. |
| `arcadedb.com/resume-upgrade` | Resumes a paused upgrade. After a step timeout the step gets a fresh `stepTimeout`. After a failed [backup before the upgrade](#backup-before-an-upgrade) another backup is taken. Set while nothing is paused it is left alone and **pre-arms** the next pause: the next step timeout resumes at once instead of pausing. | When it resumes a step or a backup. While the backup before an upgrade is at work it is removed without effect. |
| `arcadedb.com/allow-disruptive-upgrade` | Lets a two-member cluster upgrade with a write outage (see Upgrading). Ignored with 3 or more members. | When the upgrade completes. |
| `arcadedb.com/allow-full-restart` | Allows a full restart: every pod stops and all start again (see [TLS and cluster token](#tls-and-cluster-token)). A one-member cluster needs none. Do not keep it in Git. | When the restart has started. One that is set while no change waits for it is removed at once. |

```sh
kubectl annotate arcadedbcluster demo arcadedb.com/resume-upgrade=true
```

## Status

`kubectl get arcadedbcluster` shows the phase, the leader and the replicas. `status` also carries `members` (per pod:
peer id, leader id, version, capabilities, applied index, lag, ready), `observedGeneration`, `initialPeers`,
`scaleDown` and `upgrade`, and:

| Field | Meaning |
|---|---|
| `lostMembers` | The members whose volume was on a node that is gone: since when, whether the replacement is `due` (it then goes ahead of queued backups and restores), and why an attempt to replace one was dropped. Only with [`nodeReplacement`](#node-replacement). |
| `nodeReplacement` | The [replacement](#node-replacement) under way: member, step (`RemovePeer`, `DeleteVolumes`, `DeletePod`, `WaitForMember`), the claims it deletes, and whether it timed out. Absent when there is none. |
| `activeRun` | The backup or restore that has the cluster now: its kind, name and uid. Absent when there is none. |
| `preUpgrade` | The [backup before an upgrade](#backup-before-an-upgrade): the name of the backup, the image the pods keep, the image they get, the phase (`Backup`, `Paused`, `Ready`, `Started`), and why it is paused. Absent when no upgrade uses one. |
| `lastCompletedImage` | The image that every member ran when the last upgrade, or the creation of the cluster, was complete. |
| `tls` | The certificate the members run on: the copy in use, its expiry, and whether HTTPS and the replication are encrypted now. Also the `spec.tls` it was made from. |
| `clusterToken` | Where the token the members run on comes from (`Derived`, `Generated`, `Secret` or `ExtraArgs`) and the copy in use. Never the token. |
| `securityRoll` | The rolling restart that applies a change of TLS or token. Absent when none runs. |
| `fullRestart` | The [full restart](#changing-a-running-cluster) from its start until it has succeeded or was undone: step, revision, and whether it failed. |

The operator looks at every cluster at least every 15 seconds, or every 30 seconds while its own access fails. So the status can
name a leader or a Ready member that is gone for about 20 seconds, and for longer when the operator has many clusters to look at.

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
| `QuorumLost` | The opposite of `Available` (detection only: the operator does not recover a lost quorum). | same as `Available` |
| `Progressing` | A scale or the replacement of a member is in progress. | `ScalingUp`, `ScalingDown`, `WaitingForLeader`, `WaitingForQuorum`, `WaitingForRun`, `ScaleDeferred`, `ReplacingMember` (also one that is due and waits for a run; what a change of the token waits for is then added to the message), `WaitingForNodeReplacement` (a scale that waits), `AsExpected`; of the token: `TokenSecretMissing`, `TokenInvalid`, `TokenSecretConflict`, `RestartRequired`, `FullRestartWaiting`; of the certificate: `CertificateNameMissing` (a scale-up waits for a certificate that does not cover the new members) |
| `Upgrading` | An upgrade is in progress, paused or waiting. | `UpgradeStarted`, `UpgradingPod`, `TransferringLeader`, `WaitingForQuorum`, `WaitingForScaleDown` (also a paused upgrade, while the member it waited for is scaled away), `WaitingForRun`, `WaitingForBackup`, `WaitingForNodeReplacement` (it stands still, has not started, or has only the new member left to wait for), `NeedsThreeMembers`, `Paused`, `AsExpected`; of a full restart: `RestartRequired`, `FullRestart`, `FullRestartFailed`, `FullRestartWaitingForRun`, `FullRestartWaiting` |
| `Degraded` | Something needs attention; a Warning Event names it. | `CredentialsMissing`, `Unauthorized`, `BelowMajority`, `PeerUnresolved`, `PeerStillPresent`, `UpgradePaused`, `UpgradeStepTimedOut`, `AsExpected`; of [node replacement](#when-it-takes-too-long): `NodeLost`, `NodeLossUnknown`, `NodeReplacementTimedOut`, `PeerStillPresent`; of TLS: `FullRestartFailed`, `FullRestartTemplateChanged`, `FullRestartTokenMissing`, `ClusterTokenMissing` (the StatefulSet was deleted and is not created without its token), `CertificateExpiring`, `CertificateCopyUnusable` (the operator's copy of the certificate cannot be read, so it cannot verify the members) |
| `TLSReady` | The certificate is good and in use. Present with `spec.tls`, and for as long as any member uses TLS. | `AsExpected`; when `False`: `SecretMissing`, `CertManagerMissing`, `CertificatePending`, `CertificateInvalid`, `RestartRequired` |
| `MonitoringReady` | The `ServiceMonitor` is as it should be. Present with `monitoring.enabled` once the cluster has its StatefulSet, and after that until the `ServiceMonitor` is deleted. | `AsExpected`; when `False`: `PrometheusOperatorMissing`, `ServiceMonitorConflict`, `ServiceMonitorFailed` (see [Monitoring](#when-the-servicemonitor-is-not-there)); `Unknown` for a moment before the first one is created: `ServiceMonitorPending` |
| `BackupFailing` | Scheduled backups have a problem. Absent without a schedule. | see [BackupFailing](#backupfailing) |

Events of node replacement: `NodeLost` (a Warning, once per loss), `NodeReplacementStarted`, `RemovePeer`, `DeletePVC` (with
the name of the volume that is left behind), `DeletePod`, `MemberReplaced`, `NodeReplacementCancelled` (dropped before
anything was deleted, or the member was scaled away; the message says why).

Events of TLS and the token: `ClusterTokenRestored`, `SecurityRollStarted`, `FullRestartStarted`, `FullRestartPods` (the pods deleted to start
them on the new template), `FullRestartComplete`, `ServiceNameNotCovered` (the certificate lacks the name of a Service: a
warning only), `ReplicationTLSNeedsNewerServer` (encrypted replication on an image whose tag is a version older than
27.1.1, once per change of the spec: a warning only), and a Warning Event with the reason of each new problem condition
above.

Events of monitoring: a Warning with the reason of each new problem of `MonitoringReady`.

## Known limits

The limits of backups are in [their own list](#known-limits-of-backup-and-restore).

- **Without `spec.tls` the operator talks to the members over plain HTTP**, with the root password in a basic-auth
  header, and the cluster token crosses the network in clear. Restrict pod traffic with NetworkPolicies, or set `tls`.
  The limits of TLS are in [their own list](#known-limits-of-tls-and-the-token).
- **A cluster without `ha.clusterToken`** keeps the token the server derives from the cluster name and the root
  password: choose a strong root password. New clusters get a token of their own.
- **Editing the credentials Secret does not change the root password.** The members read it only on their first start;
  after that the password is kept with the other users on the data volume. Change it in ArcadeDB first, then put the
  same value in the Secret: in between, the operator cannot log in and reports `Unauthorized`. A cluster that still has
  the derived token also derives it from that Secret, so all its members have to be restarted on the new value, which is
  an outage; a cluster with a token of its own does not.
- **Users, groups and API tokens** are on each member's data volume (`config/`), so they survive restarts, but no
  backup contains them (see [What is not in a backup](#what-is-not-in-a-backup)).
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
- **A dead node** leaves its member Pending when the storage is bound to it, unless [`nodeReplacement`](#node-replacement) is on.
  Turn it on, also once the node is dead. Do not delete the claim by hand: the member would start empty while it is still in the
  Raft group, and acknowledged writes can be lost.
- No point-in-time recovery, quorum-loss recovery, rollback (phase 3), no OLM (phase 4).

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

### Release

A tag starts a release: `v1.2.3`, or `v1.2.3-rc.1` for a candidate. The [workflow](.github/workflows/release.yml) publishes the
image, the chart, and a release on GitHub, and leaves the image tag `latest` to the snapshots. It refuses a commit that is not on
`main` or whose CI run there did not pass, and a tag that does not fit the `version` and `appVersion` in `Chart.yaml`.

```sh
git fetch origin && git tag v1.2.3 origin/main && git push origin v1.2.3
```

- When it fails halfway, run the failed jobs again. A released version is never published again.
- Check the notes of the release: GitHub lists the pull requests since the last one, candidates included.
- After a release that is no candidate, set `version` and `appVersion` in `Chart.yaml` to the next version, for the snapshots.
- After the very first one, make the package `charts/arcadedb-operator` public on GitHub, if it is not. Then add
  `oci://ghcr.io/arcadedata/charts/arcadedb-operator` on [Artifact Hub](https://artifacthub.io) as a Helm repository, and store the
  id that it shows in the repository variable `ARTIFACTHUB_REPOSITORY_ID`: later releases use it to prove the ownership.

## License

Apache License 2.0, see [LICENSE](LICENSE).
