# ArcadeDB Operator

A Kubernetes operator for [ArcadeDB](https://arcadedb.com). It runs Raft-replicated ArcadeDB clusters described by an
`ArcadeDBCluster` custom resource (`arcadedb.com/v1alpha1`) and carries out their day-2 operations - scaling,
upgrades, backups, restores, surviving voluntary disruption - by watching the Raft state of the members, so none of it
depends on a person following a runbook.

Status: phase 2 (backup and restore). The designs and their boundaries are in
[the phase 1 design](docs/superpowers/specs/2026-12-18-operator-mvp-design.md) and
[the phase 2 design](docs/superpowers/specs/2026-12-19-backup-restore-design.md).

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
- emits Kubernetes Events for every membership change, leadership transfer, upgrade step and backup, and Prometheus
  metrics (`arcadedb_operator_actions_total`, `arcadedb_operator_reconcile_errors_total`,
  `arcadedb_operator_upgrade_step_seconds`, and four for [scheduled backups](#metrics-and-alerts)).

It never execs into pods, never restarts a member to change the peer list, and never acts without a healthy
majority of the old and the new configuration.

Minimum ArcadeDB version: **26.12.1** for clusters and restores, **27.1.1** for backups.

## Install

The chart is in [`charts/arcadedb-operator`](charts/arcadedb-operator). The operator image is
`arcadedata/arcadedb-operator`, tagged with the chart's `appVersion`.

### Cluster-wide (default)

Watches every namespace, with a ClusterRole:

```sh
helm install arcadedb-operator ./charts/arcadedb-operator -n arcadedb-operator --create-namespace
```

### Namespace-scoped

Watches one namespace, with a namespaced Role and RoleBinding and no cluster-scoped object besides the CRDs:

```sh
helm install arcadedb-operator ./charts/arcadedb-operator -n team-a --set watchNamespace=team-a
```

In this mode the metrics endpoint is plain, unauthenticated HTTP (the authenticated filter needs a ClusterRole):
restrict it with a NetworkPolicy. See `values.yaml` for every option.

### CRDs

- The CRDs are cluster-scoped. Installing them needs cluster-admin **once**. A team without that right asks an admin to
  apply them, then installs the chart with `--skip-crds`:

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
| `ha.extraArgs` | `[]` | Extra arguments appended to the ArcadeDB server command line. A change restarts the members (an upgrade). |
| `tls` | - | Reserved. **Rejected**: TLS arrives in a later phase. |
| `backup.destination` | - | Where backups of this cluster go when they name no destination, and where the backup before an upgrade goes (see [Backup and restore](#backup-and-restore)). Setting or changing it restarts no pod. |
| `topology.zoneSpread` | on when `replicas >= 3` (counted at creation) | Spread members over `topology.kubernetes.io/zone` and hosts. |
| `podDisruptionBudget.enabled` | `true` | Create the PodDisruptionBudget. Disabling it deletes it. |
| `podDisruptionBudget.maxUnavailable` | `1` | Members that may be voluntarily disrupted at once (>= 1). |
| `upgradePolicy.pauseOnFailure` | `true` | Pause the upgrade when a step times out (see annotations). `false` moves on and keeps the cluster Degraded. |
| `upgradePolicy.maxLag` | `0` | Largest replication lag, in log entries, a restarted member may have before the next step. |
| `upgradePolicy.stepTimeout` | `10m` | Bound of one upgrade step, of an unconfirmed peer removal during a scale-down, and of the wait for the start of the backup before an upgrade. |
| `upgradePolicy.preUpgradeBackup` | `false` | Back up every database before the image changes (see [Backup before an upgrade](#backup-before-an-upgrade)). Needs `backup.destination`. |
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

An upgrade or a scale-down waits for a running backup or restore (`Upgrading` or `Progressing` has the reason
`WaitingForRun`), and a backup or restore waits for them.

When a new cluster was created with an image that does not exist, correct the image and then delete the pods by hand:
the operator restarts no pod while the cluster has never been available.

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

**Network.** The Jobs must reach port 2480 of the database pods and the S3 endpoint. For a restore the **database pods**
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
- Archives cross the cluster network over plain HTTP, with the root password in a basic-auth header, because the operator
  has no TLS to the database pods yet. The traffic to S3 uses HTTPS unless `endpoint` says `http://`.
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

```sh
kubectl annotate arcadedbcluster demo arcadedb.com/resume-upgrade=true
```

## Status

`kubectl get arcadedbcluster` shows the phase, the leader and the replicas. `status` also carries `members` (per pod:
peer id, leader id, version, capabilities, applied index, lag, ready), `observedGeneration`, `initialPeers`,
`scaleDown` and `upgrade`, and:

| Field | Meaning |
|---|---|
| `activeRun` | The backup or restore that has the cluster now: its kind, name and uid. Absent when there is none. |
| `preUpgrade` | The [backup before an upgrade](#backup-before-an-upgrade): the name of the backup, the image the pods keep, the image they get, the phase (`Backup`, `Paused`, `Ready`, `Started`), and why it is paused. Absent when no upgrade uses one. |
| `lastCompletedImage` | The image that every member ran when the last upgrade, or the creation of the cluster, was complete. |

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
| `Progressing` | A scale is in progress. | `ScalingUp`, `ScalingDown`, `WaitingForLeader`, `WaitingForQuorum`, `WaitingForRun`, `ScaleDeferred`, `AsExpected` |
| `Upgrading` | An upgrade is in progress, paused or waiting. | `UpgradeStarted`, `UpgradingPod`, `TransferringLeader`, `WaitingForQuorum`, `WaitingForScaleDown`, `WaitingForRun`, `WaitingForBackup`, `NeedsThreeMembers`, `Paused`, `AsExpected` |
| `Degraded` | Something needs attention; a Warning Event names it. | `CredentialsMissing`, `Unauthorized`, `BelowMajority`, `PeerUnresolved`, `PeerStillPresent`, `UpgradePaused`, `UpgradeStepTimedOut`, `AsExpected` |
| `BackupFailing` | Scheduled backups have a problem. Absent without a schedule. | see [BackupFailing](#backupfailing) |

## Known limits

The limits of backups are in [their own list](#known-limits-of-backup-and-restore).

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
- No point-in-time recovery, no node replacement, quorum-loss recovery, rollback (phase 3), no OLM (phase 4).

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
