# ArcadeDB Kubernetes operator - phase 2 (backup and restore) design

Scope comes from ArcadeData/arcadedb-operator#1, phase 2. The server part is ArcadeData/arcadedb#15629.
This document records the decisions on top of both. Items marked **(call)** were settled by the author, not by the
maintainer, and are open to correction. Items marked **(corrected)** were changed after approval, during the
implementation; the text says what holds now.

## Intent

An archive that stays on the node that wrote it is lost with the node. Backups must reach object storage, on a
schedule, for every database of every cluster, with a result a person or an alert can read. Restoring must not need a
shell in a pod.

## Goals

- Server: an endpoint to download a backup archive from the node that holds it.
- Operator: `ArcadeDBBackup`, `ArcadeDBBackupSchedule`, `ArcadeDBRestore` (`arcadedb.com/v1alpha1`), S3 and
  S3-compatible storage.
- Condition `BackupFailing` on `ArcadeDBCluster`, metrics and Events.
- `upgradePolicy.preUpgradeBackup` starts working.
- Rebuilding a lost cluster: create a new `ArcadeDBCluster`, then one `ArcadeDBRestore` of a whole backup.

## Non-goals

- The server uploading to S3 itself (#15629 step 2). GCS and Azure native APIs.
- Point-in-time recovery (arcadedb#6115); recovery after majority loss (phase 3, arcadedb#15623).
- Overwriting an existing database on restore: the server's `restore database` refuses it **(call)**.
- Deleting archives from the bucket. Retention belongs to the bucket's lifecycle rules.
- Archives encrypted with an ArcadeDB key **(call)**: use the bucket's server-side encryption.

## Anti-goals

- No exec into pods. No S3 credentials in the database pods, and the operator never reads them.
- A partial result must never look like a success.
- Enabling backups must not restart a database pod.

## Approaches considered

- **A. Uploader sidecar in each database pod**, as arcadedb-helm does. Works on 26.12.1, but puts bucket credentials in
  every database pod, rolls the cluster when enabled or changed, and reports poorly per database.
- **B. Download endpoint plus a Kubernetes Job that copies to S3** - chosen by the maintainer. Database pods stay
  untouched and credentials live only in the Job. Costs a server release and one extra network hop.
- **C. The server uploads to S3.** Shortest path, but adds an S3 client to the server and credentials to its pods.

## Part 1: server (arcadedb#15629 step 1)

`GET /api/v1/server/backups/{database}/{archive}` as specified in the issue: root only, name lookup through
`ServerControlPlane.resolveBackupFile`, bounded-buffer streaming, `Content-Length`, `Range`, SHA-256 as `ETag`, audit
log, OpenAPI entry. Archives being written carry the `.partial` suffix, which the lookup already refuses.

Three additions the operator needs **(call)**:

- The endpoint serves the archives of **the node that is asked** and is never forwarded to the leader.
- `trigger backup` also returns the name of the node that wrote the archive. The command is forwarded to the leader, so
  after a leader change the caller cannot otherwise know which pod to download from.
- `DELETE` on the same path removes the archive from that node. `delete backup` is forwarded to the leader, so it
  cannot clean up an archive left on a former leader.

All are additive; no replicated entry changes. The SHA-256 is kept in a file next to the archive, removed together with
it by delete and retention. An archive without one (written by an older version) is served without the digest.

## Part 2: operator resources

**Destination** (shared type): `bucket`, `prefix`, `region`, `endpoint` (S3-compatible), `forcePathStyle`, and either
`credentialsSecretRef` or `serviceAccountName` (IRSA / workload identity). All references are in the resource's own
namespace.

**`ArcadeDBBackup`**: `clusterRef`, `databases` (empty = all, listed when the run starts), `destination` (default:
`ArcadeDBCluster.spec.backup.destination`). The spec is immutable. Status: phase (`Pending`, `Running`, `Succeeded`,
`PartiallyFailed`, `Failed`), start and end time, and per database: result, size, SHA-256, object key, error.

**`ArcadeDBBackupSchedule`**: `schedule` (cron), `timeZone`, `suspend`, `template` (a backup spec),
`successfulHistoryLimit`, `failedHistoryLimit`. A run is skipped, with an Event, while the previous one is still
running. History limits delete only the Kubernetes objects, never the archives.

**`ArcadeDBRestore`**: `clusterRef`, `source` (exactly one of `backupRef`, or `s3` with a destination and the backup's
full prefix), `databases` (empty = every archive in the source; each entry may have a `targetName`). Immutable, with
the same status shape. The `s3` source needs no `ArcadeDBBackup` object, because those are lost with the namespace.

Object key: `<prefix>/<namespace>/<cluster>/<backup name>-<short uid>/<database>.zip`. The uid keeps a re-created
backup of the same name from overwriting the earlier one.

**The bucket says whether a backup is complete (call).** The first Job writes `run.json` (backup name, cluster, server
version, every database expected) before it triggers anything, so wrong credentials fail with no archive created. Each
archive gets a `<database>.json` (size, SHA-256, time) after its upload is verified. A backup is complete when every
database in `run.json` has one. A restore of the whole source refuses an incomplete one and names what is missing;
listing `databases` explicitly restores the ones that are there. A source without `run.json` needs an explicit list.

## Part 3: how a run works

The operator creates Jobs that run a second command of the operator's own image **(call)**: one image to release and
scan. The Job gets the ArcadeDB password as a mounted file, and the S3 credentials from the Secret or ServiceAccount.
It has no access to the Kubernetes API.

Databases are processed one at a time, so at most one archive per run takes space on the data volume.

Backup, per database:

1. `trigger backup` on the leader's own address, not through the client Service.
2. Download from the node named in the answer and multipart-upload while streaming; nothing is stored in the Job.
3. Compare size and SHA-256 with the server's. Complete the upload only if they match, otherwise abort it.
4. Delete the archive from that node, also when the upload failed or the Job is told to stop. A failed delete is a
   warning in the status, not a failed backup. `leftOnNode` names the pods that have, or may have, an archive
   **(corrected)**: several are possible after a change of leader.

A server may have no SHA-256 for an archive, as it computes it as best effort. Then only the size is compared, and the
status says so **(corrected)**.

Restore, per database: check that the target does not exist, presign a GET URL, run `restore database <target> <url>`
on the leader, and read its progress stream to the end. A target that exists fails that database only, and the others go on.
The server ends a target name at the first space, so a name with one needs a `targetName` **(corrected)**.

**Lost connections (call).** The server finishes an operation even if its client disconnects. The Job therefore waits
until that operation is no longer in progress. For a backup it then takes over the archive that run left (the oldest one
that was not listed before the trigger), or triggers again if there is none. A lost trigger spends one of the two attempts
**(corrected)**.

**A restore whose answer was lost (corrected).** It is a success only if the leader has no operation running on the target
any more, still lists it, and a majority of the members lists it too. A member that still works on the target does not
count. That the target exists is not enough: the leader lists a restored database before it is replicated, and drops it
again when the replication fails. If the leader does not list the target, the restore is tried again. If it lists it without
the confirmation for an hour, the restore is `Failed`, with a message that the server may still finish it.
An answer that says the outcome is unknown (the Raft entry was sent and not confirmed) counts as a lost one.

**Results.** A Job reports through its container termination message, which Kubernetes limits to 4096 bytes, so each Job
handles up to 10 databases and a run uses as many Jobs as it needs, one after the other **(call)**. Job names derive
from the run's uid and an index, so a restarted operator finds them again instead of starting twice. A Job that dies
without a message marks its databases failed.

**Retries.** The Job tries a database twice, then records the failure and moves on. A finished run is never re-run;
create a new object.

**Concurrency (call).** One backup or restore runs per cluster at a time; others wait in `Pending`. A run does not start
while pods are being upgraded or removed, and an upgrade or scale-down waits for a running one, saying so in its
condition. Two exceptions: the pre-upgrade backup goes ahead of waiting runs, and a **paused** upgrade does not block
backups. Every run has a `timeout` (default 12h), and deleting the object cancels it, so nothing waits without limit.

Details that came with the implementation **(corrected)**:

- A run has a finalizer, and gives its claim back only when the pod of its Job has stopped. The wait ends 120 s after the
  deadline of the run, because the worker stops itself at the deadline, also on a node that is lost.
- No new run starts while an upgrade or a scale-down waits for one, so that a queue of runs cannot hold them up.
- A restore whose `backupRef` is not finished stays `Pending` and does not hold back the queue.

**Versions.** Backup needs the server release that ships part 1. On an older server it fails at once with reason
`ServerTooOld`, before triggering anything. Restore works on 26.12.1.

## Part 4: cluster integration

- `spec.backup.destination`: the default for backups of this cluster. It does not touch the pod template.
- `preUpgradeBackup: true` requires it (CEL rule). When the **image** changes, the operator first creates an
  `ArcadeDBBackup` and waits for `Succeeded`. Anything else pauses the upgrade with `Degraded`; the existing
  resume annotation retries the backup. This includes upgrading away from a server too old to back up: the user turns
  the option off for that upgrade. A backup that does not start within `upgradePolicy.stepTimeout` pauses the upgrade too;
  the time that another run or a scale-down takes does not count **(corrected)**.
- The backup belongs to the cluster object. While it is wanted no other run may start, also between its success and the start
  of the upgrade **(corrected)**.
- Until that backup succeeds the StatefulSet keeps its **old pod template**, so a pod that crashes meanwhile comes back
  on the old image. Other template changes made in that window wait too **(call)**.
- Going back to the last image that completed an upgrade, while the current upgrade is unfinished, needs no backup
  **(call)**: a broken new version must not block its own rollback.
- `BackupFailing` is True when, for any schedule of the cluster, the last finished run was not `Succeeded`, or no run
  has succeeded for two schedule intervals. It names the schedule and the databases.
- Metrics per cluster and schedule: last success time, duration, bytes, failed databases. No per-database label
  **(call)**: 50 clusters of 200 tenants would be 10,000 series. Per-database detail is in the status. The last success time
  is 0 when backups have finished and none has succeeded, and there is no series before the first one has finished
  **(corrected)**.

## Constraints and known limits (documented for users)

- TLS between the operator and ArcadeDB is still missing (phase 1), so archives cross the cluster network over plain
  HTTP, with Basic auth. S3 traffic uses HTTPS unless the endpoint says otherwise.
- The server refuses to restore from private addresses. An S3 store inside the cluster needs
  `-Darcadedb.server.restoreImportAllowLocalUrls=true` in `spec.ha.extraArgs`, which also allows `file://` URLs and
  rolls the cluster once. The operator never sets it on its own.
- A backup set is consistent per database, not across databases.
- A backup holds databases only. Users, groups and API tokens are not in it: after a rebuild only the root user exists
  and the others must be created again.
- A Job killed outright (node lost, out of memory) can leave its current archive on the database node. The status says
  so; `delete backup` removes it.
- Dependencies must be Apache-2.0 compatible (AWS SDK for Go v2, a cron parser). RBAC grows only by Jobs and the new
  CRDs. Namespace-scoped install keeps working.

## Testing

- Server: the tests listed in #15629, plus: a follower serves its own archive and is not forwarded, and `trigger
  backup` names the writing node.
- Operator: unit and envtest with a fake ArcadeDB and a fake S3.
- E2E on kind with SeaweedFS (Apache-2.0) **(corrected)**, because Docker Hub has no `minio/minio` image any more: scheduled backup of several databases; restore under a new name; delete the cluster and its
  volumes, then rebuild it from the bucket alone; change the leader between trigger and download; a wrong S3 credential
  sets `BackupFailing` and leaves no archive behind; an incomplete backup is refused as a whole; an upgrade with
  `preUpgradeBackup`, and its rollback.

## Order of work

1. Part 1 in arcadedb. 2. Drivers contract refresh. 3. `ArcadeDBBackup`. 4. `ArcadeDBRestore`.
5. `ArcadeDBBackupSchedule`, `BackupFailing`, metrics. 6. `preUpgradeBackup`. Operator work can start against a
SNAPSHOT image, but is released only after the server release that has part 1.

## Left to the builder

Field names beyond those above, part size, timeouts, requeue intervals, how the server version is detected, how the
digest is computed, metric names.
