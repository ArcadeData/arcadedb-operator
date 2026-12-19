# Operator Backup and Restore Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Back up every database of an `ArcadeDBCluster` to S3 on demand, on a schedule and before an upgrade, and restore from there, including into a new cluster.

**Architecture:** Controllers create Jobs that run a second command of the operator image. The Job moves the data: it triggers on the leader, streams the archive from the pod that wrote it to S3, and reports through its termination message. Runs and topology changes exclude each other through one claim in the `ArcadeDBCluster` status.

**Tech Stack:** Go 1.26, controller-runtime, AWS SDK for Go v2, robfig/cron v3, envtest, gomega, kind, MinIO.

**Spec:** `docs/superpowers/specs/2026-12-19-backup-restore-design.md`. **Depends on** the server endpoint (ArcadeData/arcadedb#15629) in the 27.1.1-SNAPSHOT image.

## Global Constraints

- Never exec into pods. The operator never reads the S3 Secret; the Job has no Kubernetes API access (`automountServiceAccountToken: false`).
- No S3 setting reaches the database pods; setting `spec.backup` leaves the pod template byte-identical.
- A partial result never reads as a success.
- Minimum server: 26.12.1 for restore, 27.1.1 (snapshots included) for backup, otherwise reason `ServerTooOld` before any trigger.
- Termination message at most 4096 bytes; at most 10 databases per Job; Jobs of a run are sequential; two attempts per database; run `timeout` default 12h.
- Object key: `<prefix>/<namespace>/<cluster>/<backup name>-<first 8 of uid>/<database>.zip`, with `run.json` and `<database>.json` beside it.
- Passwords, S3 keys and presigned URLs never appear in args, logs, Events, status or errors.
- CEL validation only, no webhooks. Namespace-scoped install renders no cluster-scoped object. Apache-2.0 compatible dependencies.
- Status writes are optimistic, decisions use uncached reads, and side effects are safe to repeat, as in phase 1.

## Review Focus

- The leader changes between trigger and download: the archive comes from the pod named in the answer.
- A database is dropped between listing and its turn: that database is `Failed`, the rest continue.
- Database names with characters that are special in an S3 key or URL (space, `+`, `%`, non-ASCII) back up and restore under the same name.
- The operator restarts mid-run: no second Job for the same chunk, and the run finishes.
- The S3 endpoint accepts the connection and then stalls: the run ends by its timeout and the claim is released.

---

### Task 1: API types

**Files:** Create `api/v1alpha1/backup_types.go`, `restore_types.go`, `backupschedule_types.go`; modify `arcadedbcluster_types.go`; test `api/v1alpha1/backup_validation_test.go`; regenerate CRDs, deepcopy and the chart copy.

**Interfaces - Produces:**
- `S3Destination{Bucket, Prefix, Region, Endpoint string; ForcePathStyle bool; CredentialsSecretRef, ServiceAccountName string}`; the Secret keys are `accessKeyId`, `secretAccessKey`, optional `sessionToken`
- `ArcadeDBBackupSpec{ClusterRef string; Databases []string; Destination *S3Destination; Timeout metav1.Duration}`
- `ArcadeDBRestoreSpec{ClusterRef string; Source RestoreSource; Databases []RestoreDatabase{Name, TargetName}; Timeout}`; `RestoreSource{BackupRef string; S3 *S3Source{S3Destination; Path string}}`
- `RunStatus{Phase; StartTime, EndTime *metav1.Time; Location string; Databases []DatabaseResult; Conditions}` embedded in both; `DatabaseResult{Name, TargetName, Result, SHA256, Key, Message string; Size int64; LeftOnNode string}`; phases `Pending Running Succeeded PartiallyFailed Failed`
- `ArcadeDBBackupScheduleSpec{Schedule, TimeZone string; Suspend bool; Template ArcadeDBBackupSpec; SuccessfulHistoryLimit, FailedHistoryLimit *int32}` (defaults 3 and 3)
- `ArcadeDBClusterSpec.Backup *BackupDefaults{Destination S3Destination}`; `ArcadeDBClusterStatus.ActiveRun *RunRef{Kind, Name string; UID types.UID}`; condition `BackupFailing`

- [ ] **Step 1: Failing validation tests:** the specs of backup and restore are immutable; exactly one of `credentialsSecretRef` / `serviceAccountName`; exactly one of `backupRef` / `s3`; duplicate restore targets rejected; `preUpgradeBackup: true` rejected without `spec.backup` and accepted with it (replaces `TestRejectsPreUpgradeBackupInPhase1`)
- [ ] **Step 2: Run `go test ./api/...`, expect FAIL. Step 3: Implement and run `make manifests generate` and `hack/sync-chart-crds.sh`. Step 4: Expect PASS. Step 5: Commit** `feat(api): backup, restore and schedule resources`

### Task 2: ArcadeDB calls

**Files:** Modify `internal/arcade/client.go`, `drivers.go`, `fake.go`; test `internal/arcade/backup_test.go`.

**Interfaces - Produces**, as a new interface `BackupClient` beside `ArcadeClient`:
- `ServerVersion(ctx, endpoint) (string, error)`; `ListDatabases(ctx, endpoint) ([]string, error)`
- `ListArchives(ctx, endpoint, db) ([]Archive, error)`; `TriggerBackup(ctx, endpoint, db) (Archive, error)`; `Archive{FileName, Server, SHA256 string; Size int64}`
- `OpenArchive(ctx, endpoint, db, file) (io.ReadCloser, int64, error)`; `DeleteArchive(ctx, endpoint, db, file) error` (404 is success)
- `Restore(ctx, endpoint, db, url string, progress func(string)) error`: nil only after the stream's success message
- `ErrInProgress`, `ErrConnectionLost` (the request was sent and no answer arrived), `ErrUnsupported`

- [ ] **Step 1: Failing tests** against `httptest`: request and answer of each call; a stream that ends without a result gives `ErrConnectionLost`; a server error event gives its message; no error string contains the URL query; a database name with a space and `%` is escaped once
- [ ] **Step 2: FAIL. Step 3: Implement.** Use the generated client where the released contract has the call, and raw requests through its HTTP client for the archive path. Long calls have no client timeout, only the context's. **Step 4: PASS. Step 5: Commit** `feat(arcade): backup and restore calls`

### Task 3: Object store

**Files:** Create `internal/objectstore/store.go`, `s3.go`, `fake.go`; test `s3_test.go`. Modify `go.mod`.

**Interfaces - Produces:** `Store` with `PutStream(ctx, key string, r io.Reader, verify func() error) error` (completes the multipart upload only if `verify` returns nil, otherwise aborts it), `PutJSON`, `GetJSON`, `Stat(ctx, key) (int64, error)`, `List(ctx, prefix) ([]string, error)`, `PresignGet(ctx, key, ttl) (string, error)`; `NewS3(ctx, Config)`, which uses static credentials from files when given and the SDK's default chain otherwise; `Key(prefix, namespace, cluster, run, db, ext string) string`.

- [ ] **Step 1: Failing tests** against an `httptest` S3: a failed `verify`, a reader error and a cancelled context each abort and never complete; memory stays bounded by the part size for a 300 MB stream (count the bytes buffered); special characters survive `Key`, `List` and `PresignGet`
- [ ] **Step 2: FAIL. Step 3: Implement.** The part size grows with the known archive size, to stay under 10,000 parts. **Step 4: PASS. Step 5: Commit** `feat(objectstore): stream archives to S3`

### Task 4: The backup worker

**Files:** Create `internal/worker/worker.go`, `backup.go`, `result.go`; modify `cmd/main.go` (first argument `worker` selects it); test `internal/worker/backup_test.go`.

**Interfaces:**
- Consumes: `BackupClient`, `ArcadeClient.Status` (to find the leader), `Store`.
- Produces: `Config` (JSON, path in `WORKER_CONFIG`): mode, member endpoints by pod name, run location, all expected databases, offset, limit; `Report{Items []Item; Total int}` with `Encode() []byte` (at most 4096 bytes, shortening messages only) and `DecodeReport`; `RunBackup(ctx, Config, ...) Report`.

- [ ] **Step 1: Failing tests** with the fakes:

```go
func TestWritesRunJSONBeforeAnyTrigger(t *testing.T)            // PutJSON fails: zero triggers
func TestDownloadsFromTheNodeThatWroteTheArchive(t *testing.T)  // leader changes after the trigger
func TestDigestMismatchIsNotUploadedAndIsRetriedOnce(t *testing.T)
func TestArchiveIsDeletedAfterSuccessFailureAndSIGTERM(t *testing.T)
func TestFailedDeleteIsReportedNotFatal(t *testing.T)           // LeftOnNode set, result Succeeded
func TestLostConnectionAdoptsTheArchive(t *testing.T)           // oldest archive not listed before; one trigger only
func TestLostConnectionWithoutArchiveTriggersAgain(t *testing.T)
func TestOneFailedDatabaseDoesNotStopTheOthers(t *testing.T)
func TestReportOfTenLongFailuresFitsTheLimit(t *testing.T)      // 10 names of 128 characters, 10 KB messages
```

- [ ] **Step 2: FAIL. Step 3: Implement.** Hash while streaming and compare size and SHA-256 in `verify`. The exit code is 0 whenever a report was written. **Step 4: PASS. Step 5: Commit** `feat(worker): back up databases to S3`

### Task 5: `ArcadeDBBackup` controller

**Files:** Create `internal/controller/backup_controller.go`, `run.go` (shared by backup and restore), `internal/resources/job.go`; modify `scale.go`, `upgrade.go`, `cmd/main.go`, the chart (`OPERATOR_IMAGE` env, Jobs and ConfigMaps RBAC); test `backup_controller_test.go`, `internal/resources/job_test.go`.

**Interfaces - Produces:**
- `resources.WorkerJob(run RunInfo, index int, image string) (*batchv1.Job, *corev1.ConfigMap)`: name `<run>-<first 8 of uid>-<index>` within 63 characters, `backoffLimit: 0`, restricted security context, `activeDeadlineSeconds` from the time left, owned by the run
- `claimRun(ctx, cluster, ref) (bool, error)` and `releaseRun(ctx, cluster, ref) error`, optimistic writes of `status.activeRun`
- `reconcileRun(ctx, run Run) (ctrl.Result, error)`: claim, next Job, collect the report, finish, release

- [ ] **Step 1: Failing envtest tests:** 25 databases make three sequential Jobs; results land in status; `PartiallyFailed` when one fails; a Job that died without a message fails its databases; a restarted reconciler creates no second Job; a 26.12.1 server gives `ServerTooOld` with no Job; a second run of the cluster stays `Pending` and then starts, oldest first; scale-down and upgrade wait while `activeRun` is set and say so; a run waits for an active upgrade but not for a paused one; deleting a running backup removes the Job and the claim; a claim whose run no longer exists is released; the timeout fails the run; the database pod template is unchanged by `spec.backup`
- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS, with the whole phase 1 controller suite. Step 5: Commit** `feat(controller): run backups as Jobs`

### Task 6: Restore

**Files:** Create `internal/worker/restore.go`, `internal/controller/restore_controller.go`; tests beside them.

**Interfaces:** Consumes Tasks 2 to 5. Produces `RunRestore(ctx, Config, ...) Report`. Without an explicit list the worker reads `run.json` and sets `Report.Total`, from which the controller derives the number of Jobs.

- [ ] **Step 1: Failing tests**

```go
func TestWholeRestoreRefusesAnIncompleteBackup(t *testing.T)  // names the missing databases; zero restores
func TestExplicitListRestoresFromAnIncompleteBackup(t *testing.T)
func TestSourceWithoutRunJSONNeedsAList(t *testing.T)
func TestExistingTargetFailsBeforeRestore(t *testing.T)
func TestLostConnectionIsSuccessWhenTheTargetAppears(t *testing.T)
func TestLostConnectionRetriesWhenItDoesNot(t *testing.T)
func TestPrivateAddressRefusalNamesTheSetting(t *testing.T)   // message mentions restoreImportAllowLocalUrls
```

  envtest: restore from a `backupRef`, from `s3` with no backup object, with a `targetName`; runs on a 26.12.1 server
- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Step 5: Commit** `feat: restore databases from S3`

### Task 7: Schedules, `BackupFailing`, metrics

**Files:** Create `internal/controller/backupschedule_controller.go`; modify `metrics.go`, `arcadedbcluster_controller.go`; test `backupschedule_test.go`.

**Interfaces - Produces:** backups named `<schedule>-<unix minute>`; schedule status `lastScheduleTime`, `lastSuccessfulTime`, `active`; metrics `arcadedb_operator_backup_last_success_timestamp_seconds`, `..._duration_seconds`, `..._bytes`, `..._failed_databases`, labels `namespace, cluster, schedule`.

- [ ] **Step 1: Failing tests** with a fake clock: one run per due time; a restart does not repeat one; after downtime only the latest missed run starts; skip with an Event while the previous run is active; time zone and suspend; history limits delete finished objects only; `BackupFailing` is True after a `PartiallyFailed` run and after two intervals without a success, names the schedule and databases, and clears on success; the metrics of a deleted schedule disappear
- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS. Step 5: Commit** `feat: scheduled backups, BackupFailing and metrics`

### Task 8: `preUpgradeBackup`

**Files:** Modify `internal/controller/upgrade.go`, `arcadedbcluster_controller.go` (`applyOwned`), `arcadedbcluster_types.go` (`status.preUpgrade{Image, BackupName}`, `status.lastCompletedImage`); test `preupgrade_test.go`.

- [ ] **Step 1: Failing envtest tests:** the StatefulSet template keeps the old image until the backup is `Succeeded`, also across reconciles and when other template fields change; the backup runs ahead of `Pending` ones; a failed backup pauses with `Degraded`, and the resume annotation creates a new one; a change of resources only takes no backup; going back to `lastCompletedImage` while the upgrade is unfinished takes none; changing the image again while the backup runs keeps that backup; turning the option off releases the upgrade
- [ ] **Step 2: FAIL. Step 3: Implement. Step 4: PASS, with the phase 1 upgrade suite. Step 5: Commit** `feat: take a backup before an upgrade`

### Task 9: E2E and user documentation

**Files:** Create `test/e2e/backup_test.go`, `test/e2e/minio.yaml`; modify `hack/e2e-setup.sh`, `.github/workflows/e2e.yml`, `README.md`, chart `NOTES.txt`.

- [ ] **Step 1: Write the e2e tests** (MinIO in its own namespace; clusters set `restoreImportAllowLocalUrls` in `extraArgs`):

```go
func TestScheduledBackupAndRestoreUnderANewName(t *testing.T)  // 3 databases, record counts match, no archive left on any pod
func TestRebuildFromTheBucketAlone(t *testing.T)               // delete cluster, PVCs and backup objects; new cluster; s3 source
func TestWrongCredentialsSetBackupFailing(t *testing.T)        // and no archive left on any pod
func TestLeaderChangeDuringABackup(t *testing.T)
func TestPreUpgradeBackupAndUpgrade(t *testing.T)              // between two images that both have the endpoint
```

- [ ] **Step 2: Run `make test-e2e`, expect PASS for these and all phase 1 tests**
- [ ] **Step 3: README:** the three resources with one example each, IAM permissions, bucket lifecycle rules, and every known limit in the spec
- [ ] **Step 4: Commit** `test(e2e): backup and restore with MinIO`

## After the last task

- `make test`, `go test ./... -race`, `make lint`, `helm lint`, `helm unittest`, `make manifests generate` and `hack/sync-chart-crds.sh` with a clean tree.
- Bump the Go drivers module once a release contains the endpoint, and drop the raw archive requests.
