# ArcadeDB Operator Phase 1 (MVP) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An `ArcadeDBCluster` custom resource that creates an HA cluster, reports Raft state in its status, scales with membership changes and upgrades leader-aware, installed by its own Helm chart.

**Architecture:** Kubebuilder project, one controller (`ArcadeDBClusterReconciler`) owning a StatefulSet, two Services and a PDB. Pure builder functions render the objects; a pure status function folds pod state and `GET /api/v1/cluster` answers into status; scale-down and upgrade are resumable state machines whose progress lives in `status`. ArcadeDB is reached only through an `ArcadeClient` interface backed by the generated drivers client.

**Tech Stack:** Go 1.26, Kubebuilder v4 layout, controller-runtime v0.25.x, envtest, `github.com/ArcadeData/arcadedb-drivers/go/arcadedb` v0.5.0, kind, Helm 3.

**Spec:** `docs/superpowers/specs/2026-12-18-operator-mvp-design.md` and issue ArcadeData/arcadedb-operator#1.

## Global Constraints

- API group `arcadedb.com`, version `v1alpha1`, kind `ArcadeDBCluster` (`kubebuilder init --domain com`, `create api --group arcadedb`).
- Minimum ArcadeDB server 26.12.1; what the operator calls on a member is decided by that member's advertised capabilities.
- Never exec into pods; ArcadeDB is reached only over HTTP with the root password from a Secret.
- Never force an action that puts the majority at risk; never restart existing members to change the peer list.
- PDB `maxUnavailable: 1` by default; zone spread on by default when `replicas >= 3`.
- Dependencies Apache-2.0 compatible; every Go file carries the Apache-2.0 header.
- Every membership change, leadership transfer and upgrade step emits a Kubernetes Event.

## Review Focus

1. The leader changes by itself mid-upgrade (election): the operator re-reads the leader before every step and never deletes the pod that is the leader at that moment. Test in Task 7.
2. A member's HTTP API times out or refuses: the member is reported `ready: false`, and no membership or upgrade action is taken on stale data. Test in Task 4.
3. The operator restarts mid scale-down or mid-upgrade: it resumes from `status`, and repeating a step is harmless (removing an already removed peer counts as success). Tests in Tasks 6 and 7.
4. `spec.replicas` changes while an upgrade runs: the scale is deferred until the upgrade finishes, with `Progressing` saying so. Test in Task 7.
5. The credentials Secret is missing or the password is wrong: `Degraded` with a message naming the Secret, requeue with backoff, no crash loop. Test in Task 5.

---

### Task 1: Scaffold, CI, CRD types and validation

**Files:**
- Create: Kubebuilder scaffold (`cmd/main.go`, `Makefile`, `config/`, `PROJECT`, `go.mod`), `api/v1alpha1/arcadedbcluster_types.go`, `.github/workflows/ci.yml`, `README.md`
- Test: `api/v1alpha1/arcadedbcluster_validation_test.go` (envtest)

**Interfaces:**
- Produces: `ArcadeDBClusterSpec{Image string; Version string; Replicas int32; Resources corev1.ResourceRequirements; Storage StorageSpec; HA HASpec; CredentialsSecret string; TLS *TLSSpec; Topology TopologySpec; PodDisruptionBudget PDBSpec; UpgradePolicy UpgradePolicy; PVCRetention string /* Retain|Delete, default Retain */}`
- `UpgradePolicy{PreUpgradeBackup bool; PauseOnFailure bool /* default true */; MaxLag int64 /* default 0 */; StepTimeout metav1.Duration /* default 10m */}`
- `ArcadeDBClusterStatus{Phase string; Leader string; Members []MemberStatus; Conditions []metav1.Condition; ObservedGeneration int64; InitialPeers int32; ScaleDown *ScaleDownState; Upgrade *UpgradeState}`
- `MemberStatus{Pod string; PeerID string; Version string; Capabilities []string; AppliedIndex int64; Lag int64; Ready bool}`
- `ScaleDownState{TargetReplicas int32; Removing string /* pod */; Step string}`; `UpgradeState{TargetRevision string; Step string; CurrentPod string; StartedAt metav1.Time}`
- Condition types as constants: `Available`, `Progressing`, `Upgrading`, `Degraded`, `QuorumLost`.

- [ ] **Step 1:** Install Kubebuilder v4 and scaffold. `kubebuilder init --domain com --repo github.com/ArcadeData/arcadedb-operator` then `kubebuilder create api --group arcadedb --version v1alpha1 --kind ArcadeDBCluster --resource --controller`. `make test` passes on the bare scaffold.
- [ ] **Step 2:** Write failing envtest tests: `TestRejectsPreUpgradeBackupInPhase1` (create with `upgradePolicy.preUpgradeBackup: true` -> admission error containing "phase 2"), `TestRejectsZeroReplicas`, `TestRequiresCredentialsSecret`, `TestDefaults` (PDB maxUnavailable 1, PauseOnFailure true, StepTimeout 10m, PVCRetention Retain).
- [ ] **Step 3:** Implement the types with kubebuilder markers: `+kubebuilder:validation:Minimum=1` on Replicas, CEL `XValidation` rule `!self.preUpgradeBackup` with message "preUpgradeBackup arrives in phase 2 (needs ArcadeData/arcadedb#15629)", defaults via `+kubebuilder:default`. Status subresource and printer columns Phase, Leader, Replicas, Age. Run `make manifests generate`.
- [ ] **Step 4:** `make test` -> PASS.
- [ ] **Step 5:** CI workflow: `make lint test` on push and PR, Go module cache, license header check (`addlicense -check`).
- [ ] **Step 6:** Commit.

### Task 2: ArcadeClient over the drivers client

**Files:**
- Create: `internal/arcade/client.go`, `internal/arcade/drivers.go`, `internal/arcade/fake.go`
- Test: `internal/arcade/drivers_test.go`, `internal/arcade/testdata/cluster-status-26.12.1.json`

**Interfaces:**
- Produces:
  - `type Member struct{ PeerID string; IsLeader bool; LeaderID string; RaftState string; AppliedIndex, CommitIndex, LeaderCommitIndex, Lag int64; Capabilities []string; Peers []Peer }`
  - `type Peer struct{ ID, Address, HTTPAddress string; Capabilities []string; Lagging bool }`
  - `type ArcadeClient interface { Status(ctx context.Context, endpoint string) (*Member, error); TransferLeadership(ctx context.Context, endpoint, toPeerID string, timeout time.Duration) error; RemovePeer(ctx context.Context, endpoint, peerID string) error }`
  - `var ErrUnauthorized`, `ErrNotFound` sentinel errors.
  - `func NewDriversClient(user, password string, httpClient *http.Client) ArcadeClient` (wraps `generated.ClientWithResponses`, basic auth via `RequestEditorFn`, a fresh `X-Request-Id` per call).
  - `type Fake struct` with scriptable `Members map[string]*Member`, `Errors map[string]error`, and `Calls []string` recording `"transfer:<endpoint>-><peer>"`, `"remove:<endpoint>:<peer>"` in order.

- [ ] **Step 1:** Write failing tests against `httptest.Server` serving the fixture (capture it from a real 26.12.1 3-node cluster): `TestStatusMapsFields` (PeerID, IsLeader, AppliedIndex, Peers[1].Capabilities), `TestUnauthorizedIsErrUnauthorized` (401), `TestRemovePeerNotFoundIsSuccess` (404 -> nil, Review Focus 3), `TestTransferSendsPeerIDAndTimeout` (body `{"peerId":"x","timeoutMs":30000}`), `TestTimeoutIsError` (server sleeps past the context deadline).
- [ ] **Step 2:** Run -> FAIL.
- [ ] **Step 3:** Implement; `go get github.com/ArcadeData/arcadedb-drivers/go/arcadedb@v0.5.0`. Maps `GetClusterStatus`, `TransferClusterLeadership`, `RemoveClusterPeer` only.
- [ ] **Step 4:** Run -> PASS.
- [ ] **Step 5:** Commit.

### Task 3: Resource builders

**Files:**
- Create: `internal/resources/statefulset.go`, `services.go`, `pdb.go`, `labels.go`
- Test: `internal/resources/*_test.go`

**Interfaces:**
- Produces: `func StatefulSet(c *v1alpha1.ArcadeDBCluster) *appsv1.StatefulSet`, `func HeadlessService(c) *corev1.Service`, `func ClientService(c) *corev1.Service`, `func PDB(c) *policyv1.PodDisruptionBudget`, `func PodEndpoint(c, ordinal int32) string` (`http://<name>-<i>.<name>-headless.<ns>.svc:2480`), `func Labels(c) map[string]string`.

- [ ] **Step 1:** Write failing tests:
  - `TestPodTemplateUnchangedByReplicas`: build at replicas 3 and 5 with `status.InitialPeers=3`, assert pod templates are deep-equal (anti-goal: no restart on scale).
  - `TestServerListFromInitialPeers`: args contain `-Darcadedb.ha.serverList=` with exactly 3 hosts and `-Darcadedb.ha.k8s=true`, `-Darcadedb.ha.enabled=true`, `-Darcadedb.server.readinessRequiresHA=true`.
  - `TestUpdateStrategyIsOnDelete`.
  - `TestZoneSpreadOnlyFromThree`: replicas 3 has a `topology.kubernetes.io/zone` spread constraint, replicas 1 has none, `topology.zoneSpread: false` disables it.
  - `TestPDBMaxUnavailableOne`.
  - `TestRootPasswordFromSecretFile`: the Secret is mounted and `-Darcadedb.server.rootPasswordPath` points at it; no password in args or env.
- [ ] **Step 2:** Run -> FAIL.
- [ ] **Step 3:** Implement. The server arguments mirror arcadedb-helm `templates/statefulset.yaml` (server name from `$(HOSTNAME)`, `ha.k8sSuffix`, `ha.raftPort`, database/backup directories on the PVC). `UpdateStrategy: OnDelete` so the operator alone decides the order pods restart in.
- [ ] **Step 4:** Run -> PASS. Commit.

### Task 4: Status aggregation

**Files:**
- Create: `internal/status/compute.go`
- Test: `internal/status/compute_test.go`

**Interfaces:**
- Consumes: `arcade.Member`, `v1alpha1.MemberStatus`.
- Produces: `type Observation struct{ Pod corev1.Pod; Member *arcade.Member; Err error }` and `func Compute(c *v1alpha1.ArcadeDBCluster, obs []Observation, now time.Time) v1alpha1.ArcadeDBClusterStatus` (keeps `ScaleDown`, `Upgrade`, `InitialPeers` from the input status). Version = image tag of the pod's container.

- [ ] **Step 1:** Write failing table tests: all healthy -> `Available=True`, Leader set, Phase `Running`; one member `Err` -> that member `Ready=false`, `Available` stays True with majority (Review Focus 2); no member reports a leader -> `QuorumLost=True`, `Available=False`; two of three errors -> `QuorumLost=True`; lag computed as `LeaderCommitIndex - AppliedIndex`; members sorted by pod ordinal.
- [ ] **Step 2:** Run -> FAIL. **Step 3:** Implement. **Step 4:** Run -> PASS. Commit.

### Task 5: Reconciler: create, own, report

**Files:**
- Modify: `internal/controller/arcadedbcluster_controller.go`, `cmd/main.go`
- Create: `internal/controller/metrics.go`
- Test: `internal/controller/create_test.go` (envtest + `arcade.Fake`)

**Interfaces:**
- Consumes: Tasks 2-4.
- Produces: `type ArcadeDBClusterReconciler struct{ client.Client; Scheme *runtime.Scheme; Recorder record.EventRecorder; Arcade func(user, password string) arcade.ArcadeClient; Endpoint func(c *v1alpha1.ArcadeDBCluster, ordinal int32) string; Now func() time.Time }`; metrics `arcadedb_operator_actions_total{action}`, `arcadedb_operator_reconcile_errors_total`, `arcadedb_operator_upgrade_step_seconds{step}` registered on controller-runtime's registry.

- [ ] **Step 1:** Write failing tests: `TestCreatesOwnedObjects` (StatefulSet, both Services, PDB with owner references; `status.InitialPeers` set once to `spec.replicas` and never changed afterwards); `TestStatusFromFake` (fake returns leader on pod-0 -> `status.leader == "<name>-0"`, `observedGeneration` set); `TestMissingSecretIsDegraded` (no Secret -> `Degraded=True`, message names the Secret, result requeues, no panic; Review Focus 5); `TestUnauthorizedIsDegraded`.
- [ ] **Step 2:** Run -> FAIL.
- [ ] **Step 3:** Implement: create-or-update of the owned objects (`controllerutil.CreateOrUpdate`, but never write `Replicas` or the pod template during a scale-down/upgrade, Tasks 6 and 7 own those), read the Secret, observe every pod in parallel with a 5s timeout each, `status.Compute`, `Status().Update`. Requeue every 15s while not `Available`, 60s otherwise. RBAC markers: statefulsets, pods (get/list/watch/delete), persistentvolumeclaims, services, poddisruptionbudgets, secrets (get), events, leases.
- [ ] **Step 4:** Run -> PASS. Commit.

### Task 6: Scaling with membership

**Files:**
- Create: `internal/controller/scale.go`
- Test: `internal/controller/scale_test.go`

**Interfaces:**
- Consumes: `status.ScaleDown`, `arcade.ArcadeClient`.
- Produces: `func (r *ArcadeDBClusterReconciler) reconcileScale(ctx, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet) (done bool, err error)`; annotation `arcadedb.com/force-scale-down: "true"`.

Scale up sets StatefulSet replicas; new pods join through `ha.k8s`; `Progressing=True` until each new member reports `Ready`. Scale down, highest ordinal first, one pod at a time, steps persisted in `status.scaleDown.step`: `TransferLeader` (only if the pod being removed is the leader; target = lowest ordinal ready follower) -> `RemovePeer` (on the leader's endpoint) -> `ShrinkStatefulSet` (replicas - 1) -> `HandlePVC` (delete when `PVCRetention: Delete`).

- [ ] **Step 1:** Write failing tests:
  - `TestScaleUpDoesNotTouchExistingPods`: 3 -> 5, pod template generation unchanged, replicas 5, no fake calls.
  - `TestScaleDownOrder` (test `Endpoint` returns the pod name; fake peer IDs equal pod names): 5 -> 3 with the leader on pod-4: fake `Calls` equal `["transfer:pod-4->pod-0", "remove:pod-0:pod-4", "remove:pod-0:pod-3"]`, and StatefulSet replicas only decrease after the matching `remove`.
  - `TestScaleDownBelowMajorityRefused`: 5 -> 2 without annotation -> no calls, `Degraded` message "below a majority of 5 voters"; with the annotation it proceeds.
  - `TestScaleDownResumesAfterRestart`: status pre-set to `{Removing: pod-4, Step: ShrinkStatefulSet}` -> no `remove` call repeated, replicas shrink (Review Focus 3).
  - `TestPVCDeletedOnlyWithDeletePolicy`.
- [ ] **Step 2:** Run -> FAIL. **Step 3:** Implement. Each step emits an Event and increments `actions_total`. **Step 4:** Run -> PASS. Commit.

### Task 7: Ordered, leader-aware upgrade

**Files:**
- Create: `internal/controller/upgrade.go`
- Test: `internal/controller/upgrade_test.go`

**Interfaces:**
- Consumes: `status.Upgrade`, `arcade.ArcadeClient`, StatefulSet `UpdateRevision` vs pod `controller-revision-hash` label.
- Produces: `func (r *ArcadeDBClusterReconciler) reconcileUpgrade(ctx, c, sts) (done bool, err error)`; annotation `arcadedb.com/resume-upgrade: "true"` clears a paused upgrade.

A pod is outdated when its revision hash differs from `sts.Status.UpdateRevision`. Loop, one action per reconcile, the leader re-read before each action: pick the outdated follower with the highest ordinal -> delete the pod -> wait until it is Ready, reports a leader, `Lag <= MaxLag` and non-empty `Capabilities`. When only the leader is outdated: `TransferLeadership` to an upgraded follower with the lowest lag -> wait until the leader moved -> delete the old leader's pod -> wait as above. Any wait past `StepTimeout`: `Degraded=True`, `Upgrading=True` with reason `Paused`, no further deletes until the resume annotation or a new revision.

- [ ] **Step 1:** Write failing tests:
  - `TestUpgradeOneLeaderChange`: 3 members, leader pod-1: deletion order pod-2, pod-0, then `transfer` to an upgraded peer, then pod-1; exactly one `transfer` call.
  - `TestLeaderMovedByElectionIsNeverDeleted`: fake switches the leader to the next follower before its deletion -> the operator skips it and deletes another follower (Review Focus 1).
  - `TestWaitsForCatchUp`: upgraded pod Ready but `Lag > MaxLag` -> no next deletion.
  - `TestStepTimeoutPauses`: `Now` past `StartedAt + StepTimeout` -> `Degraded`, no deletes; resume annotation -> continues.
  - `TestReplicasChangeDeferredDuringUpgrade`: spec 3 -> 5 mid-upgrade -> StatefulSet replicas stay 3, `Progressing` message "scale deferred until upgrade completes" (Review Focus 4).
  - `TestUpgradeResumesAfterRestart`: status `{Step: WaitReady, CurrentPod: pod-2}` -> no deletion repeated (Review Focus 3).
- [ ] **Step 2:** Run -> FAIL. **Step 3:** Implement; record `upgrade_step_seconds`. **Step 4:** Run -> PASS. Commit.

### Task 8: Operator Helm chart and namespace-scoped mode

**Files:**
- Create: `charts/arcadedb-operator/` (Chart.yaml, values.yaml, templates for CRDs, Deployment, ServiceAccount, ClusterRole/Role + bindings, metrics Service), `charts/arcadedb-operator/tests/*_test.yaml` (helm-unittest), `hack/sync-chart-crds.sh`
- Modify: `cmd/main.go` (`WATCH_NAMESPACE` -> `cache.Options.DefaultNamespaces`), `.github/workflows/ci.yml`

- [ ] **Step 1:** Write failing helm-unittest tests: `watchNamespace` set -> `Role` + `RoleBinding` and no `ClusterRole`, env `WATCH_NAMESPACE`; unset -> `ClusterRole`; CRDs in the chart equal `config/crd/bases` (CI runs `hack/sync-chart-crds.sh` and `git diff --exit-code`).
- [ ] **Step 2:** Run `helm unittest charts/arcadedb-operator` -> FAIL. **Step 3:** Implement. **Step 4:** Run -> PASS; `helm lint` clean. Commit.

### Task 9: End-to-end on kind

**Files:**
- Create: `test/e2e/e2e_test.go`, `test/e2e/writeload.go`, `.github/workflows/e2e.yml`

- [ ] **Step 1:** Write the e2e scenarios (build tag `e2e`, cluster from `kind create cluster` with 3 worker nodes labelled into 3 zones, operator installed from the chart with the locally built image):
  - `TestCreateThreeMembers`: `Available` within 5 min, 3 members, one leader.
  - `TestScaleUpAndDown`: under write load, 3 -> 5 -> 3: no existing pod restarted on scale-up (pod UIDs unchanged), 3 peers in `GET /api/v1/cluster` after, every acknowledged write readable.
  - `TestUpgrade`: 26.12.1 -> the `arcadedata/arcadedb` nightly image (until 27.1.1 is released): every member upgraded, exactly one leader change (count `Leader` transitions in status and Events), no acknowledged write lost.
  - `TestKillTwoOfThree`: delete two pods with `--grace-period=0` and block their restart (scale the node down): `QuorumLost=True`, no operator action Events.
- [ ] **Step 2:** Run `make test-e2e` locally -> PASS (needs Tasks 1-8).
- [ ] **Step 3:** `e2e.yml` on PR and nightly, kind + `helm install`. Commit.

---

Out of this plan, tracked as follow-up issues to file when phase 1 merges: phase 2 backup/restore CRDs (blocked on ArcadeData/arcadedb#15629), node replacement and quorum recovery (ArcadeData/arcadedb#15623), publishing the operator chart into the `helm.arcadedb.com` index, OLM bundle.
