# Node Replacement Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** With `spec.nodeReplacement.enabled`, a member whose volume was on a node that is gone gets an empty volume on another node and resyncs, without a person and without risk to the data that is left.

**Architecture:** `internal/replacement` decides without I/O: is the volume lost, may a replacement start, does the template hold still. `internal/controller/replace.go` does the I/O in two places: detection and start in one status write before `gateUpgrade`, and the steps after the members were observed, before scale and upgrade. All progress is in `status.lostMembers` and `status.nodeReplacement`.

**Tech Stack:** Go 1.26, controller-runtime, Ginkgo/envtest, plain `testing` with Gomega, Helm with helm-unittest, kind for e2e.

**Spec:** `docs/superpowers/specs/2026-12-24-node-replacement-design.md`, called "the design" here. Read it with the plan: the tasks point to its sections and do not repeat them.

## Global Constraints

- Branch `feat/node-replacement`, from a `main` that has the fix of #38 (PR #39). No attribution lines in commit messages.
- With `enabled: false` (the default) the operator reads no nodes, volumes or claims, and reports nothing. No existing cluster sees a change of its pod template; `TestPlainTemplateIsUnchanged` stays as it is.
- Never force-delete a pod, never call the peer removal with `force`, never delete a PersistentVolume.
- Claims are deleted with the recorded uid as a precondition, pods with uid and `resourceVersion`.
- Each step is in the status before it is acted on. The write that starts a replacement ends the reconcile.
- Any read that fails, also for a missing permission, means "not known": nothing starts, and a running replacement waits.
- Nodes are listed as `metav1.PartialObjectMetadataList`. Nodes, volumes, claims and pods are read through `r.reader()`.
- `gracePeriod`: default `10m`, at least `1m`. The other limit is `upgradePolicy.stepTimeout`; there is no new setting for it.
- `status.currentRevision` of the StatefulSet is never used.
- After a change of types or markers: `make manifests generate && hack/sync-chart-crds.sh`. Before each commit: `make test` and `GOTOOLCHAIN=go1.26.0 make lint`.

## Decisions that the design leaves open

1. **From the review of the design (PR #35).** (a) "Every other member runs the update revision" is stored as `othersUpdated` in the `lostMembers` entry, and in `nodeReplacement` too, as the entry goes at the point of no return. While it cannot be known the last answer stays, and without an answer the template holds. (b) `status.upgrade.frozen` records that the step clock stands still. When it ends, for whatever reason, the same write sets `startedAt` to now. A paused upgrade is never marked, as a new `startedAt` would end its pause. (c) `clusterAtWork` counts a lost member for as long as `replacement.Engaged` holds the backup back.
2. **The start is decided on the stored conditions and members**, because it comes before the observation. `RemovePeer` decides again on what the leader says.
3. **A StatefulSet that is missing**: detection changes nothing, and nothing starts or goes on until it is back.
4. **A volume must also be bound to the claim** (`spec.claimRef.uid`), or it proves nothing about the member.

## Review Focus

1. **A volume bound to a zone, or to no node (cloud disks, NFS)**: the common setup. Expected: never lost, no `Degraded`, also when its zone has no node. (Tasks 2 and 5)
2. **The user deletes the PVC by hand during the grace period**, as the runbook of today says. Expected: the entry goes and nothing is replaced on top of it. (Task 5)
3. **A finalizer of somebody else keeps the claim**: expected: `NodeReplacementTimedOut` that names the claim, the pod stays, and it goes on once the claim is gone. (Task 7)
4. **The lost member never joined** (its node died right after a scale-up): the leader does not list it. Expected: `RemovePeer` is over at once, without a call. (Task 6)
5. **`gracePeriod` is changed while a member is lost**: expected: the new value counts from the same `since`. (Task 5)

## Files

| File | Responsibility |
|---|---|
| `api/v1alpha1/nodereplacement_types.go` | The spec and status types |
| `internal/replacement/{loss,decide}.go` | Is the volume lost; may it start, does the template hold. Pure. |
| `internal/controller/replace.go` | Detection, start, steps, conditions, Events |
| `internal/controller/peer.go` | Removal of a peer through the leader, taken out of `scale.go` |
| `internal/controller/{scale,upgrade,preupgrade,security,fullrestart,run_claim}.go` | Wait for a replacement, or go on without it |
| `hack/sync-chart-crds.sh`, `charts/arcadedb-operator/` | The rules for nodes and volumes, on their own |
| `internal/controller/{replace,replace_changes}_test.go` | envtest: the steps; the interplay with other changes |
| `test/e2e/zz_node_test.go` | e2e. The name makes it run last, as it stops a node. |

---

### Task 0: What the last review of #39 left open

**Files:** Modify `internal/controller/token.go`. Test: `internal/controller/token_test.go`.

- [ ] **Step 1: Write the failing spec** "does not count a pod that a scale-down left behind when somebody raises the replicas of the StatefulSet": `leaveBehind(withArg(argB))`, then `replicas: 2` on the StatefulSet alone, one reconcile. The template keeps `argB`, and there is no Event `ClusterTokenRestored`.
- [ ] **Step 2: Write the spec that is missing** "scales up over a pod that is still being deleted with the token in use": two members on `argA`, pod 1 held by `holdDeletion`, down to 1 with `arcadedb.com/force-scale-down`, back to 2 with the same token. The StatefulSet has 2 replicas while the pod is still being deleted. It passes without a change; check that it fails when the comparison of the token arguments is taken out of `leftBehind`.
- [ ] **Step 3: Run** `go test ./internal/controller/ -ginkgo.focus='left behind|still being deleted with the token in use'`. Expected: the first spec FAILS, the second passes.
- [ ] **Step 4: Implement**: before `podTokenArgs` in `restoreTokenArgs`, also drop the pods that are being deleted and have an ordinal at or above `spec.replicas`. Pods that are being deleted below it still count.
- [ ] **Step 5: Run the specs of `token_test.go`.** Expected: PASS.
- [ ] **Step 6: Commit** `fix: a left-behind pod does not count when the replicas of the StatefulSet are raised by hand`.

### Task 1: API

**Files:** Create `api/v1alpha1/nodereplacement_types.go`; modify `api/v1alpha1/arcadedbcluster_types.go`, `internal/status/compute.go`, generated files. Test: the CRD validation tests in `api/v1alpha1/`, `internal/status/compute_test.go`.

**Interfaces - Produces:**

```go
type NodeReplacementSpec struct {
	Enabled     bool            `json:"enabled,omitempty"`
	GracePeriod metav1.Duration `json:"gracePeriod,omitzero"` // default "10m"; CEL: duration(self) >= duration('1m')
}
type LostMember struct {
	Pod, Node     string
	Since         metav1.Time
	BlockedSince  metav1.Time // omitzero, as DroppedAt
	DroppedAt     metav1.Time
	OthersUpdated *bool       // nil: not known yet
}
type LostClaim struct { Name string; UID types.UID; Volume string }
type NodeReplacementState struct {
	Pod, Node, NodeKey string
	Step               string // enum RemovePeer;DeleteVolumes;DeletePod;WaitForMember
	StartedAt          metav1.Time
	Claims             []LostClaim
	PodUID             types.UID
	TimedOut           bool
	OthersUpdated      *bool
}
```

`ArcadeDBClusterSpec.NodeReplacement *NodeReplacementSpec`; `ArcadeDBClusterStatus.LostMembers []LostMember` (list map key `pod`) and `.NodeReplacement *NodeReplacementState`; `UpgradeState` gets `Frozen bool`, `PausedFor []string` (set), `Resumes bool`. Constants `ReplaceRemovePeer = "RemovePeer"`, `ReplaceDeleteVolumes`, `ReplaceDeletePod`, `ReplaceWaitForMember`. JSON names as in the design, camel case of the Go names otherwise.

- [ ] **Step 1: Write the failing tests.** CRD: `TestNodeReplacementGracePeriod` accepts `1m`, refuses `59s`, and reads back `10m0s` for `nodeReplacement: {enabled: true}`. `TestComputeKeepsNodeReplacement`: both status fields come out of `Compute` as they went in.
- [ ] **Step 2: Run them**: `go test ./api/v1alpha1/ ./internal/status/ -run 'NodeReplacement'`. Expected: FAIL, the types do not exist.
- [ ] **Step 3: Add the types**, copy both fields in `Compute`, give `pvcRetention` the sentence of the design about the exception to `Retain`, and generate.
- [ ] **Step 4: Run them again, and `go test ./internal/resources/`.** Expected: PASS.
- [ ] **Step 5: Commit** `feat: API for node replacement`.

### Task 2: Is the volume lost

**Files:** Create `internal/replacement/loss.go`, `internal/replacement/loss_test.go`.

**Interfaces - Produces:**

```go
// ParseNodeKeys reads the flag --node-keys, a comma-separated list. A key that ends in /zone or /region is an error.
func ParseNodeKeys(flag string) ([]string, error)

type Loss struct {
	Lost          bool
	Node, NodeKey string // the first value the volume asks for, and its key; NodeKey "metadata.name" for a field
	Unknown       string // why it cannot be known, for a configured key that two nodes share
}
// Judge says whether the volume of the claim was on a node that is gone. keys are the configured ones.
func Judge(claim *corev1.PersistentVolumeClaim, volume *corev1.PersistentVolume, nodes []metav1.PartialObjectMetadata, keys []string) Loss
```

`kubernetes.io/hostname` always counts as a key. Terms are alternatives and the requirements in a term all apply, so the volume is lost when every term names a node (an `In` on a node key, or `metadata.name` in `matchFields`) and no node satisfies the node requirements of any term. Other requirements, such as a zone next to the hostname, are not looked at.

- [ ] **Step 1: Write the failing table test `TestJudge`.** Lost: hostname without a node; `matchFields` `metadata.name` without a node; the configured key `topology.topolvm.io/node`; two terms with two nodes that are both gone; zone and hostname in one term with the hostname gone. Not lost: the node exists (also cordoned, as nothing but its metadata is read); one of two terms has its node; a zone key only, with no node in the zone; an unknown key only; one term with a node key and one without; no affinity; `NotIn` on the hostname; a claim that is Pending, is being deleted, or has no volume name; a nil volume; a volume whose `claimRef.uid` is another. Unknown: a configured key with the same value on two nodes, with `Unknown` naming the key.
- [ ] **Step 2: Write `TestParseNodeKeys`.** `""` gives none; `" a/b , c "` gives `a/b`, `c`; errors that name the key for `topology.kubernetes.io/zone`, `failure-domain.beta.kubernetes.io/region`, `topology.ebs.csi.aws.com/zone`, `topology.gke.io/zone`.
- [ ] **Step 3: Run**: `go test ./internal/replacement/`. Expected: FAIL to build.
- [ ] **Step 4: Implement both, run again.** Expected: PASS.
- [ ] **Step 5: Commit** `feat: tell a volume that was lost with its node`.

### Task 3: Permissions, chart and flag

**Files:** Modify the markers in `arcadedbcluster_controller.go`, `cmd/main.go`, `hack/sync-chart-crds.sh` and its test, the chart (`values.yaml`, `templates/rbac.yaml`, `templates/deployment.yaml`, generated `_rules.tpl`). Test: `charts/arcadedb-operator/tests/{rules,no_cluster_scope,deployment}_test.yaml`, new `node_replacement_test.yaml`, `cmd/main_test.go`.

**Interfaces - Produces:** `ArcadeDBClusterReconciler.NodeKeys []string`; the template `arcadedb-operator.nodeRules` next to `arcadedb-operator.rules`; values `nodeReplacement.nodeKeys: []` and `nodeReplacement.clusterRole: false`.

- [ ] **Step 1: Write the failing test of the script.** A role with one rule for `[nodes, pods]` `[list]` and one for `[persistentvolumeclaims, persistentvolumes]` `[get]`: in `_rules.tpl`, `arcadedb-operator.rules` has `pods` and `persistentvolumeclaims` and neither `nodes` nor `persistentvolumes`, and `arcadedb-operator.nodeRules` has exactly those two, each with its verb. A rule left without resources disappears. A role without a rule for nodes is refused, like today's malformed ones.
- [ ] **Step 2: Write the failing chart tests.** Cluster-wide: the ClusterRole has `nodes` `[list]` and `persistentvolumes` `[get]`. `watchNamespace: team-a`: the Role names neither, and there is no ClusterRole. With `nodeReplacement.clusterRole: true` too: one ClusterRole with just these two rules and one ClusterRoleBinding to the service account, both named `<fullname>-<release namespace>-nodes`; two release namespaces give two names. `nodeKeys: [a/b, c/d]` gives the argument `--node-keys=a/b,c/d`; by default there is none.
- [ ] **Step 3: Run** `hack/sync-chart-crds_test.sh; helm unittest charts/arcadedb-operator`. Expected: FAIL.
- [ ] **Step 4: Implement.** Markers: `persistentvolumeclaims` `get;delete`, `persistentvolumes` `get`, `nodes` `list`, each with its reason in the comment above. The script stays POSIX `sh` and `awk`. `main` ends with "Invalid configuration" when `ParseNodeKeys` fails.
- [ ] **Step 5: Generate, run both again and `helm lint charts/arcadedb-operator`.** Expected: PASS, and `git diff` shows the new rules in `_rules.tpl` only as described.
- [ ] **Step 6: Commit** `feat: rights and settings for node replacement`.

### Task 4: One way to remove a peer

**Files:** Create `internal/controller/peer.go`; modify `scale.go`. Test: `scale_test.go`.

**Interfaces - Produces:**

```go
type peerRemoval struct {
	gone    bool   // the leader answered and does not list the peer
	asked   bool   // this reconcile asked for the removal
	waits   string // why it could not be asked for, or is not confirmed
	problem string // set with an unresolved peer id: PeerUnresolved
}
// removeFromGroup asks the leader to drop the peer of pod. startedAt is that of the caller's record: while it is zero it is
// only set, and the caller stores it; the removal is asked for in a later reconcile.
func (r *ArcadeDBClusterReconciler) removeFromGroup(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, pod string, startedAt *metav1.Time) (peerRemoval, error)
// listedReady counts the Ready members other than pod that the leader lists, and the majority of all members.
func (r *ArcadeDBClusterReconciler) listedReady(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, pod string) (ready, need int, err error)
```

Moved here from `scale.go`: `resolvePeerID` (with the pod as an argument), `leaderPeers`, `peerListed`, `listsHost`, `hostMatches`. A peer with `Removed` set is no member in any of them.

- [ ] **Step 1: Write the failing specs** in `scale_test.go`: "stores startedAt before it asks for the removal" (the reconcile that sets it has no `remove:` call, the next one has); "asks again after a lost status write, and removes the peer once" (with `conflicts`); "does not count a Ready member that the leader does not list"; "ends the removal when the leader lists the peer only as `Removed`" (a member of the initial peer list: today the scale-down does not look at `Removed`, and would wait for it with `PeerStillPresent`).
- [ ] **Step 2: Run** `go test ./internal/controller/ -ginkgo.focus='scale'`. Expected: the new specs FAIL.
- [ ] **Step 3: Move and change the code.** The Events, conditions and `PeerStillPresent` of the scale-down stay word for word. Existing specs may need one more reconcile and no other change.
- [ ] **Step 4: Run again.** Expected: PASS.
- [ ] **Step 5: Commit** `fix: record a peer removal before the server is asked for it`.

### Task 5: Detection, grace period and hold

**Files:** Create `internal/replacement/decide.go` with test, `internal/controller/replace.go`, `internal/controller/replace_test.go`; modify `arcadedbcluster_controller.go`, `security.go`, `fullrestart.go`, `preupgrade.go`.

**Interfaces - Consumes:** `Judge`, `Loss`. **Produces:**

```go
// package replacement
// Engaged: a member is lost or being replaced, and nothing ends the hold. Other changes stand still.
func Engaged(st *v1alpha1.ArcadeDBClusterStatus, now time.Time, stepTimeout time.Duration) bool
// HoldsTemplate: Engaged, no upgrade is recorded, and othersUpdated is not false.
func HoldsTemplate(st *v1alpha1.ArcadeDBClusterStatus, now time.Time, stepTimeout time.Duration) bool

type Wait struct {
	Reason, Message string
	Holds           bool // the hold does not end by it: the grace period, a run, another replacement
}
// MayStart returns the member to replace next, "" when none is lost, and what it waits for, zero when it may start.
func MayStart(c *v1alpha1.ArcadeDBCluster, others Others, now time.Time) (pod string, wait Wait)
// Others is what the pods other than the lost one say.
type Others struct {
	Updated *bool  // all run the update revision; nil: not known
	Busy    string // during an upgrade: the pod that is gone, terminating, or updated and not settled
}

// package controller
type replaceView struct {
	passed, known bool   // the point of no return; known is false when the claims could not be read
	unknown       string // for NodeLossUnknown
}
// detectLoss brings lostMembers up to date and records a start, in one write of the status before anything else.
// wrote ends the reconcile when a replacement was started or dropped.
func (r *ArcadeDBClusterReconciler) detectLoss(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (v replaceView, wrote bool, err error)
func (r *ArcadeDBClusterReconciler) reportLoss(c *v1alpha1.ArcadeDBCluster, v replaceView)
```

`Engaged` in full: false when a recorded replacement has timed out; true when one is recorded; otherwise true when `lostMembers` is not empty, no entry has `droppedAt`, and the entry with the lowest ordinal has no `blockedSince` older than `stepTimeout`. `blockedSince` is set while a `Wait` without `Holds` applies and is removed when it does not.

- [ ] **Step 1: Write the failing unit tests.** `TestEngaged` and `TestHoldsTemplate`: one case per sentence above, `othersUpdated` nil, true and false, and an upgrade recorded. `TestMayStart`: one case per row of the table in "When a replacement starts" with the expected `Reason` and `Holds`; one and two members never start; three with two Ready do; five with two lost and three Ready do, lowest ordinal first; a timed-out replacement of the same member starts again, of another member does not.
- [ ] **Step 2: Write `replaceEnv`** in `replace_test.go`: it embeds `*tlsEnv` and adds `node(i)`, `loseNode(i)`, `returnNode(i)`, `claim(i)`. It creates Nodes, PersistentVolumes with a hostname affinity and `Bound` claims with names that contain the cluster name, strips the `pvc-protection` and `pv-protection` finalizers as nothing else does in envtest, and gives pods a `nodeName` by a binding. Its `kube()` creates missing claims and pods as the StatefulSet controller does: a claim first, and a pod only `Ready` when its volume has a node.
- [ ] **Step 3: Write the failing specs, detection.** Node gone and pod Pending: `lostMembers` has pod, node, `since` and `othersUpdated: true`, `Degraded` is `NodeLost` with the time of the replacement, one Event `NodeLost`. A pod that still has a `nodeName`: nothing. Node `NotReady`: nothing. Zone volume: no entry and no `Degraded`. Claim deleted by hand: the entry goes. Node back: the entry goes, and a second loss starts at zero. Turned off and on: starts at zero. `gracePeriod` from `10m` to `2m` after 3 minutes: the start is due. Nodes that cannot be read: `NodeLossUnknown`, and `lostMembers` stays as it was. Disabled: no read of nodes, volumes or claims. An operator that restarts keeps `since`.
- [ ] **Step 4: Write the failing specs, hold.** The template keeps its hash with a new image, new `resources`, a new token and a renewed certificate, each set after the loss; also with an image that is in the spec at the first reconcile that sees the loss. The change goes through after `blockedSince` is older than `stepTimeout`, and not after a loss of the majority of one minute, nor after one failed read of the nodes. With `othersUpdated: false` a fixed image is written at once. It stays while the StatefulSet has not observed its generation. An expired certificate still starts its full restart. A backup before an upgrade does not start, and does not run out of time, until the hold ends.
- [ ] **Step 5: Run** `go test ./internal/replacement/ && go test ./internal/controller/ -ginkgo.focus='Node replacement'`. Expected: FAIL.
- [ ] **Step 6: Implement.** `detectLoss` runs after `dropOrphanClaim`, before `applySpec`; what it stored becomes `orig`. In `applySpec` a hold keeps the template as `sec.keepTemplate` does, unless `sec.writeTemplate`. `stepWaits` and `restartWaits` wait while the template is held or a replacement has not timed out, except with `in.Expired`. `clusterAtWork` and `runBlocked` for the backup before an upgrade use `Engaged`. In this task a start is not recorded yet.
- [ ] **Step 7: Run again.** Expected: PASS.
- [ ] **Step 8: Commit** `feat: notice a member whose node is gone, and hold the pod template`.

### Task 6: The steps

**Files:** Modify `replace.go`, `arcadedbcluster_controller.go`, `run_claim.go`, `metrics.go` (help text). Test: `replace_test.go`.

**Interfaces - Consumes:** `removeFromGroup`, `listedReady`, `MayStart`. **Produces:**

```go
// replaceMember runs the recorded step, and goes on as far as it can in this reconcile. busy: scale and upgrade stand still.
func (r *ArcadeDBClusterReconciler) replaceMember(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cl arcade.ArcadeClient, v replaceView) (busy bool, err error)
// caughtUp is settled without the revision.
func (v *upgradeView) caughtUp(c *v1alpha1.ArcadeDBCluster, name string) bool
```

Reasons `ReplacingMember`, `WaitingForNodeReplacement`; Events and counters as in "What the user sees".

- [ ] **Step 1: Write the failing specs.** The whole way: member 0 of three, and in `e.writes` and the calls exactly this order: status with `RemovePeer`, `remove:` through the leader, status with `DeleteVolumes`, delete of `data-X-0`, delete of pod `X-0`, status with `WaitForMember`, status without the record; one Event for each, `DeletePVC` naming the volume; no other pod deleted; the hash of the template unchanged.
- [ ] **Step 2: Specs for repeating.** `stopAfterWrite` with a new operator after each write, from the start to the end: the same end state, each claim and pod deleted once. A crash between `data-` and `backups-`: the second is deleted after the restart. A lost status write after each action, the same.
- [ ] **Step 3: Specs for what must not happen.** A claim with another uid stays. A pod with another uid, and one with the recorded uid that got a node between the read and the delete, stay. The peer back in the leader's list before the first deletion: back to `RemovePeer`, no claim deleted. A majority that is lost before `RemovePeer` or before the first deletion: no call and no deletion. A member that never joined: no `remove:` call. `backups-` on a node that exists: only `data-` is deleted.
- [ ] **Step 4: Specs for the end and the runs.** `WaitForMember` ends only with Ready, listed by the leader, following it, and lag within `maxLag`, each missing one in turn. A new pod in `ImagePullBackOff`, `CrashLoopBackOff` or `Unschedulable` that is not on the update revision is deleted, one that runs is not. Two lost of five: member 1 starts only after member 0 is over. A run that claims the cluster at the same time as the start: one of the two conflicts. A pending backup waits with `WaitingForNodeReplacement`, and a running one is waited for.
- [ ] **Step 5: Run**, expected FAIL; **implement**; **run**, expected PASS.
- [ ] **Step 6: Commit** `feat: replace a member whose node is gone`.

### Task 7: Dropped, late, or in the way of a full restart

**Files:** Modify `replace.go`, `fullrestart.go`, `arcadedbcluster_controller.go`. Test: `replace_test.go`.

**Interfaces - Produces:** `func (r *ArcadeDBClusterReconciler) dropReplacement(c *v1alpha1.ArcadeDBCluster, reason, msg string)`: clears the record, sets `droppedAt` and `since` of the entry to now, gives `NodeReplacementCancelled`.

- [ ] **Step 1: Write the failing specs, before the point of no return.** Node back at `RemovePeer`, and at `DeleteVolumes` without a deletion: dropped, no claim deleted, and the entry goes too. Disabled there: dropped, and the message says that the member is out of the group when it is. `RemovePeer` and `DeleteVolumes` longer than `stepTimeout`: dropped with `PeerStillPresent`, or with why the deletion was refused; a change that was held goes through, and the next attempt starts after a new grace period. The claims cannot be read: nothing is dropped and nothing deleted.
- [ ] **Step 2: Specs after it.** Node back, and disabled: goes on to the end. `stepTimeout` over: `timedOut`, `Degraded` `NodeReplacementTimedOut`, a backup may start, no other member is replaced, a new template is written and does not delete the pod that catches up. Caught up later: `MemberReplaced`, and `Degraded` goes. A claim with a foreign finalizer: the message names it, the pod stays, and it goes on when the claim is gone.
- [ ] **Step 3: Specs for an expired certificate.** Before the point: the record is dropped in the write that starts the full restart. After it: `DeleteVolumes` and `DeletePod` go on during the restart, `WaitForMember` starts after it. After a failed restart whose revision the others do not run: no replacement starts, and a change with the annotation starts another restart.
- [ ] **Step 4: Run**, expected FAIL; **implement** (`restartScaleOrUpgrade` calls `replaceMember` next to `reconcileFullRestart` for these two steps); **run**, expected PASS.
- [ ] **Step 5: Commit** `feat: drop or finish a replacement that is overtaken`.

### Task 8: Scaling

**Files:** Modify `scale.go`, `replace.go`. Test: create `internal/controller/replace_changes_test.go`.

**Interfaces - Produces:** `func (r *ArcadeDBClusterReconciler) takeBackScaleDown(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient) (taken bool, err error)`, called at the start of `reconcileScale`.

- [ ] **Step 1: Write the failing specs.** A scale-up and a scale-down that have not started wait while a replacement is recorded, or due after its grace period. A scale-down at `TransferLeader`, and at `RemovePeer` without `startedAt`: taken back when the leader still lists its member; it starts again after the replacement, and `force-scale-down` is still there. With a `startedAt` younger than `stepTimeout`: not taken back. Older, and too few members Ready to ask again: taken back. At `ShrinkStatefulSet` and `HandlePVC`: waited for. A scale-down whose next member is the lost one goes ahead, and the entry goes with the member. A scale-down of the new member after the timeout removes the record.
- [ ] **Step 2: Run** `go test ./internal/controller/ -ginkgo.focus='Node replacement'`, expected FAIL; **implement**; **run**, expected PASS.
- [ ] **Step 3: Commit** `feat: order node replacement and scaling`.

### Task 9: Upgrades

**Files:** Modify `upgrade.go`, `replace.go`, `scale.go`. Test: `replace_changes_test.go`.

**Interfaces - Produces:**

```go
// frozen reports whether the upgrade stands still: during a replacement that has not timed out, and at SelectPod or
// TransferLeader while Engaged. It keeps status.upgrade.frozen and startedAt.
func (r *ArcadeDBClusterReconciler) frozen(c *v1alpha1.ArcadeDBCluster, u *v1alpha1.UpgradeState) bool
// memberReplaced ends the wait of an upgrade for pod, in the write that ends the replacement or the scale-down.
func memberReplaced(c *v1alpha1.ArcadeDBCluster, pod string, now metav1.Time)
```

`memberReplaced` sets `resumes` when the upgrade is paused and `pausedFor` is exactly `[pod]`, and moves a `WaitReady` on that pod that is not paused to `SelectPod`. `resumes` works like the resume annotation, waits like it while `activeRun` is set, and is cleared in the write that uses it. The replacement runs before the upgrade in a reconcile, so `resumes` is there before `pausedFor` would be cleared for a settled member.

- [ ] **Step 1: Write the failing specs, clock.** A node lost while the upgrade is at `SelectPod`, and at `TransferLeader` before and after the leadership moved: no pod is deleted, the upgrade does not pause during the grace period or a replacement longer than `stepTimeout`, and `startedAt` is new when the freeze ends by completion, by a drop, by `blockedSince` and by the node coming back (four entries of one table). At `WaitReady` of another pod: that step ends first, and the replacement starts after it. With `pauseOnFailure: false`: the same, and the replacement does not wait for the upgrade.
- [ ] **Step 2: Specs, pause.** Paused on the lost member: goes on by itself after the replacement, after a scale-down of the member, with an operator that restarts in between, and only after a backup that runs. Paused on another member, or for a failed transfer: stays paused. Paused on the lost member, which recovers, and then its node is lost: stays paused. An annotation set during the replacement is used after it.
- [ ] **Step 3: Specs, after the timeout.** The upgrade restarts the other members and never the new one, also after a resume, unless its pod cannot start. Then it pauses, with both values of `pauseOnFailure`, stays paused in the next reconcile and after a run, and lets a backup run. A scale-down of the new member does not wait for this pause.
- [ ] **Step 4: Specs, image.** A new image during a backup, then the loss: the new member starts on the new image. If that image is broken and then fixed, the pod that cannot start is replaced by one on the fixed image.
- [ ] **Step 5: Run**, expected FAIL; **implement**; **run**, expected PASS. Then `go test ./internal/controller/ -ginkgo.focus='upgrade'`: no change in the existing specs.
- [ ] **Step 6: Commit** `feat: an upgrade stands still during a node replacement`.

### Task 10: README and end to end

**Files:** Modify `README.md`, `CLAUDE.md`; create `test/e2e/zz_node_test.go`.

- [ ] **Step 1: README.** A section "Node replacement" with: what a dead node is; the requirement to delete a Node **only when its machine is off**, and why; the spare node; `reclaimPolicy: Retain` to keep the disk; archives that are lost with it; `--node-keys` and what may not be one; the conditions, Events and metrics; that a node back under its name with an empty disk is not handled. The two fields in the spec reference, the exception in the `pvcRetention` row, `nodeReplacement.clusterRole` under "Namespace-scoped" with the exception to "no cluster-scoped object". In `CLAUDE.md`: the two new packages or files in the architecture, `lostMembers` and `nodeReplacement` in the list of progress fields.
- [ ] **Step 2: Write `TestReplaceMemberOfADeadNode`.** Three members with `nodeReplacement: {enabled: true, gracePeriod: 1m}` and `StartWriteLoad`. `docker stop` the worker of member 0, `kubectl delete node`. Expect within 10 minutes: `status.nodeReplacement` and `lostMembers` empty, member 0 Ready on another worker with a claim of another uid, `VerifyAcked` on every pod, the identities (`podIdentities`) of the two others unchanged, one `MemberReplaced` Event. `t.Cleanup`: `docker start`, wait for the Node to be Ready, label it with its `topology.kubernetes.io/zone` again, wait for every Deployment to be available.
- [ ] **Step 3: Run** `make setup-test-e2e`, then `KUBECONFIG=$PWD/test/e2e/.tmp/kubeconfig go test -tags=e2e ./test/e2e/ -v -count=1 -timeout 60m -run 'TestReplaceMemberOfADeadNode|TestCreateThreeMembers'`. Expected: PASS, and `kubectl get nodes --show-labels` has three workers with their zones.
- [ ] **Step 4: Run everything**: `make test`, lint, `helm unittest`, both `hack/*_test.sh`, `make test-e2e`. Expected: PASS.
- [ ] **Step 5: Commit** `docs: node replacement, with an e2e test`.
