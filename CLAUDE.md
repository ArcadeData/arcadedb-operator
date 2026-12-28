# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Kubernetes operator (Go 1.26, kubebuilder v4 layout, controller-runtime) that runs Raft-replicated ArcadeDB clusters: scaling, upgrades, S3 backup/restore, TLS and cluster token. API group `arcadedb.com/v1alpha1`: `ArcadeDBCluster`, `ArcadeDBBackup`, `ArcadeDBBackupSchedule`, `ArcadeDBRestore`.

`README.md` is the user-facing reference for all behaviour, spec fields, conditions, reasons, Events and limits; keep it in step with behaviour changes. The design rationale is in `docs/superpowers/specs/`.

## Commands

```sh
make build                       # regenerates manifests/deepcopy, fmt, vet, builds bin/manager
make test                        # all unit + envtest tests (downloads envtest binaries into bin/k8s on first run);
                                 # the controller specs run in 4 processes, TEST_PROCS changes that
make lint                        # builds a custom golangci-lint with the logcheck plugin; make lint-fix to autofix
helm lint charts/arcadedb-operator
helm unittest charts/arcadedb-operator   # needs the helm-unittest plugin
hack/sync-chart-crds_test.sh     # tests of the chart sync script
hack/publish-snapshot_test.sh    # tests of the snapshot image script
hack/release_test.sh             # tests of the release script; a tag v* starts a release (README, "Release")
```

Single tests (run `make setup-envtest` once first):

```sh
go test ./internal/security/ -run TestName                          # plain Go tests
go test ./api/v1alpha1/ -run TestStorageIsImmutable                 # CRD validation, uses envtest
go test ./internal/controller/ -ginkgo.focus='Full restart'         # Ginkgo specs, uses envtest
```

The envtest suites find the binaries in `bin/k8s` by themselves. If you set `KUBEBUILDER_ASSETS`, it must be an absolute path.

End-to-end (needs docker, kind, helm, kubectl; slow, with a 180m timeout):

```sh
make test-e2e                    # creates the kind cluster, runs everything, deletes the cluster only on success
make setup-test-e2e              # create or reuse the cluster, rebuild and reinstall the operator
KUBECONFIG=$PWD/test/e2e/.tmp/kubeconfig go test -tags=e2e ./test/e2e/ -v -count=1 -timeout 60m -run TestScaleUpAndDown
make cleanup-test-e2e
```

### After editing `api/` or a `+kubebuilder` marker

```sh
make manifests generate && hack/sync-chart-crds.sh
```

Commit the result; CI fails on any diff. Never hand-edit `config/crd/bases/`, `config/rbac/role.yaml`, `zz_generated.deepcopy.go`, `charts/arcadedb-operator/crds/` or `charts/arcadedb-operator/templates/_rules.tpl`. RBAC is changed through the markers in `internal/controller/`, each verb justified in the comment above them.

CI also checks the Apache license header ("Arcade Data Ltd") on Go and shell files, and runs the PKCS12 test with `REQUIRE_KEYTOOL=1` (skipped locally without Java).

## Architecture

**One binary, two roles** (`cmd/main.go`). By default it is the manager with four reconcilers. With the first argument `worker` it is the body of a backup or restore Job (`internal/worker`). The manager needs `OPERATOR_IMAGE` (its own image, which the Jobs run) and optionally `WATCH_NAMESPACE` (a single namespace). There are no webhooks: validation is CEL and OpenAPI in the CRDs.

**Decisions are separate from I/O.** These packages hold the logic and are tested without an API server: `internal/status` (observations -> status), `internal/security` (the next TLS/token step), `internal/tlsmaterial` (certificate checks, renewal steps, PKCS12), `internal/resources` (builds the owned objects), `internal/replacement` (`loss.go`: is the volume of a member lost with its node; `decide.go`: may its replacement start, does the pod template hold still). `internal/controller` does the I/O around them. `internal/arcade` is the only path to ArcadeDB servers, and `internal/objectstore` the one to S3; both have a scriptable `fake.go`.

**The cluster reconcile** (`arcadedbcluster_controller.go`) runs in a fixed order:

1. Fix `status.initialPeers`, once, before the StatefulSet exists.
2. `detectLoss` (`replace.go`): updates `status.lostMembers` and records the start of a node replacement, in one write before anything can change the template. A start ends the reconcile.
3. `applySpec`: `gateUpgrade` (`preupgrade.go`, holds the old image while a pre-upgrade backup runs), then `reconcileSecurity` (`security.go`, picks the TLS/token settings to render), then `applyOwned`.
4. Observe every member and compute the status. Then `reconcileMonitoring` (`monitoring.go`) brings the ServiceMonitor of `spec.monitoring` in line; no problem with it is an error.
5. The recorded step of a node replacement (`replace_steps.go`), then either the recorded full restart (`fullrestart.go`), or scale (`scale.go`) and then upgrade (`upgrade.go`, next to a replacement `upgrade_replace.go`). The removal of a Raft peer is shared by scale-down and replacement (`peer.go`).
6. Store the status, and only then remove the one-shot annotations that were used (`arcadedb.com/force-scale-down`, `resume-upgrade`, `allow-disruptive-upgrade`, `allow-full-restart`).

The StatefulSet uses `OnDelete`: a template change restarts nothing by itself, the operator deletes the pods, one at a time except in a full restart. The template is rendered from the settings *in use* (`resources.Settings`, recorded in the status), which can lag behind the spec while a change waits for its turn. While a member is lost or being replaced, the whole template stays as it is, so that the new member is not the first one on a change. `replacement.HoldsTemplate` decides that, and when it ends.

**Progress lives in the status** (`status.scaleDown`, `upgrade`, `preUpgrade`, `fullRestart`, `lostMembers`, `nodeReplacement`, `activeRun`), so a restarted operator resumes. Record a step in the status before acting on it, and make each step safe to repeat. The cluster and its StatefulSet are read uncached through `APIReader`; status writes use the resourceVersion that was read, and a conflict means requeue, never overwrite.

**Runs.** Backups and restores share `RunReconciler` (`run.go`, `run_jobs.go`) through the `Run` interface. A run takes an exclusive claim on its cluster (`status.activeRun`, `run_claim.go`), which excludes it from upgrades, scale-downs, full restarts and node replacements; the resourceVersion decides races. `runBlocked` is the only place that decides whether a run may hold the claim. A node replacement that waits for a run goes ahead of the queued ones by `lostMembers[].due`, not by a condition. The worker has no Kubernetes API access: it gets its `Config` from a ConfigMap and credentials from mounted files, and answers with a `Report` in the container termination message, limited to 4096 bytes (hence the compact encoding in `result.go`).

## Invariants

- Upgrading the operator must not restart existing clusters: without TLS and with a derived token the pod template stays byte for byte the same. `TestPlainTemplateIsUnchanged` guards this; never regenerate `internal/resources/testdata/template-plain.json` to make it pass.
- Never exec into pods; talk to ArcadeDB only over HTTP.
- Never restart members to change the peer list, and never act when the majority is at risk.
- No full stop of a multi-member cluster without the user's `allow-full-restart` annotation.
- Node replacement: never force-delete a pod, never remove a peer with `force`, never delete a PersistentVolume. A read that fails, or a volume that cannot be judged, means "not known": nothing is deleted. Claims are deleted only by their recorded uid, and only after the leader no longer lists the peer. With `nodeReplacement` off, no node, volume or claim is read for it.
- `status.currentRevision` of the StatefulSet does not advance with `OnDelete`: never use it.
- Nodes and PersistentVolumes are cluster-scoped: their RBAC rules never go into the namespaced Role (`hack/sync-chart-crds.sh` keeps them apart).
- A bad certificate never restarts a pod. Never fall back to plain HTTP for a member that serves HTTPS, and never skip verification.
- The operator never reads S3 credentials and never deletes from the bucket. A partial backup or restore must never look like a success.
- Secrets are read by name with a plain GET, never listed or watched. Server text from backup and restore calls goes through `scrub` in `internal/arcade` before it reaches a log, Event or status.
- Minimum servers: 26.12.1 for clusters and restores, 27.1.1 for backups and encrypted replication. Members run mixed versions during an upgrade, so do not assume they all support the same calls.

## Testing notes

- `internal/controller` tests are Ginkgo specs on envtest, which runs no StatefulSet controller or kubelet: the tests create the pods and set their state, script the members with `arcade.Fake`, and fix the clock through `Now`. `make test` runs them in parallel processes, each with its own API server, so a spec must not depend on another one or on a fixed port or file. The other packages use plain `testing` with Gomega.
- `internal/arcade/testdata/` holds server answers by ArcadeDB version.
- `test/e2e/zz_node_test.go` stops a kind worker and deletes its Node, so its name makes it run last.
- e2e files have the `e2e` build tag; `make lint` covers them, `make test` does not.
