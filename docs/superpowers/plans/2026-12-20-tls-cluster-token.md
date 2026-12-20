# TLS and Cluster Token Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `spec.tls` encrypts HTTPS and Raft replication with certificates that renew themselves, and `spec.ha.clusterToken` gives a cluster a token of its own.

**Architecture:** The operator checks the source material and writes immutable copies with content-dependent names. The settings the pods run on (copies, HTTPS, replication, token) are recorded in the status *before* the pod template follows them. A pure planner compares them with the wanted ones and answers "nothing", "roll" (the existing upgrade logic) or "full restart" (new).

**Tech Stack:** Go 1.26, controller-runtime, Ginkgo/envtest, `software.sslmate.com/src/go-pkcs12` (BSD-3), cert-manager through unstructured objects only, kind for e2e.

**Spec:** `docs/superpowers/specs/2026-12-20-tls-cluster-token-design.md`

## Global Constraints

- Branch `feat/tls-cluster-token`. No attribution lines in commit messages.
- A cluster without `tls` and with a derived token keeps its pod template **byte for byte**.
- A bad certificate must never restart a pod. No full stop without the annotation, except for a one-member cluster.
- Never fall back to plain HTTP for a member that serves HTTPS; never skip verification. TLS 1.2 or later.
- No key, store password or token in a log, Event, condition, status, ConfigMap or error text.
- Secrets and `Certificate` objects are read uncached (`r.reader()`), never watched: the rights are `get`, `create`, `delete` on Secrets and `get`, `create`, `patch` on `certificates.cert-manager.io`.
- cert-manager types only as `unstructured.Unstructured`; no module dependency on cert-manager.
- Every state change is one status write from the resourceVersion the reconcile read, made before anything that rests on it.
- Names: HTTPS port `2490` named `https`; copies `<name>-tls-<hash>` and `<name>-cluster-token-<suffix>`; cert-manager target `<name>-tls-source`; generated token `<name>-cluster-token`, key `clusterToken`; annotation `arcadedb.com/allow-full-restart: "true"`.
- Minimum server stays 26.12.1.
- `make test` before each commit; `GOTOOLCHAIN=go1.26.0 make lint` where the local Go is newer than 1.26. After changing RBAC markers or types: `make manifests generate` and `hack/sync-chart-crds.sh`.

## Review Focus

1. **`tls.crt` and `tls.key` replaced in two separate edits**: between them they do not match. Expected: `CertificateInvalid`, no restart, and recovery by itself after the second edit. (Task 7)
2. **`tls.crt` without its intermediate**: a common export mistake. Expected: a message that says the chain does not reach `ca.crt`. (Task 1)
3. **A pod that restarts by itself while a change waits for the annotation**: it must come back with the settings in use, not the wanted ones. (Task 8)
4. **The source changes again while a roll is running**: the roll ends first, then the next one starts. (Task 7)
5. **A certificate that is not valid yet** (clock skew, `notBefore` in the future): refused, then used once it is valid, without an edit. (Tasks 1 and 7)

## Files

| File | Responsibility |
|---|---|
| `internal/tlsmaterial/{material,check,stores,next}.go` | Parse, check, PKCS12 stores, next step of a renewal. Pure. |
| `internal/security/plan.go` | The planner. Pure. |
| `internal/resources/security.go` | `Settings` and what they add to the pod template; render the copies and the `Certificate` |
| `internal/controller/certificate.go` | Read the source, own the `Certificate`, write the TLS copy |
| `internal/controller/token.go` | Generated token and its copy |
| `internal/controller/security.go` | In-use and wanted settings, calls the planner, stores the result, conditions, expiry |
| `internal/controller/fullrestart.go` | The full restart steps |
| `internal/arcade/transport.go` | HTTP client that trusts a CA bundle |
| `test/e2e/tls_test.go`, `test/e2e/tlstools.go` | e2e |

---

### Task 1: Certificate material

**Files:** Create `internal/tlsmaterial/{material,check,stores,next}.go` with tests; modify `go.mod`, `.github/workflows/` (the CI workflow: set up Java 25, `REQUIRE_KEYTOOL=1` for `make test`).

**Interfaces - Produces:**

```go
type Material struct {
	Chain []*x509.Certificate // leaf first
	Key   crypto.Signer
	CAs   []*x509.Certificate
}
func Parse(certPEM, keyPEM, caPEM []byte) (*Material, error)      // key: PKCS#1, SEC 1 or PKCS#8
type Requirements struct { Now time.Time; Replication bool; Names []string }
func (m *Material) Check(r Requirements) error                    // nil when usable
func (m *Material) Covers(name string) bool
func (m *Material) Hash() string                                  // 10 hex digits of SHA-256 over the chain and the sorted CAs
func (m *Material) Secret(password string) (map[string][]byte, error)
func FromSecret(data map[string][]byte) (*Material, error)        // reads a copy back, from its PEM files
// Next is the material the members may move to in one roll. done: nothing to do.
func Next(inUse, source *Material, now time.Time) (next *Material, done bool)
```

Keys of `Secret`: `tls.crt`, `tls.key` (PKCS#8), `ca.crt`, `keystore.p12`, `truststore.p12`, `password`.

- [ ] **Step 1: Write the failing tests.** A helper `newCA(t, name)` with `issue(opts)` makes certificates in memory; export it from `internal/tlsmaterial/tlstest` for the later tasks. Table `TestCheck`, each row one defect and a fragment of the message: key does not match (`does not match`), Ed25519 key (`RSA or ECDSA`), expired (`expired`), not valid yet (`not valid before`), unknown CA and missing intermediate (`does not chain to ca.crt`), no client auth with `Replication` (`client auth`) and the same certificate accepted without it, one name missing (the name itself), wildcard accepted, individually listed names accepted. `TestParse`: empty `ca.crt` gives an error that contains `ca.crt is required` and `ACME`; no error text contains key bytes.

```go
func TestNext(t *testing.T) {
	// a1, a2: leaves of CA A; b1: leaf of CA B
	// in use          source        want leaf, CAs         done
	{a1, {A}},         {a1, {A}},    nil,                    true
	{a1, {A}},         {a2, {A}},    a2, {A},                false
	{a1, {A}},         {b1, {B}},    a1, {A, B},             false // first roll
	{a1, {A, B}},      {b1, {B}},    b1, {A, B},             false // second roll
	{b1, {A, B}},      {b1, {B}},    nil,                    true  // the old CA goes with the next renewal
	{b1, {A, B}},      {b2, {B}},    b2, {B},                false
	{b1, {A, B}},      {a1, {A}},    a1, {A, B},             false // back to A: b1 is not trusted by {A} alone
}
```

  `TestHash`: the same for another order of the CAs, different for another leaf or CA. `TestStoresReadByJava`: write both stores, run `keytool -list -storetype PKCS12`, expect one `PrivateKeyEntry` and one `trustedCertEntry` per CA; skip without `keytool`, unless `REQUIRE_KEYTOOL=1`, then fail.
- [ ] **Step 2: Run** `go test ./internal/tlsmaterial/...`. Expected: FAIL, undefined.
- [ ] **Step 3: Implement.** Stores with `pkcs12.Modern` (`Encode`, `EncodeTrustStore`). `Next`: done when the leaf is the same and every source CA is in use; the source itself when its leaf verifies against the CAs in use **and** the leaf in use verifies against the source CAs; otherwise the union of the CAs, with the source leaf if that verifies against the CAs in use, else with the leaf in use.
- [ ] **Step 4: Run** `REQUIRE_KEYTOOL=1 go test ./internal/tlsmaterial/...`. Expected: PASS.
- [ ] **Step 5: Check against a real server**, by hand, before anything is built on it. Start `arcadedata/arcadedb:26.12.1` in docker, HA off, with the args and env of Task 3 and a mounted copy. `curl --cacert ca.crt https://localhost:2490/api/v1/ready` must answer 204. Put the command and output in the commit message. If it fails, stop and report: the design rests on it.
- [ ] **Step 6: Commit** `feat: check TLS material and write the stores the server reads`

### Task 2: API

**Files:** Modify `api/v1alpha1/arcadedbcluster_types.go`, `arcadedbcluster_validation_test.go`, generated files, chart CRDs.

**Interfaces - Produces:**

```go
type TLSSpec struct {
	SecretName    string     // optional
	IssuerRef     *IssuerRef // Name; Kind default "Issuer"; Group default "cert-manager.io"
	ExtraDNSNames []string   // json extraDnsNames
	Replication   *bool      // default true
}
type ClusterTokenSpec struct { SecretName string }
// HASpec.ClusterToken *ClusterTokenSpec (json clusterToken)

type TLSStatus struct {
	Source      TLSSpec
	SecretName  string // the copy in the pod template
	NotAfter    metav1.Time
	HTTPS       bool
	Replication bool
}
type ClusterTokenStatus struct { Source, SecretName string } // TokenDerived, TokenGenerated, TokenSecret, TokenExtraArgs
type SecurityRoll struct { Kind, Revision string }           // the roll in progress, see Task 6
type FullRestartState struct {
	Kind          string
	PreviousTLS   *TLSStatus
	PreviousToken *ClusterTokenStatus
	Step          string // FullRestartStopping, FullRestartStarting
	StartedAt     metav1.Time
	Failed        bool
}
// ArcadeDBClusterStatus: TLS, ClusterToken, SecurityRoll, FullRestart (pointers), RetiredSecrets []string
// MemberStatus.HTTPS bool
// ConditionTLSReady = "TLSReady"
```

- [ ] **Step 1: Write the failing tests** in the validation test: accepted: `secretName` alone, `issuerRef` alone (kind and group defaulted), `clusterToken: {}`. Rejected: both or neither of `secretName`/`issuerRef`; `extraDnsNames` with `secretName`; `tls` with the extra argument `-Darcadedb.ssl.enabled=false` or `-Darcadedb.ha.tls.mutualAuth=false`; `clusterToken` with `-Darcadedb.ha.clusterToken=x` or `-Darcadedb.ha.clusterTokenPath=x`. The same arguments without `tls`/`clusterToken` stay accepted.
- [ ] **Step 2: Run** `make test`. Expected: the new cases FAIL.
- [ ] **Step 3: Implement** with CEL rules and remove the `!has(self.tls)` rule. CEL cost needs bounds: `extraArgs` at most 256 items of 4096 characters, `extraDnsNames` at most 64 of 253.
- [ ] **Step 4:** `status.Compute` copies the new status fields; extend `TestCopiesOwnedElsewhere` first.
- [ ] **Step 5: Run** `make test`. Expected: PASS. **Commit** `feat: API for TLS and the cluster token`

### Task 3: Pod template, Services, copies

**Files:** Create `internal/resources/security.go`, `security_test.go`, `testdata/template-plain.json`; modify `statefulset.go`, `services.go`, `labels.go` and callers.

**Interfaces - Produces:**

```go
type Settings struct {
	TLSSecret          string
	HTTPS, Replication bool
	TokenSecret        string
	TokenArgs          []string // token arguments of extraArgs
}
func StatefulSet(c *v1alpha1.ArcadeDBCluster, s Settings) *appsv1.StatefulSet
func HeadlessService(c, s) / ClientService(c, s)
func InUse(c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet) Settings // status; TokenArgs from the live template
func TokenArgs(extraArgs []string) []string                                // those with arcadedb.ha.clusterToken
func ServesHTTPS(p *corev1.Pod) bool                                       // has the container port "https"
func PodEndpoint(c *v1alpha1.ArcadeDBCluster, ordinal int32, https bool) string
func PodNames(c *v1alpha1.ArcadeDBCluster, ordinal int32) []string         // .svc and .svc.cluster.local
func CertificateNames(c *v1alpha1.ArcadeDBCluster) []string                // those of the spec
func Certificate(c *v1alpha1.ArcadeDBCluster) *unstructured.Unstructured
func TLSCopy(c, m *tlsmaterial.Material, password string) (*corev1.Secret, error)
func TokenCopy(c, token, suffix string) *corev1.Secret
```

- [ ] **Step 1: Pin today's template.** Before any change, write `testdata/template-plain.json` from the current code for a three-member cluster with extra arguments, one of them a token argument in the middle. `TestPlainTemplateIsUnchanged` compares the bytes for zero `Settings` plus those `TokenArgs`.
- [ ] **Step 2: Write the failing tests.**
  - HTTPS adds exactly: `-Darcadedb.ssl.enabled=true`, `-Darcadedb.ssl.keyStore=/etc/arcadedb/tls/keystore.p12`, `-Darcadedb.ssl.trustStore=/etc/arcadedb/tls/truststore.p12`, `-Djavax.net.ssl.keyStoreType=PKCS12`, `-Djavax.net.ssl.trustStoreType=PKCS12`, `-Darcadedb.server.httpsIncomingPort=2490`; env `arcadedb.ssl.keyStorePassword` and `arcadedb.ssl.trustStorePassword` from key `password` of the copy; port `https`; a read-only Secret volume with mode 0400.
  - Replication adds: `-Darcadedb.ha.tls.enabled=true`, `-Darcadedb.ha.tls.mutualAuth=true`, `certChainFile`, `privateKeyFile`, `trustCertCollectionFile` under `/etc/arcadedb/tls/`.
  - A token Secret adds `-Darcadedb.ha.clusterTokenPath=/etc/arcadedb/token/clusterToken` and its volume.
  - `TokenArgs` that differ from those in `extraArgs` replace them; equal ones leave `extraArgs` as it is.
  - Extra arguments stay last, probes stay on port `http`, the server list does not change.
  - Both Services have port 2490 with target `https` only with HTTPS.
  - `Certificate`: no `commonName` (it is limited to 64 characters), ECDSA 256, PKCS8, both usages, `secretName: <name>-tls-source`, the names of the spec, no duration.
  - Copies are `immutable` and have the labels of the cluster.
- [ ] **Step 3: Run** `go test ./internal/resources/`. Expected: FAIL. **Implement.** Run again. Expected: PASS.
- [ ] **Step 4: Commit** `feat: render TLS and the cluster token`

### Task 4: The planner

**Files:** Create `internal/security/plan.go`, `plan_test.go`.

**Interfaces - Consumes:** `resources.Settings`. **Produces:**

```go
type Mode int // None, Roll, FullRestart, Blocked
const ( KindRenewal = "Renewal"; KindNewCA = "NewCA"; KindHTTPSOn = "HTTPSOn"; KindHTTPSOff = "HTTPSOff"
        KindReplication = "Replication"; KindToken = "Token"; KindExpired = "Expired" )
type Input struct {
	InUse, Want resources.Settings // Want.TLSSecret is the copy of the source as it is
	RollCopy    string             // the copy of tlsmaterial.Next; equals InUse.TLSSecret when done
	NewCA       bool               // RollCopy is not Want.TLSSecret
	Expired     bool               // the certificate in use has expired and the source is good
	Members     int32
	Allowed     bool               // the annotation
	Available   bool
	Failed      bool               // the last full restart failed
}
type Step struct { Mode Mode; Kind string; Settings resources.Settings; Message string }
func Plan(in Input) Step
```

- [ ] **Step 1: Write the failing table test.** Rows (three members, Available, unless stated):

| In use -> wanted | Allowed | Expected |
|---|---|---|
| same | any | None |
| plain -> HTTPS + replication | no | Roll HTTPSOn, replication still off |
| HTTPS -> HTTPS + replication | no | Blocked Replication |
| plain -> HTTPS + replication | yes | FullRestart, both |
| plain -> HTTPS, replication false | any | Roll HTTPSOn |
| HTTPS only -> none | any | Roll HTTPSOff |
| HTTPS + replication -> none | no / yes | Blocked / FullRestart to plain |
| renewal, same CA | any | Roll Renewal to `RollCopy` |
| renewal, new CA | any | Roll NewCA to `RollCopy` |
| renewal and a token change | no | Roll Renewal (the token waits) |
| renewal with new CA and a token change | yes | FullRestart to `Want.TLSSecret` |
| token Secret, derived or `TokenArgs` changed | no / yes | Blocked Token / FullRestart |
| expired | no / yes, also not Available | Blocked Expired / FullRestart to `Want.TLSSecret` |
| any blocked change, allowed, not Available | yes | Blocked, message says it waits for Available |
| the same, `Failed` | yes | FullRestart |
| one member: any of the changes | no | FullRestart, all of it at once |
| one member, not Available, neither expired nor failed | no | Blocked |

  Every Blocked message for a missing annotation contains `arcadedb.com/allow-full-restart` and the words `all members stop`.
- [ ] **Step 2: Run** `go test ./internal/security/`. Expected: FAIL. **Implement**, run again. Expected: PASS.
- [ ] **Step 3: Commit** `feat: decide between a roll and a full restart`

### Task 5: HTTPS clients and endpoints

**Files:** Create `internal/arcade/transport.go` with test; modify `cmd/main.go`, `internal/worker/worker.go` and its config, `internal/controller/{arcadedbcluster_controller,run,run_jobs,scale,upgrade}.go`, `internal/status/compute.go`.

**Interfaces - Produces:**

```go
func HTTPClient(caPEM []byte) (*http.Client, error) // nil caPEM: plain, as today. Transports are cached by bundle.
// Both reconcilers:
Arcade   func(user, password string, caPEM []byte) (arcade.ArcadeClient /* or Client */, error)
Endpoint func(c *v1alpha1.ArcadeDBCluster, ordinal int32, https bool) string
func memberEndpoint(endpoint func(...) string, c *v1alpha1.ArcadeDBCluster, ordinal int32) string // from status.members[].https
func caBundle(ctx, reader client.Reader, c *v1alpha1.ArcadeDBCluster) ([]byte, error) // ca.crt of status.tls.secretName; nil without TLS
// worker.Config.CA string `json:"ca,omitempty"` // PEM
```

- [ ] **Step 1: Write the failing tests.** Transport: against `httptest` TLS servers, a certificate of the CA is accepted, another CA, another name, an expired one and TLS 1.1 are refused; the same bundle gives the same transport; a redirect from HTTPS to HTTP is refused. `status.Compute` sets `https` from the pod. envtest: `observe` asks `https://...:2490` for a pod with the port and `http://...:2480` for one without, in the same cluster; after a TLS error no plain request follows. Run Jobs: the config has the URL of each member by its state, and the bundle.
- [ ] **Step 2: Run** `make test`. Expected: FAIL. **Implement.** `observe` uses the pod it just listed; everything after `status.Compute` uses `memberEndpoint`. The cache matters: a new transport per reconcile would leak connections.
- [ ] **Step 3: Run** `make test`. Expected: PASS. **Commit** `feat: talk to members over verified HTTPS`

### Task 6: Rolls in the upgrade logic

**Files:** Modify `internal/controller/upgrade.go`, `arcadedbcluster_controller.go` (`consumedAnnotations`), `upgrade_test.go`.

**Interfaces - Consumes:** `status.securityRoll`, kinds of Task 4. **Produces:** an upgrade that starts with `securityRoll.revision` empty records its target revision there, and clears `securityRoll` when it completes.

- [ ] **Step 1: Write the failing tests**, with the existing fakes:
  - `HTTPSOn`, three members, leader 0: restart 2, transfer the leadership to 2, then restart 1 and 0. Also when the leader is 2: restart 1 first, transfer to 1.
  - Every other kind keeps today's order.
  - Two members, `Renewal` and `NewCA`: both restart without `allow-disruptive-upgrade`, the second only when the first is settled; an annotation that is there stays.
  - Two members, `HTTPSOn`: waits with `NeedsThreeMembers`.
  - Two members, `Renewal`, and another template change arrives (the revision is not the recorded one): waits with `NeedsThreeMembers`. The template is one object, so the renewal cannot go on without the other change.
  - A paused roll completes after the resume annotation and clears `securityRoll`.
- [ ] **Step 2: Run** `make test`. Expected: FAIL. **Implement**: the early transfer is the existing `TransferLeader` step, entered from `selectNext` once one member is settled on the target while an outdated member leads. After it, the old leader is an ordinary follower. `disruptiveTwoMembers` is also true for an exempt roll.
- [ ] **Step 3: Run** `make test`. Expected: PASS. **Commit** `feat: roll order and small clusters for TLS changes`

### Task 7: Certificates in the reconcile

**Files:** Create `internal/controller/certificate.go`, `security.go`, `certificate_test.go`, `testdata/crds/certificates.yaml` (a minimal `cert-manager.io/v1` `Certificate` CRD for envtest); modify `arcadedbcluster_controller.go`, `scale.go`, `metrics.go`, RBAC, chart rules and `charts/arcadedb-operator/tests/rules_test.yaml`.

**Interfaces - Consumes:** Tasks 1 to 6. **Produces:**

```go
// source reads and checks the material; reason is one of the TLSReady reasons, "" when good.
func (r *ArcadeDBClusterReconciler) source(ctx, c, src v1alpha1.TLSSpec) (m *tlsmaterial.Material, reason, msg string, err error)
// reconcileSecurity runs between gateUpgrade and applyOwned and returns the settings to render.
// hold keeps the image of the live template. ready is false for a new cluster that has to wait.
func (r *ArcadeDBClusterReconciler) reconcileSecurity(ctx, c, gate upgradeGate) (s resources.Settings, hold, ready bool, err error)
```

- [ ] **Step 1: Write the failing envtest cases.**
  - New cluster: no StatefulSet until the Secret is there and good; then HTTPS and replication from the first template. `TLSReady` goes `SecretMissing`, `CertificateInvalid`, `AsExpected`.
  - `issuerRef`: the `Certificate` is created and owned; `CertificatePending` until `<name>-tls-source` has data; a changed `extraDnsNames` patches it; a client that answers `NoKindMatchError` gives `CertManagerMissing` and everything else of the reconcile goes on.
  - Running cluster: adding `tls` writes the copy, then the status, then the template; HTTPS rolls and `TLSReady` is False with `RestartRequired`.
  - Renewal: one roll, the old copy is deleted only when no pod refers to it. New CA: two rolls, with an operator restart between any two writes; CAs in each template as in `TestNext`.
  - Bad new material: the template and pods stay as they are, `Available` stays True. The two edits of Review Focus 1.
  - Review Focus 4 and 5.
  - Order: a changed image and `tls` in one edit: first an upgrade of the image only, then the HTTPS roll. An image changed during a security roll waits for its end, unless the roll is paused.
  - A closed pre-upgrade gate keeps the whole template, a renewal included.
  - `replication: false` accepts a certificate without client auth.
  - Scale-up to a member the certificate does not cover: not scaled, `Progressing` False with `CertificateNameMissing` and the name.
  - `tls` removed while replication is on: `TLSReady` stays with `RestartRequired`, a renewal still rolls from the source in the status.
  - `CertificateExpiring`: not at 15 days, set at 13, cleared after the renewal reached every member. The gauge `arcadedb_operator_certificate_expiry_timestamp_seconds{namespace,cluster}` exists only with TLS and goes with the cluster.
- [ ] **Step 2: Run** `make test`. Expected: FAIL. **Implement.** A new step is planned only with no `fullRestart`, no scale-down, no image change pending, and no upgrade or a paused one. `reconcileSecurity` stores the planner's `Settings` and `securityRoll` in one status write. Until Task 8, a `FullRestart` step is reported as `RestartRequired`.
- [ ] **Step 3:** add the RBAC markers of the Global Constraints, each with its reason, like the existing ones; regenerate; extend the chart test.
- [ ] **Step 4: Run** `make test` and `helm unittest charts/arcadedb-operator`. Expected: PASS. **Commit** `feat: TLS certificates from a Secret or cert-manager`

### Task 8: Full restart

**Files:** Create `internal/controller/fullrestart.go`, `fullrestart_test.go`; modify `security.go`, `run_claim.go`, `arcadedbcluster_controller.go`.

**Interfaces - Produces:** `AnnotationAllowFullRestart`; `func (r *ArcadeDBClusterReconciler) reconcileFullRestart(ctx, c, sts) (done bool, err error)`, called instead of `reconcileScale` and `upgradeBehindGate` while `status.fullRestart` is set.

- [ ] **Step 1: Write the failing envtest cases.**
  - Replication on, with the annotation: one status write with `fullRestart` and the new settings, then the template, then **all** outdated pods deleted in one reconcile, then done when all members are settled on the target. The annotation is gone once the start is stored.
  - Without it: `RestartRequired`, no pod deleted. A pod deleted by hand meanwhile comes back with the settings in use (Review Focus 3).
  - A running backup is waited for, and `runBlocked` holds back new runs, also while the restart runs.
  - An operator restart after each write goes on without deleting a pod of the target revision.
  - Not settled within `stepTimeout`: `Degraded` with `FullRestartFailed`, `failed` true. Members that come back later complete it.
  - Undo after a failure: spec set back, annotation again: another full restart to the previous settings, though the cluster is not Available. The same with another image as the fix. Without the annotation the template does not move.
  - One member: every change without the annotation, the undo too.
  - Expired certificate (fixed clock), members unreachable, good source: blocked, then restarted with the annotation.
  - The annotation set while nothing waits is removed and no pod is touched. Set in the same edit as the change, it counts.
- [ ] **Step 2: Run** `make test`. Expected: FAIL. **Implement.** Pods are deleted with a UID precondition, as in `deletePod`. The StatefulSet is never scaled to 0: members that still stop while others start cannot form a second majority.
- [ ] **Step 3: Run** `make test`. Expected: PASS. **Commit** `feat: full restart for changes members cannot mix`

### Task 9: Cluster token

**Files:** Create `internal/controller/token.go`, `token_test.go`; modify `security.go`.

**Interfaces - Produces:** `func (r *ArcadeDBClusterReconciler) token(ctx, c, fresh bool) (st v1alpha1.ClusterTokenStatus, reason, msg string, err error)`.

- [ ] **Step 1: Write the failing envtest cases.**
  - New cluster: a 64-digit hex token in an owned `<name>-cluster-token`, its copy mounted from the first template, source `Generated`. `status.clusterToken` is in the **same** status write as `initialPeers`: later, a cluster with `initialPeers` and without it is an existing one.
  - Existing cluster (status without `clusterToken`): `Derived`, no Secret, no template change.
  - New cluster with a token argument in `extraArgs`: source `ExtraArgs`, nothing generated.
  - `clusterToken: {}` and `secretName` on an existing cluster: `Progressing` with `RestartRequired`, then a full restart. Likewise a token argument added, changed or removed in `extraArgs`, and moving from one to `ha.clusterToken` in one edit: until the restart the template keeps the old argument.
  - The named Secret edited in place: the copy stays, `RestartRequired`.
  - The generated Secret deleted: it comes back with the same value.
  - A token under 32 characters after trimming, a missing Secret or key: refused with a reason; a new cluster waits, a running one does not change.
  - A `<name>-cluster-token` that the cluster does not own is not used or overwritten: `TokenSecretConflict`.
  - `ha.clusterToken` removed: after a successful restart nothing changes, after a failed one it is the undo.
  - The token is in no Event, condition or status.
- [ ] **Step 2: Run** `make test`. Expected: FAIL. **Implement** with `crypto/rand`. The suffix of a copy comes from the cluster's uid and resourceVersion, as in `newAttempt`.
- [ ] **Step 3: Run** `make test`. Expected: PASS. **Commit** `feat: a cluster token of its own`

### Task 10: End-to-end tests

**Files:** Create `test/e2e/tls_test.go`, `test/e2e/tlstools.go`; modify `test/e2e/writeload.go` (HTTPS with a CA), `e2e_test.go` (`TestMain` installs cert-manager, pinned version), the e2e workflow if 150 minutes no longer fit.

- [ ] **Step 1: Write the tests.**
  - `TestTLSFromCertManager`: three members; each answers on 2490 with the CA; a plain TCP gRPC preface to 2434 is refused; scale to 4; a backup and a restore work and the worker config has only `https://` URLs.
  - `TestRenewalAndNewCA`: under the write load through the client Service on HTTPS, delete the source Secret so that cert-manager issues again, then change the issuer to another CA. Every acknowledged write is there, and no member was not Ready together with another one.
  - `TestTurnOnTLSAndToken`: a plain cluster with data and a derived token (the template of the operator version before this one); add `tls`: HTTPS rolls. Then the annotation with `clusterToken: {}`: one full restart, replication is encrypted, the data is there, and a write sent to a follower succeeds, which proves the token and the HTTPS forward.
  - `TestOneMemberRenews`: the renewal restarts it without an annotation.
- [ ] **Step 2: Run** `make test-e2e`, all of it. Expected: PASS, the existing 10 included.
- [ ] **Step 3: Commit** `test: TLS and cluster token on kind`

### Task 11: Documentation

**Files:** Modify `README.md`, `config/samples/`, chart `README`/`NOTES.txt` where they mention plain HTTP; create a NetworkPolicy example in `config/samples/`.

- [ ] **Step 1: Write** a section "TLS and cluster token": both sources with an example each, the names a certificate needs, `ca.crt` required and why ACME does not work, what rolls and what needs a full restart, `allow-full-restart` (not in Git), renewal restarts one- and two-member clusters by itself, expiry and the gauge, moving from a derived token. Update the spec table, the conditions and reasons, the annotations, the limits of the spec ("Limits to document"), the rights on Secrets, and that the `Certificate` object stays after `tls` is removed. Remove "No TLS", "No cluster token" and the sentence on HTTP in the backup limits.
- [ ] **Step 2: Check** that every reason, annotation and metric name in the README exists in the code (`grep`), and that the samples pass `kubectl apply --dry-run=server` on the kind cluster.
- [ ] **Step 3: Commit** `docs: TLS and cluster token`
