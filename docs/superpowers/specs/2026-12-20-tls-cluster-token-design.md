# ArcadeDB Kubernetes operator - TLS and cluster token design

Closes the "No TLS" and "No cluster token" limits of phases 1 and 2. Items marked **(call)** were settled by the author,
not by the maintainer, and are open to correction.

## Intent

Today the root password, client data and the replication log cross the cluster network in clear, and the token that
members trust each other by is derived from the root password. Someone who runs ArcadeDB with the operator should get
encrypted traffic from one block in the spec, with certificates that renew without anybody remembering to do it.

## Goals

- `spec.tls` encrypts HTTPS **and** the Raft replication between members (maintainer's decision).
- The certificate comes from a Secret the user provides, or from cert-manager (maintainer's decision).
- A renewed certificate, also one from a new CA, reaches every member without stopping the cluster.
- New clusters get a random cluster token of their own.
- TLS can be turned on and off on a running cluster, and the token changed.
- The operator and the backup and restore Jobs use HTTPS and verify it.

## Non-goals

- An operator-run CA. It can be added later as a third source.
- Closing port 2480: the server always opens it. Proposed as a separate server issue; until then the README documents a
  NetworkPolicy.
- Reloading a certificate without a restart: both channels read it only when the server starts. A server issue too.
- TLS for other protocols (Bolt, Postgres, gRPC), which the operator does not expose, and for the metrics endpoint.
- HTTPS client certificates.

## Anti-goals

- Upgrading the operator must not restart any existing cluster: without `tls` and with a derived token, the pod template
  stays byte for byte what it is today.
- A bad certificate must never restart a pod.
- The operator never falls back to plain HTTP for a member that serves HTTPS, and never skips verification.
- No full stop of a cluster unless the user asked for that one.

## Approaches considered

Where certificates come from:

- **1. A Secret only.** Least code, but the user must get every name right and renew by hand.
- **2. A Secret or cert-manager** - chosen by the maintainer. Matches arcadedb-helm. cert-manager writes an ordinary
  Secret, so everything after that is one code path.
- **3. A CA run by the operator.** Nothing to install, but the most code, a CA key held by the operator, and a new CA per
  cluster for clients to trust.

How the material reaches the pods **(call)**:

- **Mount the source Secret.** Simple, but the server needs a password-protected PKCS12 keystore for HTTPS, a pod that
  restarts by itself would pick up unchecked material, and a change of CA would split the cluster.
- **A checked copy made by the operator** - chosen. The operator validates the source and writes an immutable Secret of its
  own with a content-dependent name. A new name is a new pod template, so the existing upgrade logic does the roll.

## API

```yaml
spec:
  tls:
    secretName: demo-tls          # exactly one of secretName and issuerRef
    issuerRef: {kind: ClusterIssuer, name: my-ca}   # kind defaults to Issuer, group to cert-manager.io
    extraDnsNames: [db.example.com]                 # only with issuerRef
    replication: true             # default; false leaves Raft in clear
  ha:
    clusterToken:
      secretName: demo-token      # optional, key clusterToken; without it the operator generates one
```

- The rule that rejects `spec.tls` goes away.
- With `tls`, `ha.extraArgs` may not contain `arcadedb.ssl.*` or `arcadedb.ha.tls.*`; with `ha.clusterToken`, no
  `arcadedb.ha.clusterToken*`. Extra arguments come last and would silently win.
- Status: `status.tls` (Secret in use, expiry, whether HTTPS and replication are encrypted now), `status.clusterToken`
  (`Derived`, `Generated`, `Secret` or `ExtraArgs`, and the Secret in use), `status.fullRestart` from the start of one until
  it has succeeded or was undone. `status.tls` also keeps the source of the certificate.
- Condition `TLSReady`, present with `spec.tls` and for as long as any member uses TLS. False with a reason: `SecretMissing`, `CertManagerMissing`,
  `CertificatePending`, `CertificateInvalid`, `RestartRequired`. A problem with new material while the members run on good
  material does not change `Available`.

## Certificate

**Source Secret**: `tls.crt` (leaf first, then intermediates), `tls.key`, `ca.crt` (one or more CAs). `ca.crt` is required:
members verify each other with it. An ACME issuer therefore does not work, and the message says so.

**With `issuerRef`** the operator owns a `Certificate` named after the cluster, writing to `<name>-tls-source`: usages
server auth and client auth, ECDSA P-256, PKCS#8, and these names:

- `<name>`, `<name>.<ns>`, `<name>.<ns>.svc`, `<name>.<ns>.svc.cluster.local`
- `*.<name>-headless.<ns>.svc`, `*.<name>-headless.<ns>.svc.cluster.local`
- `localhost` and `extraDnsNames`

The wildcards cover every member, so scaling needs no new certificate. Duration and renewal time are cert-manager's
defaults **(call)**. The operator has no compile-time dependency on cert-manager, and clusters without `issuerRef` work
where it is not installed.

**Checks before use**: the key matches the certificate; RSA or ECDSA; valid now; the chain verifies against `ca.crt`; with
replication both usages are present; both forms of every member's pod name are covered (wildcard or listed). A missing
client Service name is only a Warning Event, because members do not need it. A scale-up to a member whose name is not
covered waits and says so.

**The operator's copy**, `<name>-tls-<hash>`: immutable, owned by the cluster, with the PEM files (key as PKCS#8), both
PKCS12 stores and their random password. The hash covers the certificate chain and the CA bundle, never the key. The pods
mount it as files; the store password goes in through the environment, as in arcadedb-helm, because the server has no file
setting for it. An unused copy is deleted once no pod refers to it.

The source is read on every reconcile, at least once a minute. Watching it would need `list` and `watch` on all Secrets.

## What changes on the pods

- HTTPS on container port 2490, named `https`. Both Services get an `https` port that targets it by name, so a member that
  does not serve HTTPS yet gets no HTTPS traffic. The `http` port stays on both.
- Raft: `arcadedb.ha.tls.enabled`, with `mutualAuth` always on.
- Probes stay on HTTP 2480, so an expired certificate does not make the kubelet kill every pod.

## New cluster

The operator waits for a valid certificate before it creates the StatefulSet. HTTPS, replication TLS and the token are on
from the first start.

## Changing a running cluster

There are two ways to apply a change.

**Rolling restart**: the existing upgrade logic, one member at a time, leader last, without the pre-upgrade backup, which
depends on the image only. It is used for:

- **Renewal**, when the new certificate verifies against the CAs the members trust now, and the one in use verifies against
  the new `ca.crt`. If either does not, it is a new CA.
- **A new CA**, in two rolls **(call)**. First every member trusts the old and the new CA but keeps its old certificate, then
  every member gets the new one. The old CA is dropped at the next renewal. One roll would leave members that do not trust
  each other.
- **Turning HTTPS on.** A member with HTTPS on forwards requests to the leader over HTTPS only, and fails while the leader
  does not serve it. So here the leadership moves to the first restarted member at once, not at the end **(call)**; then at
  most one member at a time refuses to forward.
- **Turning HTTPS off**, when replication is not encrypted. Leader last is right here.

**Order (call).** One change at a time, and an image change is always first, as its own upgrade. Until a TLS or token change
has its turn, or while it waits for the annotation, the template follows the spec in everything else and keeps the TLS and
token settings in use. Those come from the status, and token arguments in `extraArgs` from the live StatefulSet.

**Full restart**: every pod stops, then all start on the new template. It is used when members in the old and the new state
cannot work together:

- turning replication TLS on or off,
- any change of the cluster token on a running cluster, also one made in `extraArgs` **(call)**: in a roll, members with
  different tokens would answer 401 to each other's forwarded requests until the end,
- renewal after the certificate in use has expired, because the operator cannot reach the members any more.

A full restart needs the annotation `arcadedb.com/allow-full-restart: "true"`, like the existing
`allow-disruptive-upgrade`. Until it is set, `TLSReady` (or, for the token, `Progressing`) has the reason `RestartRequired`
and says what will be unavailable. The operator removes the annotation once the restart has started. The restart waits for a
running backup, restore, upgrade or scale-down, and holds back new ones. Progress is in the status, so a restarted operator
goes on with it. An annotation that is set while no change waits for it is removed, so that it cannot approve a later one
**(call)**. It should not be kept in Git.

It starts only from an `Available` cluster, with two exceptions: the certificate in use has expired, or the last full restart
failed. One has failed when the members are not back within `upgradePolicy.stepTimeout`. The cluster is then `Degraded`,
`status.fullRestart` stays open with the settings used before, and any further change of the pod template (not of the rest of the spec), with the annotation, starts
another full restart. Setting the spec back, with the annotation, therefore restores the earlier settings. The same holds for
a one-member cluster whose restart failed, without the annotation.

So adding `tls` to a running cluster turns HTTPS on by a roll, and replication TLS waits for the annotation. If the annotation
is set together with it, one full restart does both. Removing `tls` while replication is encrypted waits for it as well; until
then the members keep TLS and the operator keeps renewing from the source in the status, with its `Certificate` in place.

A one-member cluster has no peers to disagree with: every change is one restart, without the annotation.

**Small clusters and renewal** (maintainer's decision). A renewal, also one with a new CA, restarts the members of one- and
two-member clusters without asking, because a short outage is better than an expired certificate. One member: a short full
outage. Two members: one after the other, the second only when the first is back and caught up; writes stop during each
restart, so twice, or four times for a new CA. `allow-disruptive-upgrade` is not needed for a renewal, and is not used up by
one. Every other roll of a two-member cluster, turning HTTPS on or off included, needs it as today. The README states this.

**Expiry.** From 14 days before the certificate in use expires, and while the renewal has not reached every member, the
cluster is `Degraded` with the reason `CertificateExpiring` and a Warning Event. A gauge exposes the expiry time. This also
covers a renewal held back by a paused upgrade.

## Cluster token

- **New cluster**: the operator generates 32 random bytes as hex in the Secret `<name>-cluster-token`, unless
  `clusterToken.secretName` names one, or `extraArgs` sets a token.
- **Existing cluster**: keeps the derived token. Setting `ha.clusterToken: {}` or a `secretName` asks for the change.
- Members read it from a file (`arcadedb.ha.clusterTokenPath`). As with the certificate they mount an immutable copy with a
  random suffix, so a Secret edited in place cannot split the cluster: it shows as `RestartRequired`.
- If the generated Secret is deleted, the operator restores it from the copy in use.
- A token shorter than 32 characters is refused **(call)**.
- Once the cluster has restarted successfully on an explicit token, removing `ha.clusterToken` changes nothing **(call)**:
  going back to the derived one has no use. Before that, removing it undoes the change.

It does not depend on TLS. The README says that without TLS the token crosses the network in clear.

## Operator and Jobs

- For each member, HTTPS is used if its pod has the `https` port, otherwise HTTP. This is decided from the pod, never after
  a failed connection. Trust is the CA bundle of the operator's copy; the name checked is the pod's DNS name.
- The worker configuration carries one URL per member and the CA bundle (public, so it stays in the ConfigMap). A backup
  during a paused upgrade may see both kinds.
- New rights: `create` and `delete` on Secrets (today only `get`), and `get`, `create`, `patch` on
  `certificates.cert-manager.io`. Kubernetes cannot limit `create` to certain names. The README explains it, and namespace
  mode of the chart keeps it to the watched namespaces.

## Limits to document

- Port 2480 still answers in clear, so a client can still send its password over it.
- Any certificate with client auth from the same CA is accepted on the Raft port: use a CA or Issuer for this cluster only.
- The server logs a warning that the key is readable by the group; Kubernetes sets that mode with `fsGroup`.

## Versions

ArcadeDB 26.12.1, the minimum today, has every setting used here. Encrypted replication (`spec.tls.replication`, on by
default) needs 27.1.1 or later: on amd64, 26.12.1 hangs when Raft starts TLS, while it loads its TLS library
(netty-tcnative 2.0.84, fixed in 2.0.85 in 27.1.1), so no leader is elected. 26.12.1 works with `replication: false` or
without TLS. The operator does not block it but emits the Warning Event `ReplicationTLSNeedsNewerServer`, once per change
of the spec, when the image tag is a version older than 27.1.1.

## Testing

- **Unit**: certificate checks (each reason), the stores and their hash, the rendered template. One test pins the template of
  a cluster without `tls` to the one of the current release.
- **envtest**: every row of "Changing a running cluster", operator restarts in the middle of the two-roll CA change and of a
  full restart, the missing cert-manager CRD, expiry with a fixed clock.
- **kind e2e** with cert-manager: a new three-member cluster with TLS, where a plain Raft peer is refused; a backup and
  restore over HTTPS; renewal and a CA change under the existing write load with no lost write; turning TLS and the token on
  for a plain cluster with data.
- A check that Java reads the PKCS12 stores written by Go, first of all, because the design rests on it.

## Left to the builder

The PKCS12 library (its license must be Apache 2.0 compatible), the names of Events and metrics, the file layout, and how
the early leadership transfer fits into the upgrade steps.
