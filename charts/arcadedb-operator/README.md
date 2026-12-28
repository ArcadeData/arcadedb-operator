# ArcadeDB operator

Runs highly available [ArcadeDB](https://arcadedb.com) clusters on Kubernetes: Raft replication, scaling, upgrades one member at
a time, backups to S3 and restores, TLS, metrics for Prometheus, and the replacement of a member whose node is gone.

Minimum ArcadeDB version: 26.12.1 for clusters and restores, 27.1.1 for backups and encrypted replication.

## Install

```sh
helm install arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
  -n arcadedb-operator --create-namespace
```

This watches every namespace. With `--set watchNamespace=<namespace>` the operator watches only that one, with a namespaced
Role; the CRDs are cluster-scoped all the same. In that case add `-n <namespace>` to both commands below, as the operator sees
no cluster in another namespace.

Then create a cluster:

```sh
kubectl create secret generic arcadedb-root --from-literal=rootPassword="$(openssl rand -hex 16)"
kubectl apply -f - <<YAML
apiVersion: arcadedb.com/v1alpha1
kind: ArcadeDBCluster
metadata:
  name: demo
spec:
  version: "26.12.1"
  replicas: 3
  credentialsSecret: arcadedb-root
YAML
```

## Upgrade

Helm does not update CRDs, so apply them first. `--force-conflicts` takes over the fields that Helm owns since the install:

```sh
helm show crds oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> \
  | kubectl apply --server-side --force-conflicts -f -
helm upgrade arcadedb-operator oci://ghcr.io/arcadedata/charts/arcadedb-operator --version <version> -n arcadedb-operator
```

## Documentation

The [README of the operator](https://github.com/ArcadeData/arcadedb-operator#readme) describes every field, condition, Event and
limit. The values of the chart are explained in its
[`values.yaml`](https://github.com/ArcadeData/arcadedb-operator/blob/main/charts/arcadedb-operator/values.yaml).
