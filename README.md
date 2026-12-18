# ArcadeDB Operator

A Kubernetes operator for [ArcadeDB](https://arcadedb.com). It manages Raft-replicated ArcadeDB clusters through an `ArcadeDBCluster` custom resource (`arcadedb.com/v1alpha1`).

Status: phase 1 in development. See `docs/superpowers/specs/2026-12-18-operator-mvp-design.md` for the design.

## Build and test

Requires Go 1.26 or later.

```sh
make build   # build the manager binary
make test    # unit and envtest tests (downloads the envtest binaries on first run)
make lint    # golangci-lint
make manifests generate   # regenerate the CRD and deepcopy code after editing api/
```

## License

Apache License 2.0, see [LICENSE](LICENSE).
