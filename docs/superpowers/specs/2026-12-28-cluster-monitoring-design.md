# ArcadeDB Kubernetes operator - cluster monitoring design

Issue: ArcadeData/arcadedb-operator#28, first point. Items marked **(call)** were settled by the author, not by the
maintainer, and are open to correction.

## Intent

Prometheus should collect the metrics of the members of a cluster with one switch. A ServiceMonitor alone is not enough: a server
has no `/prometheus` endpoint until its Prometheus plugin is on, and by default the endpoint asks for a login.

Checked on 26.12.1 and 27.1.1-SNAPSHOT: without the plugin `/prometheus` answers 404; with `arcadedb.server.plugins` set to
`PrometheusMetricsPlugin` it answers 401 without a login, and 200 with one, also for a user without any database. On 26.12.1,
`arcadedb.serverMetrics.prometheus.requireAuthentication=false` makes it answer 200 to everybody.

## Goals

- One field turns the endpoint on and creates a ServiceMonitor that fits the cluster, with and without TLS.
- A cluster that does not use it keeps its pod template byte for byte.
- A problem with the ServiceMonitor never holds back anything else.

## Non-goals

- Dashboards, alert rules, OTLP and tracing.
- A ServiceMonitor for the operator itself in the chart: `config/prometheus` has one.
- Creating the user that Prometheus logs in with.

## Approaches

1. **The operator turns the plugin on and owns the ServiceMonitor** - chosen by the maintainer. Most code, and nothing to keep
   in step by hand.
2. **The operator owns only the ServiceMonitor**, the user sets the plugin in `ha.extraArgs`. Without the argument every scrape
   fails. Rejected.
3. **Documentation only.** The user has to change the ServiceMonitor with each change of TLS. Rejected.

## API

```yaml
spec:
  monitoring:
    enabled: true                         # default false
    credentialsSecret: arcadedb-metrics   # optional, keys username and password
    labels: {release: prometheus}         # optional, added to the ServiceMonitor
```

- Without `credentialsSecret` the endpoint needs no login (decided by the maintainer). With it the login stays, and the
  ServiceMonitor names the Secret. The operator never reads that Secret.
- `labels` **(call)**: many installs of Prometheus, such as kube-prometheus-stack with its defaults, take only the ServiceMonitors
  with a certain label. They cannot replace the labels that the operator sets.
- With `monitoring.enabled`, `ha.extraArgs` may not set `arcadedb.serverMetrics` or `arcadedb.serverMetrics.prometheus.*`: they come
  last and would win. The other settings of `arcadedb.serverMetrics.*` stay allowed.
- `ha.extraArgs` may still set `arcadedb.server.plugins`, or nobody could have both monitoring and, say, the Postgres plugin. See below.
- No field for the interval **(call)**: the one of Prometheus applies.

## The server arguments

- `-Darcadedb.server.plugins=PrometheusMetricsPlugin`. When `ha.extraArgs` sets the plugins, the last such argument gets
  `,PrometheusMetricsPlugin` at its end instead, unless it names the plugin already. The Raft plugin is found by itself: with
  the argument set, the server still loads it.
- `-Darcadedb.serverMetrics.prometheus.requireAuthentication=false`, only without `credentialsSecret`.
- They stand before `-Darcadedb.ha.clusterName`, as `WithSettings` expects the arguments of TLS and the token right behind it.
- They come from the spec, like `ha.extraArgs`. So a change of them restarts the members like an upgrade, one at a time, and waits
  for the same things. A change of `labels`, or of the name in `credentialsSecret`, restarts nothing.

## The ServiceMonitor

- Named like the cluster, in its namespace, and owned by it. Unstructured, like the Certificate of cert-manager, so there is no new
  dependency.
- It selects the headless Service, which also lists the members that are not Ready. Both Services have the same labels today, and
  selecting both would scrape each member twice. The headless one gets the label `arcadedb.com/service: headless`; that
  changes no pod.
- One endpoint, path `/prometheus`. Port `http`, or `https` when the cluster runs on HTTPS now, not when the spec asks for it.
- With HTTPS: the CA is `ca.crt` of the copy of the certificate in use, and `serverName` is the name of member 0. Every member has
  the same certificate and it must cover that name, while Prometheus connects by address.
- With `credentialsSecret`: `basicAuth` with its keys `username` and `password`.
- `targetLabels: [app.kubernetes.io/instance]`, which says the cluster **(call)**. Not a label `cluster`: that one often names the
  Kubernetes cluster.
- During a restart that turns monitoring, the login or HTTPS on or off, scrapes of some members fail for a while. Accepted **(call)**.
  When the login is taken away, all of them fail at first: the `basicAuth` goes at once, and a member asks for the login until its
  restart. The README says so.

## Condition `MonitoringReady`

Present while `monitoring` is on. Its problems also give a Warning Event, once each. They do not make the cluster `Degraded` **(call)**.

| Status | Reason | When |
|---|---|---|
| `True` | `AsExpected` | The ServiceMonitor is as it should be. It does not say that Prometheus scrapes it. |
| `False` | `PrometheusOperatorMissing` | The kind ServiceMonitor does not exist. The endpoint is on all the same. |
| `False` | `ServiceMonitorConflict` | One with this name exists and does not belong to the cluster. It is not touched. |
| `False` | `ServiceMonitorFailed` | The API server refused the read or the write; the message says why. |
| `Unknown` | `ServiceMonitorPending` | Stored right before the first ServiceMonitor is created, for a moment. |

Without that last one, a ServiceMonitor whose status was never stored would stay for ever when monitoring is turned off in the
meantime **(call)**.

Turning monitoring off deletes the ServiceMonitor, if it belongs to the cluster, and then removes the condition. Until that has worked
the condition stays, so a restarted operator tries again. Without the condition and with monitoring off, no ServiceMonitor is read.

## Rights

`monitoring.coreos.com/servicemonitors`: `get`, `create`, `patch`, `delete`. Read uncached and never watched, as the kind may not
exist. It is namespaced, so the namespace mode has it in its Role. A foreign edit is undone at the next reconcile.

## Security

- `/prometheus` is on the ports of the API, 2480 and 2490. Without `credentialsSecret`, whoever reaches one of them reads the
  metrics, also through an Ingress. They show the names of the databases that were used, with counts and times. The rest of the API still asks for a login. The README says so, and recommends
  `credentialsSecret` for a cluster that can be reached from outside.
- With `credentialsSecret` but without TLS, Prometheus sends the password in clear. The README recommends a user of its own without
  any database, never `root`.

## Tests

- `internal/resources`: the template without monitoring is the golden one; the arguments with and without a Secret; the merge into
  the plugins of `extraArgs` (none, one, several, already there); `WithSettings` with monitoring on; the ServiceMonitor with and
  without HTTPS and a Secret.
- `api/v1alpha1`: the arguments that are refused, and those that stay allowed.
- Controller specs, with the CRD of ServiceMonitor in envtest: created, repaired, follows HTTPS and a renewed certificate, deleted
  when turned off, left alone when foreign, kind missing, and that none of these holds back a scale or an upgrade.
- e2e: on a cluster with TLS and `credentialsSecret`, a scrape of each member as the ServiceMonitor describes it, with its CA and
  name. It needs only the CRD, not Prometheus **(call)**. On a cluster without a Secret, a scrape without a login.

## Left to the builder

File and function names, the texts of messages, and the split of the work into commits.
