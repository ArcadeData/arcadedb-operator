/*
Copyright 2026 Arcade Data Ltd.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const namespaceLabel = "namespace"

var (
	actionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "arcadedb_operator_actions_total",
		Help: "Actions the operator took on a cluster, by action. replace_member counts the members that were replaced after " +
			"the loss of their node, next to the remove_peer, delete_pvc and delete_pod that this took.",
	}, []string{"action"})

	reconcileErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "arcadedb_operator_reconcile_errors_total",
		Help: "Reconciles that returned an error.",
	})

	upgradeStepSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "arcadedb_operator_upgrade_step_seconds",
		Help:    "Time an upgrade step took, by step.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12),
	}, []string{"step"})

	certificateExpiry = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "arcadedb_operator_certificate_expiry_timestamp_seconds",
		Help: "When the first certificate that a member of the cluster runs on expires, as a Unix time. Without TLS there is no series.",
	}, []string{namespaceLabel, "cluster"})

	// The results of the scheduled backups, taken from the status of the schedules. There is no label for the database: the
	// status of the backups has the details.
	backupLastSuccess = backupGauge("last_success_timestamp_seconds", "End of the last scheduled backup that succeeded, as a Unix time. "+
		"It is 0 when backups have finished and none has succeeded.")
	backupDuration = backupGauge("duration_seconds", "Time the last finished scheduled backup took.")
	backupBytes    = backupGauge("bytes", "Size of all archives of the last finished scheduled backup.")
	backupFailed   = backupGauge("failed_databases", "Databases the last finished scheduled backup did not store. "+
		"It is 0 only when the backup succeeded: one that failed before it had a list of databases counts those of its spec, or 1.")
)

func init() {
	metrics.Registry.MustRegister(actionsTotal, reconcileErrorsTotal, upgradeStepSeconds, certificateExpiry,
		backupLastSuccess, backupDuration, backupBytes, backupFailed)
}

// setExpiryMetric publishes the expiry, or removes the series when it is zero.
func setExpiryMetric(namespace, cluster string, expiry time.Time) {
	if expiry.IsZero() {
		certificateExpiry.DeleteLabelValues(namespace, cluster)
		return
	}
	certificateExpiry.WithLabelValues(namespace, cluster).Set(float64(expiry.Unix()))
}

func backupGauge(name, help string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "arcadedb_operator_backup_" + name, Help: help},
		[]string{namespaceLabel, "cluster", "schedule"})
}

// setBackupMetrics publishes the results in the status of a schedule. Before the first finished backup there is no series.
// After it there is always a last success, 0 when there was none, so that an alert on its age has something to look at.
func setBackupMetrics(s *v1alpha1.ArcadeDBBackupSchedule, now time.Time) {
	labels := []string{s.Namespace, s.Spec.Template.ClusterRef, s.Name}
	if run := s.Status.LastRun; run != nil {
		success := 0.0
		if t := latest(now, s.Status.LastSuccessfulTime); !t.IsZero() {
			success = float64(t.Unix())
		}
		backupLastSuccess.WithLabelValues(labels...).Set(success)
		backupDuration.WithLabelValues(labels...).Set(float64(run.DurationSeconds))
		backupBytes.WithLabelValues(labels...).Set(float64(run.Bytes))
		backupFailed.WithLabelValues(labels...).Set(float64(run.FailedDatabases))
	}
}

// dropBackupMetrics removes the series of a schedule, for every cluster it had.
func dropBackupMetrics(namespace, schedule string) {
	for _, g := range []*prometheus.GaugeVec{backupLastSuccess, backupDuration, backupBytes, backupFailed} {
		g.DeletePartialMatch(prometheus.Labels{namespaceLabel: namespace, "schedule": schedule})
	}
}
