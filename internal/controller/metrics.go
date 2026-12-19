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
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

var (
	actionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "arcadedb_operator_actions_total",
		Help: "Actions the operator took on a cluster, by action.",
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

	// The results of the scheduled backups, taken from the status of the schedules. There is no label for the database: the
	// status of the backups has the details.
	backupLastSuccess = backupGauge("last_success_timestamp_seconds", "End of the last scheduled backup that succeeded, as a Unix time.")
	backupDuration    = backupGauge("duration_seconds", "Time the last finished scheduled backup took.")
	backupBytes       = backupGauge("bytes", "Size of all archives of the last finished scheduled backup.")
	backupFailed      = backupGauge("failed_databases", "Databases the last finished scheduled backup did not store. "+
		"It is 0 also for a backup that failed before it had a list of databases.")
)

func init() {
	metrics.Registry.MustRegister(actionsTotal, reconcileErrorsTotal, upgradeStepSeconds,
		backupLastSuccess, backupDuration, backupBytes, backupFailed)
}

func backupGauge(name, help string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "arcadedb_operator_backup_" + name, Help: help},
		[]string{"namespace", "cluster", "schedule"})
}

// setBackupMetrics publishes the results in the status of a schedule. What is not known yet has no series.
func setBackupMetrics(s *v1alpha1.ArcadeDBBackupSchedule) {
	labels := []string{s.Namespace, s.Spec.Template.ClusterRef, s.Name}
	if t := s.Status.LastSuccessfulTime; t != nil {
		backupLastSuccess.WithLabelValues(labels...).Set(float64(t.Unix()))
	}
	if run := s.Status.LastRun; run != nil {
		backupDuration.WithLabelValues(labels...).Set(float64(run.DurationSeconds))
		backupBytes.WithLabelValues(labels...).Set(float64(run.Bytes))
		backupFailed.WithLabelValues(labels...).Set(float64(run.FailedDatabases))
	}
}

// dropBackupMetrics removes the series of a schedule, for every cluster it had.
func dropBackupMetrics(namespace, schedule string) {
	for _, g := range []*prometheus.GaugeVec{backupLastSuccess, backupDuration, backupBytes, backupFailed} {
		g.DeletePartialMatch(prometheus.Labels{"namespace": namespace, "schedule": schedule})
	}
}
