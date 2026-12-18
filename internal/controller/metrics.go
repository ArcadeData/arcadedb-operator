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
)

func init() {
	metrics.Registry.MustRegister(actionsTotal, reconcileErrorsTotal, upgradeStepSeconds)
}
