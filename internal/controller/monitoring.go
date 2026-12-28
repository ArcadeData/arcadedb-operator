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
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

const (
	// Reasons of MonitoringReady, besides AsExpected.
	reasonPrometheusOperatorMissing = "PrometheusOperatorMissing"
	reasonServiceMonitorConflict    = "ServiceMonitorConflict"
	reasonServiceMonitorFailed      = "ServiceMonitorFailed"
	// reasonServiceMonitorPending is stored right before the ServiceMonitor is created, see recordMonitoring.
	reasonServiceMonitorPending = "ServiceMonitorPending"
)

// reconcileMonitoring brings the ServiceMonitor in line with spec.monitoring, and the condition MonitoringReady with the
// result. No problem with it is an error: monitoring is no reason to stop looking after the members. stored is the status as
// it is stored. The condition stays until the ServiceMonitor is gone; without it nothing is read for a cluster that has
// monitoring off. conflict is true when the cluster changed since it was read: the caller starts again from a fresh read.
func (r *ArcadeDBClusterReconciler) reconcileMonitoring(ctx context.Context, c *v1alpha1.ArcadeDBCluster, stored *v1alpha1.ArcadeDBClusterStatus, s resources.Settings) (conflict bool) {
	if resources.Monitored(c) {
		reason, msg, conflict := r.applyServiceMonitor(ctx, c, stored, s)
		if !conflict {
			r.setMonitoringReady(c, reason, msg)
		}
		return conflict
	}
	if meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionMonitoringReady) == nil {
		return false
	}
	if err := r.deleteServiceMonitor(ctx, c); err != nil {
		r.setMonitoringReady(c, reasonServiceMonitorFailed, "monitoring is off, but its ServiceMonitor cannot be deleted: "+err.Error())
		return false
	}
	meta.RemoveStatusCondition(&c.Status.Conditions, v1alpha1.ConditionMonitoringReady)
	return false
}

// applyServiceMonitor returns the reason and the message of the condition, or conflict, see reconcileMonitoring.
func (r *ArcadeDBClusterReconciler) applyServiceMonitor(ctx context.Context, c *v1alpha1.ArcadeDBCluster, stored *v1alpha1.ArcadeDBClusterStatus, s resources.Settings) (reason, msg string, conflict bool) {
	want := resources.ServiceMonitor(c, s)
	have, err := r.serviceMonitor(ctx, c)
	switch {
	case apierrors.IsNotFound(err):
		if err = controllerutil.SetControllerReference(c, want, r.Scheme); err != nil {
			break
		}
		if meta.FindStatusCondition(stored.Conditions, v1alpha1.ConditionMonitoringReady) == nil {
			if err = r.recordMonitoring(ctx, c, stored); apierrors.IsConflict(err) {
				return "", "", true
			} else if err != nil {
				break
			}
		}
		if err = r.Create(ctx, want); apierrors.IsNotFound(err) {
			// The CRD was removed after this process had seen it.
			reason, msg = prometheusOperatorMissing()
			return reason, msg, false
		}
	case err == nil && !metav1.IsControlledBy(have, c):
		return reasonServiceMonitorConflict, fmt.Sprintf("a ServiceMonitor %q exists and does not belong to this cluster: delete or rename it", want.GetName()), false
	case err == nil:
		// As a whole, so that what is not wanted any more goes too.
		patched := have.DeepCopy()
		patched.SetLabels(want.GetLabels())
		patched.Object["spec"] = want.Object["spec"]
		if !apiequality.Semantic.DeepEqual(patched.Object, have.Object) {
			err = r.Patch(ctx, patched, client.MergeFrom(have))
		}
	}
	switch {
	case meta.IsNoMatchError(err):
		reason, msg = prometheusOperatorMissing()
		return reason, msg, false
	case err != nil:
		return reasonServiceMonitorFailed, "the ServiceMonitor cannot be read or written: " + err.Error(), false
	}
	return reasonAsExpected, "the ServiceMonitor is as it should be", false
}

func prometheusOperatorMissing() (reason, msg string) {
	return reasonPrometheusOperatorMissing, "there is no kind ServiceMonitor, which comes with the Prometheus Operator: install it, " +
		"or let Prometheus scrape /prometheus of the members in another way"
}

// recordMonitoring stores the condition before the first ServiceMonitor is created. Otherwise one whose status was never
// stored would stay for ever when monitoring is turned off in the meantime: only the condition tells that it may be there. What
// this reconcile computed so far is not stored with it.
func (r *ArcadeDBClusterReconciler) recordMonitoring(ctx context.Context, c *v1alpha1.ArcadeDBCluster, stored *v1alpha1.ArcadeDBClusterStatus) error {
	record := c.DeepCopy()
	stored.DeepCopyInto(&record.Status)
	meta.SetStatusCondition(&record.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionMonitoringReady, Status: metav1.ConditionUnknown, Reason: reasonServiceMonitorPending,
		Message: "the ServiceMonitor is about to be created", ObservedGeneration: c.Generation,
	})
	if err := r.writeStatus(ctx, record); err != nil {
		return err
	}
	c.ResourceVersion = record.ResourceVersion
	return nil
}

// deleteServiceMonitor deletes the ServiceMonitor of the cluster, and leaves one of somebody else alone.
func (r *ArcadeDBClusterReconciler) deleteServiceMonitor(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	have, err := r.serviceMonitor(ctx, c)
	if err == nil && metav1.IsControlledBy(have, c) {
		uid := have.GetUID()
		err = r.Delete(ctx, have, client.Preconditions{UID: &uid})
	}
	if meta.IsNoMatchError(err) {
		return nil
	}
	return client.IgnoreNotFound(err)
}

// serviceMonitor reads the ServiceMonitor uncached: a cached read would start to watch a kind that may not exist.
func (r *ArcadeDBClusterReconciler) serviceMonitor(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (*unstructured.Unstructured, error) {
	have := &unstructured.Unstructured{}
	have.SetGroupVersionKind(resources.ServiceMonitorKind)
	return have, r.reader().Get(ctx, client.ObjectKeyFromObject(c), have)
}

// setMonitoringReady sets the condition, which is True only for AsExpected, with an Event for every new problem. It never
// makes the cluster Degraded.
func (r *ArcadeDBClusterReconciler) setMonitoringReady(c *v1alpha1.ArcadeDBCluster, reason, msg string) {
	status, prev := metav1.ConditionFalse, meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionMonitoringReady)
	if reason == reasonAsExpected {
		status = metav1.ConditionTrue
	} else if prev == nil || prev.Reason != reason {
		r.event(c, corev1.EventTypeWarning, reason, bounded(msg, maxEventMessage))
	}
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionMonitoringReady, Status: status, Reason: reason, Message: bounded(msg, maxConditionMessage), ObservedGeneration: c.Generation,
	})
}
