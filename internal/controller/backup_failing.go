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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	reasonBackupFailed   = "BackupFailed"
	reasonNoRecentBackup = "NoRecentBackup"

	// namedSchedules is how many schedules the BackupFailing condition names.
	namedSchedules = 5
)

// reportBackups sets the BackupFailing condition from the status of the schedules of the cluster, and removes it when there
// is none. It returns when the condition can next change without a change of a schedule, or zero. After an error the
// condition is as it was.
func (r *ArcadeDBClusterReconciler) reportBackups(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (time.Time, error) {
	list := &v1alpha1.ArcadeDBBackupScheduleList{}
	if err := r.reader().List(ctx, list, client.InNamespace(c.Namespace)); err != nil {
		return time.Time{}, fmt.Errorf("list backup schedules: %w", err)
	}
	schedules := slices.DeleteFunc(list.Items, func(s v1alpha1.ArcadeDBBackupSchedule) bool {
		return s.Spec.Template.ClusterRef != c.Name || !s.DeletionTimestamp.IsZero()
	})
	if len(schedules) == 0 {
		meta.RemoveStatusCondition(&c.Status.Conditions, v1alpha1.ConditionBackupFailing)
		return time.Time{}, nil
	}
	slices.SortFunc(schedules, func(a, b v1alpha1.ArcadeDBBackupSchedule) int { return cmp.Compare(a.Name, b.Name) })

	cond := metav1.Condition{
		Type: v1alpha1.ConditionBackupFailing, Status: metav1.ConditionFalse, Reason: reasonAsExpected,
		Message: "no backup schedule has a problem", ObservedGeneration: c.Generation,
	}
	var problems []string
	var lookAgain time.Time
	for i := range schedules {
		reason, msg, at := backupProblem(&schedules[i], r.now())
		if !at.IsZero() && (lookAgain.IsZero() || at.Before(lookAgain)) {
			lookAgain = at
		}
		if reason == "" {
			continue
		}
		problems = append(problems, fmt.Sprintf("schedule %s: %s", schedules[i].Name, msg))
		if cond.Status != metav1.ConditionTrue || reason == reasonBackupFailed {
			cond.Status, cond.Reason = metav1.ConditionTrue, reason
		}
	}
	if len(problems) > 0 {
		more := len(problems) - namedSchedules
		cond.Message = strings.Join(problems[:min(len(problems), namedSchedules)], "; ")
		if more > 0 {
			cond.Message += fmt.Sprintf("; %d more schedules have a problem", more)
		}
		cond.Message = bounded(cond.Message, maxConditionMessage)
	}
	meta.SetStatusCondition(&c.Status.Conditions, cond)
	return lookAgain, nil
}

// backupProblem returns why the backups of a schedule are failing, or "", and else when they will be for lack of a success.
// Two due times without a success are too many. They count from the last success, or from the moment the schedule started
// to count when that is later. Only a schedule that can run can be late.
func backupProblem(s *v1alpha1.ArcadeDBBackupSchedule, now time.Time) (reason, msg string, lookAgain time.Time) {
	st, counting := &s.Status, s.Status.Counting
	if counting == nil || counting.ClusterRef != s.Spec.Template.ClusterRef {
		// The schedule controller did not see the schedule yet, or its results are about another cluster.
		return "", "", time.Time{}
	}
	if run := st.LastRun; run != nil && run.Phase != v1alpha1.PhaseSucceeded {
		msg = fmt.Sprintf("backup %s ended %s", run.Name, run.Phase)
		if run.Reason != "" {
			msg += " (" + run.Reason + ")"
		}
		if len(run.FailedDatabaseNames) > 0 {
			msg += ", failed databases: " + strings.Join(run.FailedDatabaseNames, ", ")
			if int(run.FailedDatabases) > len(run.FailedDatabaseNames) {
				msg += ", ..."
			}
		}
		return reasonBackupFailed, msg, time.Time{}
	}
	if s.Spec.Suspend || counting.From == nil || counting.Schedule != s.Spec.Schedule || counting.TimeZone != s.Spec.TimeZone {
		return "", "", time.Time{}
	}
	due, err := parseDueTimes(s.Spec.Schedule, s.Spec.TimeZone, now)
	if err != nil {
		return "", "", time.Time{}
	}
	since := latest(counting.From, st.LastSuccessfulTime)
	second := due.next(since)
	if !second.IsZero() {
		second = due.next(second)
	}
	switch {
	case second.IsZero():
		return "", "", time.Time{}
	case now.Before(second):
		return "", "", second
	}
	return reasonNoRecentBackup, fmt.Sprintf("no backup succeeded since %s, and two were due", since.UTC().Format(time.RFC3339)), time.Time{}
}

// latest returns the latest of the times that are set, zero when none is.
func latest(times ...*metav1.Time) time.Time {
	var out time.Time
	for _, t := range times {
		if t != nil && t.After(out) {
			out = t.Time
		}
	}
	return out
}

// backupEvidenceChanged reports whether BackupFailing can differ between two versions of a schedule. It leaves out what
// changes with every run that goes well or is skipped.
func backupEvidenceChanged(a, b *v1alpha1.ArcadeDBBackupSchedule) bool {
	return a.Spec.Template.ClusterRef != b.Spec.Template.ClusterRef || a.Spec.Schedule != b.Spec.Schedule ||
		a.Spec.TimeZone != b.Spec.TimeZone || a.Spec.Suspend != b.Spec.Suspend ||
		a.DeletionTimestamp.IsZero() != b.DeletionTimestamp.IsZero() ||
		!apiequality.Semantic.DeepEqual(a.Status.LastRun, b.Status.LastRun) ||
		!apiequality.Semantic.DeepEqual(a.Status.LastSuccessfulTime, b.Status.LastSuccessfulTime) ||
		!apiequality.Semantic.DeepEqual(a.Status.Counting, b.Status.Counting)
}

// clusterOfSchedule wakes up the cluster of a schedule. Of an update it gets both versions, so a schedule that moves to
// another cluster wakes up both.
func clusterOfSchedule() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		s, ok := obj.(*v1alpha1.ArcadeDBBackupSchedule)
		if !ok {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: s.Namespace, Name: s.Spec.Template.ClusterRef}}}
	})
}

func backupEvidencePredicate() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, ok := e.ObjectOld.(*v1alpha1.ArcadeDBBackupSchedule)
		after, ok2 := e.ObjectNew.(*v1alpha1.ArcadeDBBackupSchedule)
		return ok && ok2 && backupEvidenceChanged(before, after)
	}}
}
