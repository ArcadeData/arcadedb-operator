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
	"errors"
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
	var problems []backupProblem
	var lookAgain time.Time
	for i := range schedules {
		problem, at := problemOf(&schedules[i], r.now())
		if !at.IsZero() && (lookAgain.IsZero() || at.Before(lookAgain)) {
			lookAgain = at
		}
		if problem != nil {
			problem.message = "schedule " + schedules[i].Name + ": " + problem.message
			problems = append(problems, *problem)
		}
	}
	if len(problems) > 0 {
		// Within a rank they stay in the order of their names.
		slices.SortStableFunc(problems, func(a, b backupProblem) int { return cmp.Compare(a.rank, b.rank) })
		var messages []string
		for _, p := range problems[:min(len(problems), namedSchedules)] {
			messages = append(messages, p.message)
		}
		if more := len(problems) - namedSchedules; more > 0 {
			messages = append(messages, fmt.Sprintf("%d more schedules have a problem", more))
		}
		cond.Status, cond.Reason = metav1.ConditionTrue, problems[0].reason
		cond.Message = bounded(strings.Join(messages, "; "), maxConditionMessage)
	}
	meta.SetStatusCondition(&c.Status.Conditions, cond)
	return lookAgain, nil
}

// The order of the problems in the condition.
const (
	rankFailed = iota
	rankBlocked
	rankLate
)

// backupProblem is why the backups of a schedule are failing.
type backupProblem struct {
	rank            int
	reason, message string
}

// problemOf returns what is wrong with a schedule, or nil and when it will be for lack of a success: the last backup
// failed, the schedule can create none, or it is late. A suspended schedule creates none on purpose, so that only its last
// backup counts.
func problemOf(s *v1alpha1.ArcadeDBBackupSchedule, now time.Time) (problem *backupProblem, lookAgain time.Time) {
	st, counting := &s.Status, s.Status.Counting
	// Without this the schedule controller did not see the schedule yet, or its results are about another cluster.
	known := counting != nil && counting.ClusterRef == s.Spec.Template.ClusterRef
	blocked := blockedSchedule(s, now)
	if run := st.LastRun; known && run != nil && run.Phase != v1alpha1.PhaseSucceeded {
		msg := describeFailure(run)
		if blocked != nil {
			msg += "; " + blocked.message
		}
		return &backupProblem{rankFailed, reasonBackupFailed, msg}, time.Time{}
	}
	if blocked != nil || s.Spec.Suspend || !known {
		return blocked, time.Time{}
	}
	since, late, lookAgain := lateness(counting, st.LastSuccessfulTime, now)
	if !late {
		return nil, lookAgain
	}
	return &backupProblem{rankLate, reasonNoRecentBackup,
		fmt.Sprintf("no backup succeeded since %s, and two were due", since.UTC().Format(time.RFC3339))}, time.Time{}
}

func describeFailure(run *v1alpha1.ScheduledRunResult) string {
	msg := fmt.Sprintf("backup %s ended %s", run.Name, run.Phase)
	if run.Reason != "" {
		msg += " (" + run.Reason
		if run.Message != "" {
			msg += ": " + run.Message
		}
		msg += ")"
	}
	if len(run.FailedDatabaseNames) == 0 {
		return msg
	}
	names := strings.Join(run.FailedDatabaseNames, ", ")
	if int(run.FailedDatabases) > len(run.FailedDatabaseNames) {
		names += andMore
	}
	return fmt.Sprintf("%s, failed databases: %d (%s)", msg, run.FailedDatabases, names)
}

// blockedSchedule returns why a schedule that is not suspended creates no backups, nil when it does.
func blockedSchedule(s *v1alpha1.ArcadeDBBackupSchedule, now time.Time) *backupProblem {
	if s.Spec.Suspend {
		return nil
	}
	_, err := parseDueTimes(s.Spec.Schedule, s.Spec.TimeZone, now)
	if invalid, ok := errors.AsType[*runError](err); ok {
		return &backupProblem{rankBlocked, invalid.reason, invalid.message}
	}
	if msg := nameTaken(s); msg != "" {
		return &backupProblem{rankBlocked, reasonNameTaken, msg}
	}
	return nil
}

// nameTaken returns what the Scheduled condition says about another object with the name of the backup, or "".
func nameTaken(s *v1alpha1.ArcadeDBBackupSchedule) string {
	if cond := meta.FindStatusCondition(s.Status.Conditions, v1alpha1.ConditionScheduled); cond != nil && cond.Reason == reasonNameTaken {
		return cond.Message
	}
	return ""
}

// lateness reports whether two due times passed without a success, and since when there is none, or else when that will be
// the case. They count from the last success, or from the moment the schedule started to count when that is later. It goes
// by what is in counting and not by the spec: an edit takes effect when the schedule controller has handled it.
func lateness(counting *v1alpha1.ScheduleCounting, lastSuccess *metav1.Time, now time.Time) (since time.Time, late bool, lookAgain time.Time) {
	if since = latest(now, counting.OverdueSince); !since.IsZero() && !latest(now, lastSuccess).After(since) {
		return since, true, time.Time{}
	}
	since = latest(now, counting.From, lastSuccess)
	if counting.From == nil || since.IsZero() {
		return time.Time{}, false, time.Time{}
	}
	due, err := parseDueTimes(counting.Schedule, counting.TimeZone, now)
	if err != nil {
		return time.Time{}, false, time.Time{}
	}
	second := due.next(since)
	if !second.IsZero() {
		second = due.next(second)
	}
	if second.IsZero() || now.Before(second) {
		return time.Time{}, false, second
	}
	return since, true, time.Time{}
}

// clockTolerance is how far the clocks of two nodes may differ: the operator can move from one to the other.
const clockTolerance = time.Minute

// isAhead reports whether t was recorded with a clock that was ahead.
func isAhead(t, now time.Time) bool { return t.After(now.Add(clockTolerance)) }

// latest returns the latest of the times that are set and not ahead of the clock, zero when none is.
func latest(now time.Time, times ...*metav1.Time) time.Time {
	var out time.Time
	for _, t := range times {
		if t != nil && t.After(out) && !isAhead(t.Time, now) {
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
		a.DeletionTimestamp.IsZero() != b.DeletionTimestamp.IsZero() || nameTaken(a) != nameTaken(b) ||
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
