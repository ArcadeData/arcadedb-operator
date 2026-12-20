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

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	kindSchedule = "ArcadeDBBackupSchedule"

	// The labels of a scheduled backup, with the names of its cluster and its schedule. A name longer than a label value can
	// be is shortened, so the operator itself goes by the owner reference.
	clusterLabel  = "arcadedb.com/cluster"
	scheduleLabel = "arcadedb.com/schedule"

	reasonSuspended    = "Suspended"
	reasonNameTaken    = "NameTaken"
	reasonCreateFailed = "CreateFailed"
	reasonSkipped      = "Skipped"
	reasonCreated      = "Created"

	// requeueNameTaken is how soon a schedule tries again after another object had the name of its backup.
	requeueNameTaken = time.Minute

	// defaultHistoryLimit is the default in the CRD, for an object that was stored without it.
	defaultHistoryLimit = 3
)

// ArcadeDBBackupScheduleReconciler creates the backups of ArcadeDBBackupSchedule objects. The backups queue for the cluster
// by themselves.
type ArcadeDBBackupScheduleReconciler struct {
	client.Client
	// APIReader reads from the API server, bypassing the cache: every decision is made on it.
	APIReader client.Reader
	Recorder  record.EventRecorder
	// Now is the clock; tests fix it.
	Now func() time.Time
}

// Least privilege: each verb below has a caller.
// - arcadedbbackupschedules: watched and read. Never created, changed or deleted.
// - arcadedbbackupschedules/finalizers update: the owner references of the backups set blockOwnerDeletion.
// - arcadedbbackups: created when due, and deleted beyond the history limits.
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackupschedules,verbs=get;list;watch
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackupschedules/status,verbs=update
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackupschedules/finalizers,verbs=update
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackups,verbs=create;delete

// Reconcile creates the backup that is due, if any, and records the results of the finished ones.
func (r *ArcadeDBBackupScheduleReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	res, err := r.reconcile(ctx, req)
	switch {
	case apierrors.IsConflict(err):
		logf.FromContext(ctx).V(1).Info("object changed since it was read; requeueing", "error", err.Error())
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	case err != nil:
		reconcileErrorsTotal.Inc()
	}
	return res, err
}

// SetupWithManager sets up the controller with the Manager. It wakes up for a change of the spec, the end or the deletion of
// one of its backups, and by itself at the next due time.
func (r *ArcadeDBBackupScheduleReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ArcadeDBBackupSchedule{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&v1alpha1.ArcadeDBBackup{}, builder.WithPredicates(backupEnded())).
		Named("arcadedbbackupschedule").
		Complete(r)
}

// backupEnded lets the end and the deletion of a backup through, for its owner.
func backupEnded() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			before, ok := e.ObjectOld.(*v1alpha1.ArcadeDBBackup)
			after, ok2 := e.ObjectNew.(*v1alpha1.ArcadeDBBackup)
			return ok && ok2 && runFinished(before.Status.Phase) != runFinished(after.Status.Phase)
		},
	}
}

func (r *ArcadeDBBackupScheduleReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	s := &v1alpha1.ArcadeDBBackupSchedule{}
	err := r.APIReader.Get(ctx, req.NamespacedName, s)
	if apierrors.IsNotFound(err) || (err == nil && !s.DeletionTimestamp.IsZero()) {
		dropBackupMetrics(req.Namespace, req.Name)
		return ctrl.Result{}, nil
	}
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("get schedule: %w", err)
	}
	backups, err := r.backupsOf(ctx, s)
	if err != nil {
		return ctrl.Result{}, err
	}

	now := r.Now()
	before := s.Status.DeepCopy()
	due, invalid := parseDueTimes(s.Spec.Schedule, s.Spec.TimeZone, now)
	otherCluster := s.Status.Counting != nil && s.Status.Counting.ClusterRef != s.Spec.Template.ClusterRef
	if otherCluster {
		// The results are about the one before.
		s.Status.LastRun, s.Status.LastSuccessfulTime = nil, nil
		dropBackupMetrics(s.Namespace, s.Name)
	}
	recordSuccess(s, backups, now)
	count(s, invalid == nil, otherCluster, now)
	recordLastRun(s, backups, now)
	active := activeBackup(backups)
	s.Status.Active = nil
	if active != nil {
		s.Status.Active = &v1alpha1.RunRef{Kind: kindBackup, Name: active.Name, UID: active.UID}
	}

	var res ctrl.Result
	var skipped string
	var problem *runError
	var createErr error
	// The condition is set once, with the outcome: a True in between would move its transition time.
	status, reason, msg := metav1.ConditionFalse, "", ""
	switch {
	case errors.As(invalid, &problem):
		reason, msg = problem.reason, problem.message
	case s.Spec.Suspend:
		reason, msg = reasonSuspended, "the schedule is suspended"
	default:
		next := due.next(now)
		res.RequeueAfter = next.Sub(now)
		skipped, createErr = r.runDue(ctx, s, due, backups, active, now)
		switch {
		case errors.As(createErr, &problem):
			reason, msg = problem.reason, problem.message
			res.RequeueAfter, createErr = min(res.RequeueAfter, requeueNameTaken), nil
		case apierrors.HasStatusCause(createErr, corev1.NamespaceTerminatingCause):
			// The schedule goes away with its namespace.
			return ctrl.Result{}, nil
		case createErr != nil:
			reason, msg = reasonCreateFailed, createErr.Error()
		default:
			status, reason, msg = metav1.ConditionTrue, reasonAsExpected, "the next backup is due at "+next.UTC().Format(time.RFC3339)
		}
	}
	setScheduled(s, status, reason, msg)

	if !apiequality.Semantic.DeepEqual(before, &s.Status) {
		if err := r.Status().Update(ctx, s); err != nil {
			return ctrl.Result{}, errors.Join(createErr, fmt.Errorf("write the status of the schedule: %w", err))
		}
	}
	// What follows needs the status to be stored: the Event comes once per skipped time, and a backup may only be deleted when
	// its result is kept.
	if skipped != "" {
		r.event(s, corev1.EventTypeWarning, reasonSkipped, skipped)
	}
	setBackupMetrics(s, now)
	if createErr != nil {
		return ctrl.Result{}, createErr
	}
	return res, r.deleteHistory(ctx, s, backups, now)
}

// backupsOf returns the backups the schedule controls, in the order they were due.
func (r *ArcadeDBBackupScheduleReconciler) backupsOf(ctx context.Context, s *v1alpha1.ArcadeDBBackupSchedule) ([]v1alpha1.ArcadeDBBackup, error) {
	list := &v1alpha1.ArcadeDBBackupList{}
	if err := r.APIReader.List(ctx, list, client.InNamespace(s.Namespace)); err != nil {
		return nil, fmt.Errorf("list backups: %w", err)
	}
	own := slices.DeleteFunc(list.Items, func(b v1alpha1.ArcadeDBBackup) bool { return !metav1.IsControlledBy(&b, s) })
	slices.SortFunc(own, func(a, b v1alpha1.ArcadeDBBackup) int {
		return cmp.Or(scheduleTime(&a).Compare(scheduleTime(&b)), strings.Compare(a.Name, b.Name))
	})
	return own, nil
}

// scheduleTime is when a backup of a schedule was due.
func scheduleTime(b *v1alpha1.ArcadeDBBackup) time.Time {
	if due := dueOfName(b.Name); !due.IsZero() {
		return due
	}
	return b.CreationTimestamp.Time
}

// activeBackup returns the backup that has not finished, nil when there is none. One that waits for the cluster is active,
// and so is one in deletion until it is gone.
func activeBackup(backups []v1alpha1.ArcadeDBBackup) *v1alpha1.ArcadeDBBackup {
	for i := range backups {
		if !runFinished(backups[i].Status.Phase) {
			return &backups[i]
		}
	}
	return nil
}

// count keeps status.counting in line with the spec. The due times count from the creation of the schedule, and start anew
// when it is resumed, corrected or changed: a time that was due only under another spec gives no run. They also start anew
// when the recorded times are ahead of the clock, because nobody knows then which of the times before now had their run.
// A schedule that is late at that moment stays late until a success.
func count(s *v1alpha1.ArcadeDBBackupSchedule, valid, otherCluster bool, now time.Time) {
	st, old := &s.Status, s.Status.Counting
	counting := &v1alpha1.ScheduleCounting{ClusterRef: s.Spec.Template.ClusterRef, Schedule: s.Spec.Schedule, TimeZone: s.Spec.TimeZone}
	st.Counting = counting
	if s.Spec.Suspend {
		return
	}
	fromNow := &metav1.Time{Time: now.Truncate(time.Second)}
	if old == nil {
		if valid {
			counting.From = s.CreationTimestamp.DeepCopy()
			if isAhead(counting.From.Time, now) {
				counting.From = fromNow
			}
		}
		return
	}

	ahead := func(t *metav1.Time) bool { return t != nil && isAhead(t.Time, now) }
	anew := otherCluster || old.Schedule != counting.Schedule || old.TimeZone != counting.TimeZone
	if ahead(old.From) || ahead(st.LastScheduleTime) || ahead(st.LastSkippedTime) {
		anew = true
		if ahead(st.LastScheduleTime) {
			st.LastScheduleTime = nil
		}
		if ahead(st.LastSkippedTime) {
			st.LastSkippedTime = nil
		}
	}
	if !otherCluster && (anew || old.OverdueSince != nil) {
		if since, late, _ := lateness(old, st.LastSuccessfulTime, now); late {
			counting.OverdueSince = &metav1.Time{Time: since}
		}
	}
	switch {
	case !valid:
	case anew || old.From == nil:
		counting.From = fromNow
	default:
		counting.From = old.From
	}
}

// resultsOf returns the finished backups of the cluster the schedule is for.
func resultsOf(s *v1alpha1.ArcadeDBBackupSchedule, backups []v1alpha1.ArcadeDBBackup) []*v1alpha1.ArcadeDBBackup {
	var out []*v1alpha1.ArcadeDBBackup
	for i := range backups {
		if b := &backups[i]; runFinished(b.Status.Phase) && b.Spec.ClusterRef == s.Spec.Template.ClusterRef {
			out = append(out, b)
		}
	}
	return out
}

// recordSuccess takes over the end of the last backup that Succeeded. The status keeps it when the backup is deleted.
func recordSuccess(s *v1alpha1.ArcadeDBBackupSchedule, backups []v1alpha1.ArcadeDBBackup, now time.Time) {
	for _, b := range resultsOf(s, backups) {
		end := b.Status.EndTime
		if b.Status.Phase == v1alpha1.PhaseSucceeded && latest(now, end).After(latest(now, s.Status.LastSuccessfulTime)) {
			s.Status.LastSuccessfulTime = end.DeepCopy()
		}
	}
}

// recordLastRun takes over the result of the last finished backup. One from a clock that was ahead stays only until a backup
// ends that was due after the schedule started to count anew: the ones before are older, whatever their times say.
func recordLastRun(s *v1alpha1.ArcadeDBBackupSchedule, backups []v1alpha1.ArcadeDBBackup, now time.Time) {
	st := &s.Status
	for _, b := range resultsOf(s, backups) {
		at := ranAt(b)
		var after time.Time
		switch {
		case st.LastRun == nil:
		case isAhead(at, now):
			continue
		case !isAhead(st.LastRun.ScheduleTime.Time, now):
			after = st.LastRun.ScheduleTime.Time
		case st.Counting.From == nil:
			continue
		default:
			after = st.Counting.From.Time
		}
		if at.After(after) {
			st.LastRun = resultOf(b, at)
		}
	}
}

// ranAt is when a finished backup was due, or when it ended if that is earlier: then the clock was ahead when it was created.
func ranAt(b *v1alpha1.ArcadeDBBackup) time.Time {
	due := scheduleTime(b)
	if end := b.Status.EndTime; end != nil && end.Time.Before(due) {
		return end.Time
	}
	return due
}

func resultOf(b *v1alpha1.ArcadeDBBackup, due time.Time) *v1alpha1.ScheduledRunResult {
	st := &b.Status
	res := &v1alpha1.ScheduledRunResult{Name: b.Name, ScheduleTime: metav1.NewTime(due), Phase: st.Phase}
	if cond := meta.FindStatusCondition(st.Conditions, v1alpha1.ConditionSucceeded); cond != nil {
		res.Reason = cond.Reason
	}
	if cond := stoppedFor(&st.RunStatus); cond != nil {
		res.Message = bounded(cond.Message, quotedBackupMessage)
	}
	if st.StartTime != nil && st.EndTime != nil {
		res.DurationSeconds = max(0, int64(st.EndTime.Sub(st.StartTime.Time).Seconds()))
	}
	databases := st.Databases
	if len(databases) == 0 && st.Phase != v1alpha1.PhaseSucceeded {
		// It ended before it had a list: none of the databases it was asked for is stored.
		for _, name := range b.Spec.Databases {
			databases = append(databases, v1alpha1.DatabaseResult{Name: name})
		}
	}
	for _, d := range databases {
		if d.Result == v1alpha1.ResultSucceeded {
			res.Bytes += d.Size
			continue
		}
		res.FailedDatabases++
		if len(res.FailedDatabaseNames) < namedDatabases {
			res.FailedDatabaseNames = append(res.FailedDatabaseNames, d.Name)
		}
	}
	if st.Phase != v1alpha1.PhaseSucceeded {
		// Whatever the list says, a failed run must not read as "no database failed".
		res.FailedDatabases = max(1, res.FailedDatabases)
	}
	return res
}

// runDue creates the backup for the latest time that is due and was not handled, and records it in the status. Earlier ones
// are lost: the operator was not running, and one backup now is worth as much as several. While the previous backup is
// active the time is skipped for good, and runDue returns what to say about it. A *runError says that another object has
// the name.
func (r *ArcadeDBBackupScheduleReconciler) runDue(
	ctx context.Context, s *v1alpha1.ArcadeDBBackupSchedule, due *dueTimes, backups []v1alpha1.ArcadeDBBackup, active *v1alpha1.ArcadeDBBackup, now time.Time,
) (skipped string, err error) {
	st := &s.Status
	at := due.last(latest(now, st.Counting.From, st.LastScheduleTime, st.LastSkippedTime), now)
	if at.IsZero() {
		return "", nil
	}
	handled := metav1.NewTime(at)
	name := scheduledName(s.Name, at)
	// The name comes first: a backup that was created just before the operator stopped is not in the way of itself. After a
	// clock that was ahead, the backup can be there already, or be deleted with only its result left.
	if (st.LastRun != nil && st.LastRun.Name == name) || slices.ContainsFunc(backups, func(b v1alpha1.ArcadeDBBackup) bool { return b.Name == name }) {
		st.LastScheduleTime = &handled
		return "", nil
	}
	if active != nil {
		st.LastSkippedTime = &handled
		return fmt.Sprintf("Skipped the backup due at %s: %s has not finished", at.UTC().Format(time.RFC3339), active.Name), nil
	}

	b := &v1alpha1.ArcadeDBBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: s.Namespace,
			Labels:          map[string]string{clusterLabel: scheduledLabel(s.Spec.Template.ClusterRef), scheduleLabel: scheduledLabel(s.Name)},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(s, v1alpha1.SchemeGroupVersion.WithKind(kindSchedule))},
		},
		Spec: *s.Spec.Template.DeepCopy(),
	}
	err = r.Create(ctx, b)
	switch {
	case apierrors.IsAlreadyExists(err):
		// It was not among the backups of this schedule.
		return "", &runError{reasonNameTaken, fmt.Sprintf("backup %s, due at %s, cannot be created: an object of that name exists that does not belong to this schedule",
			name, at.UTC().Format(time.RFC3339))}
	case err != nil:
		return "", fmt.Errorf("create backup %s: %w", name, err)
	}
	st.LastScheduleTime = &handled
	st.Active = &v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
	r.event(s, corev1.EventTypeNormal, reasonCreated, "Created backup "+name)
	return "", nil
}

// deleteHistory deletes the oldest finished backups beyond the limits of the schedule. The archives stay. A backup whose due
// time is still to come, from a clock that was ahead, does not count: it would push out the real ones, and its name keeps
// that time from running twice.
func (r *ArcadeDBBackupScheduleReconciler) deleteHistory(
	ctx context.Context, s *v1alpha1.ArcadeDBBackupSchedule, backups []v1alpha1.ArcadeDBBackup, now time.Time,
) error {
	keep := map[bool]int32{true: limitOf(s.Spec.SuccessfulHistoryLimit), false: limitOf(s.Spec.FailedHistoryLimit)}
	for i := range slices.Backward(backups) {
		b := &backups[i]
		if !runFinished(b.Status.Phase) || !b.DeletionTimestamp.IsZero() || isAhead(scheduleTime(b), now) {
			continue
		}
		succeeded := b.Status.Phase == v1alpha1.PhaseSucceeded
		if keep[succeeded] > 0 {
			keep[succeeded]--
			continue
		}
		if err := r.Delete(ctx, b, client.Preconditions{UID: &b.UID}); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete backup %s: %w", b.Name, err)
		}
	}
	return nil
}

func limitOf(limit *int32) int32 {
	if limit == nil {
		return defaultHistoryLimit
	}
	return *limit
}

func (r *ArcadeDBBackupScheduleReconciler) event(s *v1alpha1.ArcadeDBBackupSchedule, eventType, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(s, eventType, reason, bounded(msg, maxEventMessage))
	}
}

func setScheduled(s *v1alpha1.ArcadeDBBackupSchedule, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionScheduled, Status: status, Reason: reason, Message: bounded(msg, maxConditionMessage),
		ObservedGeneration: s.Generation,
	})
}
