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

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

const (
	// runFinalizer keeps a run until its Job has stopped and its claim on the cluster is released.
	runFinalizer = "arcadedb.com/run"

	requeueJob      = 10 * time.Second
	requeueStopping = 5 * time.Second

	// Why a run waits. WaitingForScaleDown is shared with the upgrade.
	reasonWaitingForRun     = "WaitingForRun"
	reasonWaitingForUpgrade = "WaitingForUpgrade"
	reasonClusterNotReady   = "ClusterNotReady"
	reasonJobRunning        = "JobRunning"
	reasonJobNotCreated     = "JobNotCreated"
	reasonCancelled         = "Cancelled"

	// How a run ended.
	reasonClusterNotFound      = "ClusterNotFound"
	reasonNoDestination        = "NoDestination"
	reasonInvalidTimeout       = "InvalidTimeout"
	reasonServerTooOld         = "ServerTooOld"
	reasonServerVersionUnknown = "ServerVersionUnknown"
	reasonNoDatabases          = "NoDatabases"
	reasonTimedOut             = "TimedOut"
	reasonClaimLost            = "ClaimLost"
	reasonDatabasesFailed      = "DatabasesFailed"
	reasonAllSucceeded         = "AllSucceeded"

	reasonStarted = "Started"

	// waitingForPod is added to the message of a run that only waits for its Job to stop.
	waitingForPod = "; waiting for the pod of the Job to stop and clean up"
	mayBeLeft     = "; an archive of this run may be left on a database node"
	// namedDatabases is how many failed databases a message names; the status has all of them.
	namedDatabases = 5
)

// Run is a backup or a restore: what reconcileRun needs to know about it.
type Run interface {
	Object() client.Object
	Kind() string
	ClusterName() string
	Timeout() time.Duration
	RunStatus() *v1alpha1.RunStatus
	// Destination is the location the run works with. A *runError ends the run.
	Destination(c *v1alpha1.ArcadeDBCluster) (*v1alpha1.S3Destination, error)
	// Databases returns the databases of the run, asked once, when it starts. endpoint is the leader. A *runError ends the
	// run; after any other error it is tried again.
	Databases(ctx context.Context, cl arcade.BackupClient, endpoint string) ([]string, error)
	// WorkerConfig is the mode, the name and the location of the run, read when the status has its destination.
	WorkerConfig() worker.Config
}

// runError is a reason a run can never start.
type runError struct{ reason, message string }

func (e *runError) Error() string { return e.message }

// RunReconciler drives a run from Pending to its end.
type RunReconciler struct {
	client.Client
	// APIReader reads from the API server, bypassing the cache: every decision is made on it.
	APIReader client.Reader
	Recorder  record.EventRecorder
	// Arcade builds the client that asks the leader for its version and databases.
	Arcade func(user, password string) arcade.BackupClient
	// Endpoint is the HTTP base URL of the member with the given ordinal.
	Endpoint func(c *v1alpha1.ArcadeDBCluster, ordinal int32) string
	// Now is the clock; tests fix it.
	Now func() time.Time
	// WorkerImage is the image of the Jobs: the one of the operator.
	WorkerImage string
}

func refOf(run Run) v1alpha1.RunRef {
	return v1alpha1.RunRef{Kind: run.Kind(), Name: run.Object().GetName(), UID: run.Object().GetUID()}
}

func describeRun(ref *v1alpha1.RunRef) string { return ref.Kind + " " + ref.Name }

func runFinished(phase string) bool {
	return phase == v1alpha1.PhaseSucceeded || phase == v1alpha1.PhasePartiallyFailed || phase == v1alpha1.PhaseFailed
}

// nextRun decides which of the Pending runs of a cluster goes next: the oldest, then the first by name.
func nextRun(pending []Run) Run {
	if len(pending) == 0 {
		return nil
	}
	return slices.MinFunc(pending, func(a, b Run) int {
		return cmp.Or(a.Object().GetCreationTimestamp().Compare(b.Object().GetCreationTimestamp().Time),
			strings.Compare(a.Object().GetName(), b.Object().GetName()))
	})
}

// pendingRuns returns the runs of the cluster that did not start yet, also those no reconcile has seen.
func (r *RunReconciler) pendingRuns(ctx context.Context, c *v1alpha1.ArcadeDBCluster) ([]Run, error) {
	list := &v1alpha1.ArcadeDBBackupList{}
	if err := r.APIReader.List(ctx, list, client.InNamespace(c.Namespace)); err != nil {
		return nil, fmt.Errorf("list backups: %w", err)
	}
	var runs []Run
	for i := range list.Items {
		b := &list.Items[i]
		if b.Spec.ClusterRef == c.Name && b.DeletionTimestamp.IsZero() && (b.Status.Phase == "" || b.Status.Phase == v1alpha1.PhasePending) {
			runs = append(runs, backupRun{b})
		}
	}
	return runs, nil
}

// runBlocked returns why ref may not hold the claim on the cluster now, or "": another run holds it, or pods are being
// removed or upgraded. A paused upgrade restarts nothing, so it does not block.
func runBlocked(c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) (reason, msg string) {
	switch {
	case c.Status.ActiveRun != nil && *c.Status.ActiveRun != ref:
		return reasonWaitingForRun, "waiting for " + describeRun(c.Status.ActiveRun) + " to finish"
	case c.Status.ScaleDown != nil:
		return reasonWaitingForScaleDown, "waiting for the scale-down of the cluster to finish"
	case c.Status.Upgrade != nil && !paused(c):
		return reasonWaitingForUpgrade, "waiting for the upgrade of the cluster to finish"
	}
	return "", ""
}

// claimRun records ref as the active run of the cluster and reports whether ref holds the claim. It is one write from
// the resourceVersion c was read with. An upgrade or a scale-down starts, and a paused upgrade goes on, with such a write
// too, before it touches a pod: of two that decided on the same read, one gets a conflict, and nothing happens twice.
func (r *RunReconciler) claimRun(ctx context.Context, c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) (bool, error) {
	if reason, _ := runBlocked(c, ref); reason != "" {
		return false, nil
	}
	if c.Status.ActiveRun != nil {
		return true, nil
	}
	c.Status.ActiveRun = &ref
	if err := r.Status().Update(ctx, c); err != nil {
		return false, fmt.Errorf("claim cluster %s: %w", c.Name, err)
	}
	return true, nil
}

// releaseRun gives the claim back if ref holds it. Like claimRun, it fails on a stale read.
func (r *RunReconciler) releaseRun(ctx context.Context, c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) error {
	if c.Status.ActiveRun == nil || *c.Status.ActiveRun != ref {
		return nil
	}
	c.Status.ActiveRun = nil
	if err := r.Status().Update(ctx, c); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("release cluster %s: %w", c.Name, err)
	}
	return nil
}

// reconcileRun moves a run one step on: claim the cluster, create the next Job, collect its report, finish, release.
// All progress is in the status of the run and in the Jobs, whose names follow from the run, so every step can be
// repeated after a conflict or a restart.
func (r *RunReconciler) reconcileRun(ctx context.Context, run Run) (ctrl.Result, error) {
	res, err := r.runStep(ctx, run)
	switch {
	case apierrors.IsConflict(err):
		logf.FromContext(ctx).V(1).Info("object changed since it was read; requeueing", "error", err.Error())
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	case err != nil:
		reconcileErrorsTotal.Inc()
	}
	return res, err
}

func (r *RunReconciler) runStep(ctx context.Context, run Run) (ctrl.Result, error) {
	obj := run.Object()
	switch {
	case runFinished(run.RunStatus().Phase):
		return r.letGo(ctx, run)
	case !obj.GetDeletionTimestamp().IsZero():
		return r.cancel(ctx, run)
	}
	if err := r.patchFinalizer(ctx, obj, controllerutil.AddFinalizer); err != nil {
		return ctrl.Result{}, err
	}
	c, err := r.clusterOf(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if run.RunStatus().Phase == v1alpha1.PhaseRunning {
		return r.advance(ctx, run, c)
	}
	return r.start(ctx, run, c)
}

// clusterOf reads the cluster of the run, nil when there is none.
func (r *RunReconciler) clusterOf(ctx context.Context, run Run) (*v1alpha1.ArcadeDBCluster, error) {
	c := &v1alpha1.ArcadeDBCluster{}
	err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: run.Object().GetNamespace(), Name: run.ClusterName()}, c)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get cluster %s: %w", run.ClusterName(), err)
	}
	return c, nil
}

// start takes a Pending run to Running, or says what it waits for. Everything a later reconcile needs is in the status
// before the first Job exists.
func (r *RunReconciler) start(ctx context.Context, run Run, c *v1alpha1.ArcadeDBCluster) (ctrl.Result, error) {
	if run.Timeout() <= 0 {
		return r.finish(ctx, run, v1alpha1.PhaseFailed, reasonInvalidTimeout, fmt.Sprintf("the timeout must be positive, it is %s", run.Timeout()))
	}
	if c == nil || !c.DeletionTimestamp.IsZero() {
		return r.finish(ctx, run, v1alpha1.PhaseFailed, reasonClusterNotFound, clusterGone(run))
	}
	dest, err := run.Destination(c)
	if err != nil {
		return r.failStart(ctx, run, c, err)
	}

	ref := refOf(run)
	if reason, msg := runBlocked(c, ref); reason != "" {
		return r.wait(ctx, run, c, reason, msg)
	}
	if c.Status.ActiveRun == nil {
		pending, err := r.pendingRuns(ctx, c)
		if err != nil {
			return ctrl.Result{}, err
		}
		if next := nextRun(pending); next != nil && refOf(next) != ref {
			other := refOf(next)
			return r.wait(ctx, run, c, reasonWaitingForRun, describeRun(&other)+" goes first")
		}
	}
	if !available(c) || c.Status.Leader == "" {
		return r.wait(ctx, run, c, reasonClusterNotReady, fmt.Sprintf("waiting for cluster %s to be Available with a leader", c.Name))
	}

	password, credErr, err := readPassword(ctx, r.Client, c)
	if err != nil {
		return ctrl.Result{}, err
	}
	if credErr != nil {
		return r.wait(ctx, run, c, reasonCredentialsMissing, credErr.Error())
	}
	asking, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	dbs, err := run.Databases(asking, r.Arcade(rootUser, password), r.Endpoint(c, ordinalOf(c.Status.Leader)))
	if err != nil {
		return r.failStart(ctx, run, c, err)
	}

	// The claim is written from the read all of the above was decided on.
	claimed, err := r.claimRun(ctx, c, ref)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !claimed {
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	}
	now := metav1.NewTime(r.Now())
	st := run.RunStatus()
	st.Phase, st.StartTime, st.Destination = v1alpha1.PhaseRunning, &now, dest
	l := run.WorkerConfig().Location
	st.Location = "s3://" + dest.Bucket + "/" + strings.TrimSuffix(objectstore.RunPrefix(l.Prefix, l.Namespace, l.Cluster, l.Run), "/")
	st.Databases = make([]v1alpha1.DatabaseResult, len(dbs))
	for i, db := range dbs {
		st.Databases[i].Name = db
	}
	setSucceeded(run, metav1.ConditionUnknown, reasonStarted, fmt.Sprintf("%d databases to process", len(dbs)))
	if err := r.Status().Update(ctx, run.Object()); err != nil {
		return ctrl.Result{}, fmt.Errorf("record the start of the run: %w", err)
	}
	r.event(run, corev1.EventTypeNormal, reasonStarted, fmt.Sprintf("Started with %d databases, location %s", len(dbs), st.Location))
	return r.advance(ctx, run, c)
}

// failStart ends the run for a *runError and waits for the cluster after any other error.
func (r *RunReconciler) failStart(ctx context.Context, run Run, c *v1alpha1.ArcadeDBCluster, err error) (ctrl.Result, error) {
	var final *runError
	switch {
	case errors.As(err, &final):
		return r.finish(ctx, run, v1alpha1.PhaseFailed, final.reason, final.message)
	case errors.Is(err, arcade.ErrUnauthorized):
		return r.wait(ctx, run, c, reasonUnauthorized, "the leader rejected the root password from Secret "+c.Spec.CredentialsSecret)
	}
	return r.wait(ctx, run, c, reasonClusterNotReady, fmt.Sprintf("leader %s does not answer: %v", c.Status.Leader, err))
}

// wait keeps the run Pending, with the reason. A waiting run holds no claim: it would block upgrades without working.
func (r *RunReconciler) wait(ctx context.Context, run Run, c *v1alpha1.ArcadeDBCluster, reason, msg string) (ctrl.Result, error) {
	if err := r.releaseRun(ctx, c, refOf(run)); err != nil {
		return ctrl.Result{}, err
	}
	before := run.RunStatus().DeepCopy()
	run.RunStatus().Phase = v1alpha1.PhasePending
	setSucceeded(run, metav1.ConditionUnknown, reason, msg)
	return ctrl.Result{RequeueAfter: requeueNotReady}, r.saveStatus(ctx, run, before)
}

// advance collects the results of the current Job and creates the next one, until every database has a result.
func (r *RunReconciler) advance(ctx context.Context, run Run, c *v1alpha1.ArcadeDBCluster) (ctrl.Result, error) {
	st := run.RunStatus()
	deadline := st.StartTime.Add(run.Timeout())
	for {
		index := nextJob(st.Databases)
		if index < 0 {
			return r.conclude(ctx, run)
		}
		switch {
		case c == nil:
			return r.giveUp(ctx, run, reasonClusterNotFound, clusterGone(run))
		case c.Status.ActiveRun == nil || *c.Status.ActiveRun != refOf(run):
			// The cluster was re-created, or its status was edited: something else may be working on it.
			return r.giveUp(ctx, run, reasonClaimLost, fmt.Sprintf("the run lost its claim on cluster %s", c.Name))
		}

		before := st.DeepCopy()
		name := resources.JobName(run.Object().GetName(), run.Object().GetUID(), index)
		job := &batchv1.Job{}
		err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: run.Object().GetNamespace(), Name: name}, job)
		switch {
		case apierrors.IsNotFound(err) && st.Jobs > int32(index):
			failJob(st, index, fmt.Sprintf("Job %s is gone", name)+mayBeLeft)
		case apierrors.IsNotFound(err):
			if !r.Now().Before(deadline) {
				return r.giveUp(ctx, run, reasonTimedOut, timedOut(run))
			}
			// The pod of a Job that somebody deleted can outlive it for a while.
			pods, err := r.workerPods(ctx, run, "")
			if err != nil {
				return ctrl.Result{}, err
			}
			if i := slices.IndexFunc(pods, func(p corev1.Pod) bool { return !podEnded(&p) }); i >= 0 {
				setSucceeded(run, metav1.ConditionUnknown, reasonJobRunning, fmt.Sprintf("waiting for pod %s to stop before the next Job", pods[i].Name))
				return ctrl.Result{RequeueAfter: requeueStopping}, r.saveStatus(ctx, run, before)
			}
			refused, err := r.createJob(ctx, run, c, index, deadline)
			switch {
			case err != nil:
				setSucceeded(run, metav1.ConditionUnknown, reasonJobNotCreated, fmt.Sprintf("Job %s cannot be created: %v", name, err))
				return ctrl.Result{}, errors.Join(err, r.saveStatus(ctx, run, before))
			case refused != nil:
				failJob(st, index, refused.Error())
			default:
				st.Jobs = int32(index) + 1
				setSucceeded(run, metav1.ConditionUnknown, reasonJobRunning, jobMessage(st, name, index))
				return ctrl.Result{RequeueAfter: requeueJob}, r.saveStatus(ctx, run, before)
			}
		case err != nil:
			return ctrl.Result{}, fmt.Errorf("get Job %s: %w", name, err)
		case !metav1.IsControlledBy(job, run.Object()):
			failJob(st, index, fmt.Sprintf("a Job %s exists that does not belong to this run", name))
		default:
			st.Jobs = int32(index) + 1
			pods, err := r.workerPods(ctx, run, name)
			if err != nil {
				return ctrl.Result{}, err
			}
			end := observeJob(job, pods)
			if !end.over {
				problem := podProblem(pods)
				if stop := deadline.Add(resources.StopMargin); r.Now().After(stop) {
					return r.giveUp(ctx, run, reasonTimedOut, timedOut(run)+": "+problem+mayBeLeft)
				}
				setSucceeded(run, metav1.ConditionUnknown, reasonJobRunning, jobMessage(st, name, index)+": "+problem)
				return ctrl.Result{RequeueAfter: requeueJob}, r.saveStatus(ctx, run, before)
			}
			if failed := r.collect(run, index, name, end); failed && !end.at.Before(deadline) {
				setSucceeded(run, metav1.ConditionUnknown, reasonTimedOut, timedOut(run))
			}
		}
		if err := r.saveStatus(ctx, run, before); err != nil {
			return ctrl.Result{}, err
		}
	}
}

func clusterGone(run Run) string {
	return fmt.Sprintf("cluster %s does not exist or is being deleted", run.ClusterName())
}

func timedOut(run Run) string { return fmt.Sprintf("the run reached its timeout of %s", run.Timeout()) }

func jobMessage(st *v1alpha1.RunStatus, name string, index int) string {
	first := index * worker.MaxDatabases
	return fmt.Sprintf("Job %s works on databases %d to %d of %d", name, first+1, min(first+worker.MaxDatabases, len(st.Databases)), len(st.Databases))
}

// nextJob is the index of the first Job that has a database without a result, -1 when all have one.
func nextJob(dbs []v1alpha1.DatabaseResult) int {
	i := slices.IndexFunc(dbs, func(d v1alpha1.DatabaseResult) bool { return d.Result == "" })
	if i < 0 {
		return -1
	}
	return i / worker.MaxDatabases
}

// jobDatabases returns the part of the list that the Job with the given index works on.
func jobDatabases(st *v1alpha1.RunStatus, index int) []v1alpha1.DatabaseResult {
	first := index * worker.MaxDatabases
	return st.Databases[first:min(first+worker.MaxDatabases, len(st.Databases))]
}

// failWithoutResult marks the databases that have no result yet as failed.
func failWithoutResult(dbs []v1alpha1.DatabaseResult, message string) {
	for i := range dbs {
		if dbs[i].Result == "" {
			dbs[i].Result, dbs[i].Message = v1alpha1.ResultFailed, message
		}
	}
}

func failJob(st *v1alpha1.RunStatus, index int, message string) {
	failWithoutResult(jobDatabases(st, index), message)
}

// createJob creates the ConfigMap and the Job with the given index. refused is an answer that trying again cannot
// change.
func (r *RunReconciler) createJob(ctx context.Context, run Run, c *v1alpha1.ArcadeDBCluster, index int, deadline time.Time) (refused, err error) {
	cfg := run.WorkerConfig()
	cfg.Deadline = deadline
	cfg.Members = make(map[string]string, len(c.Status.Members))
	for _, m := range c.Status.Members {
		cfg.Members[m.Pod] = r.Endpoint(c, ordinalOf(m.Pod))
	}
	st := run.RunStatus()
	cfg.Databases = make([]string, len(st.Databases))
	for i, d := range st.Databases {
		cfg.Databases[i] = d.Name
	}
	job, cm := resources.WorkerJob(resources.RunInfo{
		Owner: run.Object(), Kind: run.Kind(), PasswordSecret: c.Spec.CredentialsSecret,
		Destination: *st.Destination, Worker: cfg, Now: r.Now(),
	}, index, r.WorkerImage)

	err = r.Create(ctx, cm)
	if apierrors.IsAlreadyExists(err) {
		// Left by a reconcile that did not get to the Job.
		existing := &corev1.ConfigMap{}
		if err = r.APIReader.Get(ctx, client.ObjectKeyFromObject(cm), existing); err == nil && !metav1.IsControlledBy(existing, run.Object()) {
			return fmt.Errorf("a ConfigMap %s exists that does not belong to this run", cm.Name), nil
		}
	}
	if err != nil {
		return nil, fmt.Errorf("create ConfigMap %s: %w", cm.Name, err)
	}
	err = r.Create(ctx, job)
	if apierrors.IsInvalid(err) {
		return fmt.Errorf("the API server refused Job %s: %w", job.Name, err), nil
	}
	if err != nil {
		return nil, fmt.Errorf("create Job %s: %w", job.Name, err)
	}
	logf.FromContext(ctx).Info("Created a Job", "job", job.Name, "cluster", c.Name)
	return nil, nil
}

// workerPods lists the pods of the run, of one Job when job is not empty.
func (r *RunReconciler) workerPods(ctx context.Context, run Run, job string) ([]corev1.Pod, error) {
	labels := client.MatchingLabels{resources.RunUIDLabel: string(run.Object().GetUID())}
	if job != "" {
		labels[resources.JobLabel] = job
	}
	pods := &corev1.PodList{}
	if err := r.APIReader.List(ctx, pods, client.InNamespace(run.Object().GetNamespace()), labels); err != nil {
		return nil, fmt.Errorf("list the pods of the run: %w", err)
	}
	return pods.Items, nil
}

func workerState(p *corev1.Pod) corev1.ContainerState {
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == resources.WorkerContainerName {
			return cs.State
		}
	}
	return corev1.ContainerState{}
}

// podEnded reports whether the worker in the pod has stopped for good.
func podEnded(p *corev1.Pod) bool {
	return workerState(p).Terminated != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

// jobFinished returns the condition that ended the Job, nil while it can still start a pod.
func jobFinished(job *batchv1.Job) *batchv1.JobCondition {
	for i, cond := range job.Status.Conditions {
		if cond.Status == corev1.ConditionTrue && (cond.Type == batchv1.JobComplete || cond.Type == batchv1.JobFailed) {
			return &job.Status.Conditions[i]
		}
	}
	return nil
}

// jobEnd is what a Job left: a report, or the reason there is none.
type jobEnd struct {
	over   bool
	report worker.Report
	err    error
	// at is when the worker stopped, if known.
	at time.Time
}

// observeJob reads the report from the termination message, whatever the exit code and the Job status say.
func observeJob(job *batchv1.Job, pods []corev1.Pod) jobEnd {
	if len(pods) == 0 {
		cond := jobFinished(job)
		if cond == nil {
			return jobEnd{}
		}
		return jobEnd{over: true, at: cond.LastTransitionTime.Time,
			err: fmt.Errorf("the pod of Job %s is gone without a report (%s)", job.Name, joinNonEmpty(cond.Reason, cond.Message))}
	}
	end := jobEnd{over: true}
	for i := range pods {
		p := &pods[i]
		if !podEnded(p) {
			return jobEnd{}
		}
		t := workerState(p).Terminated
		if t == nil {
			end.err = fmt.Errorf("pod %s ended without a report (%s)", p.Name, joinNonEmpty(p.Status.Reason, p.Status.Message))
			continue
		}
		end.at = t.FinishedAt.Time
		if t.Message == "" {
			end.err = fmt.Errorf("pod %s ended without a report (%s, exit code %d)", p.Name, t.Reason, t.ExitCode)
			continue
		}
		report, err := worker.DecodeReport([]byte(t.Message))
		if err == nil {
			return jobEnd{over: true, report: report, at: end.at}
		}
		end.err = fmt.Errorf("pod %s: %w", p.Name, err)
	}
	return end
}

func joinNonEmpty(parts ...string) string {
	parts = slices.DeleteFunc(parts, func(s string) bool { return s == "" })
	if len(parts) == 0 {
		return "no reason given"
	}
	return strings.Join(parts, ": ")
}

// collect records the results of a Job. A database counts only with exactly one result under its own name; every other
// one assigned to the Job has failed. It reports whether any did.
func (r *RunReconciler) collect(run Run, index int, name string, end jobEnd) (failed bool) {
	st := run.RunStatus()
	items := map[string][]worker.Item{}
	for _, it := range end.report.Items {
		items[it.Name] = append(items[it.Name], it)
	}
	l := run.WorkerConfig().Location
	dbs := jobDatabases(st, index)
	for i := range dbs {
		d := &dbs[i]
		switch found := items[d.Name]; {
		case d.Result != "":
		case end.err != nil:
			d.Result, d.Message = v1alpha1.ResultFailed, end.err.Error()+mayBeLeft
		case len(found) != 1:
			d.Result = v1alpha1.ResultFailed
			d.Message = fmt.Sprintf("Job %s reported no result for this database", name)
			if len(found) > 1 {
				d.Message = fmt.Sprintf("Job %s reported more than one result for this database", name)
			}
		default:
			it := found[0]
			d.Result, d.Size, d.SHA256, d.Message, d.LeftOnNode = it.Result, it.Size, it.SHA256, it.Message, it.LeftOnNode
			if it.Result == v1alpha1.ResultSucceeded {
				d.Key = objectstore.Key(l.Prefix, l.Namespace, l.Cluster, l.Run, d.Name, ".zip")
			}
		}
		failed = failed || d.Result != v1alpha1.ResultSucceeded
	}
	return failed
}

// podProblem says what the pods of an unfinished Job are doing, with the reason Kubernetes gives for one that does not
// start.
func podProblem(pods []corev1.Pod) string {
	for i := range pods {
		p := &pods[i]
		if podEnded(p) {
			continue
		}
		state := workerState(p)
		if state.Running != nil {
			return fmt.Sprintf("pod %s is running", p.Name)
		}
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse {
				return fmt.Sprintf("pod %s is not scheduled: %s", p.Name, joinNonEmpty(cond.Reason, cond.Message))
			}
		}
		if w := state.Waiting; w != nil && w.Reason != "" && w.Reason != "ContainerCreating" {
			return fmt.Sprintf("pod %s cannot start: %s", p.Name, joinNonEmpty(w.Reason, w.Message))
		}
		return fmt.Sprintf("pod %s has not started; a missing Secret or key keeps it from starting", p.Name)
	}
	return "it has no pod yet"
}

// giveUp fails every database without a result and then stops the run.
func (r *RunReconciler) giveUp(ctx context.Context, run Run, reason, msg string) (ctrl.Result, error) {
	before := run.RunStatus().DeepCopy()
	failWithoutResult(run.RunStatus().Databases, msg)
	setSucceeded(run, metav1.ConditionUnknown, reason, msg)
	if err := r.saveStatus(ctx, run, before); err != nil {
		return ctrl.Result{}, err
	}
	return r.conclude(ctx, run)
}

// conclude finishes a run whose databases all have a result, once nothing of it works any more: a worker told to stop
// still deletes its archive from the database node, and neither another run nor an upgrade may start meanwhile.
func (r *RunReconciler) conclude(ctx context.Context, run Run) (ctrl.Result, error) {
	st := run.RunStatus()
	reason, msg := "", ""
	if cond := meta.FindStatusCondition(st.Conditions, v1alpha1.ConditionSucceeded); cond != nil {
		switch cond.Reason {
		case reasonTimedOut, reasonClusterNotFound, reasonClaimLost:
			reason, msg = cond.Reason, strings.TrimSuffix(cond.Message, waitingForPod)
		}
	}
	stopped, err := r.stopJobs(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !stopped {
		before := st.DeepCopy()
		waitReason, waitMsg := reason, msg
		if reason == "" {
			waitReason, waitMsg = reasonJobRunning, "every database has a result"
		}
		setSucceeded(run, metav1.ConditionUnknown, waitReason, waitMsg+waitingForPod)
		return ctrl.Result{RequeueAfter: requeueStopping}, r.saveStatus(ctx, run, before)
	}

	var failed []string
	for _, d := range st.Databases {
		if d.Result != v1alpha1.ResultSucceeded {
			failed = append(failed, d.Name)
		}
	}
	total := len(st.Databases)
	if len(failed) == 0 && total > 0 {
		return r.finish(ctx, run, v1alpha1.PhaseSucceeded, reasonAllSucceeded, fmt.Sprintf("%d databases, location %s", total, st.Location))
	}
	phase := v1alpha1.PhasePartiallyFailed
	if len(failed) == total {
		phase = v1alpha1.PhaseFailed
	}
	summary := fmt.Sprintf("%d of %d databases failed: %s", len(failed), total, strings.Join(failed[:min(len(failed), namedDatabases)], ", "))
	if len(failed) > namedDatabases {
		summary += ", ..."
	}
	if reason == "" {
		return r.finish(ctx, run, phase, reasonDatabasesFailed, summary)
	}
	return r.finish(ctx, run, phase, reason, msg+"; "+summary)
}

// stopJobs deletes the Jobs of the run that can still do something, and reports whether none can any more and every
// worker has stopped. A Job is deleted in the foreground: it is there until its pods are gone, and starts no new one.
func (r *RunReconciler) stopJobs(ctx context.Context, run Run) (stopped bool, err error) {
	jobs := &batchv1.JobList{}
	if err := r.APIReader.List(ctx, jobs, client.InNamespace(run.Object().GetNamespace()),
		client.MatchingLabels{resources.RunUIDLabel: string(run.Object().GetUID())}); err != nil {
		return false, fmt.Errorf("list the Jobs of the run: %w", err)
	}
	pods, err := r.workerPods(ctx, run, "")
	if err != nil {
		return false, err
	}
	stopped = true
	podsOf := map[string]int{}
	for i := range pods {
		podsOf[pods[i].Labels[resources.JobLabel]]++
		stopped = stopped && podEnded(&pods[i])
	}
	workersEnded := stopped
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if job.DeletionTimestamp.IsZero() {
			// With a backoff limit of 0 a Job whose pod ended starts no other one, also before its status says so.
			if jobFinished(job) != nil || (workersEnded && podsOf[job.Name] > 0) {
				continue
			}
			err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground), client.Preconditions{UID: &job.UID})
			if client.IgnoreNotFound(err) != nil {
				return false, fmt.Errorf("delete Job %s: %w", job.Name, err)
			}
			logf.FromContext(ctx).Info("Stopping a Job", "job", job.Name)
		}
		stopped = false
	}
	return stopped, nil
}

// cancel ends a run that is being deleted.
func (r *RunReconciler) cancel(ctx context.Context, run Run) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(run.Object(), runFinalizer) {
		return ctrl.Result{}, nil
	}
	stopped, err := r.stopJobs(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !stopped {
		before := run.RunStatus().DeepCopy()
		setSucceeded(run, metav1.ConditionUnknown, reasonCancelled, "the run was deleted"+waitingForPod)
		return ctrl.Result{RequeueAfter: requeueStopping}, r.saveStatus(ctx, run, before)
	}
	if run.RunStatus().Phase == v1alpha1.PhaseRunning {
		r.event(run, corev1.EventTypeNormal, reasonCancelled, "Stopped because the run was deleted")
	}
	return r.letGo(ctx, run)
}

// finish records the end of the run, which is final, and then releases the cluster. In this order a crash in between
// leaves a claim that the next reconcile releases, and never a run without a claim that looks unfinished.
func (r *RunReconciler) finish(ctx context.Context, run Run, phase, reason, msg string) (ctrl.Result, error) {
	now := metav1.NewTime(r.Now())
	st := run.RunStatus()
	st.Phase, st.EndTime = phase, &now
	result, eventType := metav1.ConditionFalse, corev1.EventTypeWarning
	if phase == v1alpha1.PhaseSucceeded {
		result, eventType = metav1.ConditionTrue, corev1.EventTypeNormal
	}
	setSucceeded(run, result, reason, msg)
	if err := r.Status().Update(ctx, run.Object()); err != nil {
		return ctrl.Result{}, fmt.Errorf("record the end of the run: %w", err)
	}
	r.event(run, eventType, phase, reason+": "+msg)
	logf.FromContext(ctx).Info("Run finished", "phase", phase, "reason", reason)
	return r.letGo(ctx, run)
}

// letGo releases the claim and then the object. Without the finalizer both are done.
func (r *RunReconciler) letGo(ctx context.Context, run Run) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(run.Object(), runFinalizer) {
		return ctrl.Result{}, nil
	}
	c, err := r.clusterOf(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if c != nil {
		if err := r.releaseRun(ctx, c, refOf(run)); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, client.IgnoreNotFound(r.patchFinalizer(ctx, run.Object(), controllerutil.RemoveFinalizer))
}

// patchFinalizer adds or removes the finalizer. The patch replaces the whole list, so it fails on a stale read.
func (r *RunReconciler) patchFinalizer(ctx context.Context, obj client.Object, change func(client.Object, string) bool) error {
	base := obj.DeepCopyObject().(client.Object)
	if !change(obj, runFinalizer) {
		return nil
	}
	if err := r.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("change the finalizer of the run: %w", err)
	}
	return nil
}

// saveStatus writes the status of the run if it changed, from the resourceVersion it was read with.
func (r *RunReconciler) saveStatus(ctx context.Context, run Run, before *v1alpha1.RunStatus) error {
	if apiequality.Semantic.DeepEqual(before, run.RunStatus()) {
		return nil
	}
	if err := r.Status().Update(ctx, run.Object()); err != nil {
		return fmt.Errorf("write the status of the run: %w", err)
	}
	return nil
}

func (r *RunReconciler) event(run Run, eventType, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(run.Object(), eventType, reason, msg)
	}
}

func setSucceeded(run Run, s metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&run.RunStatus().Conditions, metav1.Condition{
		Type: v1alpha1.ConditionSucceeded, Status: s, Reason: reason, Message: msg, ObservedGeneration: run.Object().GetGeneration(),
	})
}
