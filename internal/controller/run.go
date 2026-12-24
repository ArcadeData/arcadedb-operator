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
	"errors"
	"fmt"
	"strings"
	"time"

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

	// workerStartLimit is how long after the creation of a Job its worker has to start. What keeps it from starting, such
	// as a wrong name of a Secret, may never end by itself, and the run holds the cluster meanwhile.
	workerStartLimit = 15 * time.Minute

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
	// How the restore of a whole backup ended when a Job did not say which databases it worked on.
	reasonNoReport = "NoReport"
	reasonRefused  = "Refused"
	// No worker of the run started within workerStartLimit.
	reasonWorkerNotStarted = "WorkerNotStarted"

	reasonStarted = "Started"

	// nowWaiting separates the message of a run that only waits for its Job to stop from what it waits for.
	nowWaiting = "; now waiting for "
	// forceDelete is the way out of a wait for a pod. Without a lost node the worker is still cleaning up.
	forceDelete = "; if its node is lost, force-deleting the pod ends the wait"
	// namedDatabases is how many failed databases a message names; the status has all of them.
	namedDatabases = 5
	// andMore ends a list that does not name everything.
	andMore = ", ..."

	// The API server refuses longer messages.
	maxEventMessage     = 1024
	maxConditionMessage = 32768
)

// Run is a backup or a restore: what reconcileRun needs to know about it.
type Run interface {
	Object() client.Object
	Kind() string
	ClusterName() string
	Timeout() time.Duration
	RunStatus() *v1alpha1.RunStatus
	// Destination is the location the run works with. A *runError ends the run, a *runWait keeps it Pending.
	Destination(c *v1alpha1.ArcadeDBCluster) (*v1alpha1.S3Destination, error)
	// Databases returns the databases of the run, asked once, when it starts. endpoint is the leader. A *runError ends the
	// run; after any other error it is tried again. When WorkerConfig is Whole there are none: the Jobs report them.
	Databases(ctx context.Context, cl arcade.BackupClient, endpoint string) ([]v1alpha1.DatabaseResult, error)
	// WorkerConfig is the mode, the name and the location of the run, read when the status has its destination.
	WorkerConfig() worker.Config
	// MayBeLeft is the end of a message about a worker whose last words are missing: what it can have left behind.
	MayBeLeft() string
}

// runError is a reason a run can never start.
type runError struct{ reason, message string }

func (e *runError) Error() string { return e.message }

// runWait is a reason a run cannot start yet.
type runWait struct{ reason, message string }

func (e *runWait) Error() string { return e.message }

// RunReconciler drives a run from Pending to its end.
type RunReconciler struct {
	client.Client
	// APIReader reads from the API server, bypassing the cache: every decision is made on it.
	APIReader client.Reader
	Recorder  record.EventRecorder
	// Arcade builds the client that asks the leader for its version and databases. caPEM is the bundle to verify it with,
	// nil without TLS.
	Arcade func(user, password string, caPEM []byte) (arcade.BackupClient, error)
	// Endpoint is the HTTP or HTTPS base URL of the member with the given ordinal.
	Endpoint func(c *v1alpha1.ArcadeDBCluster, ordinal int32, https bool) string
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
	if c.Status.ActiveRun == nil && !isPreUpgradeBackup(c, ref) {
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
	cl, err := memberClient(ctx, r.APIReader, r.Arcade, c, password)
	if isCopyError(err) {
		return r.wait(ctx, run, c, reasonCertificateCopyUnusable, err.Error())
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	asking, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	endpoint, err := r.podEndpoints(asking, c)
	if err != nil {
		return ctrl.Result{}, err
	}
	dbs, err := run.Databases(asking, cl, endpoint(ordinalOf(c.Status.Leader)))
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
	cfg := run.WorkerConfig()
	l := cfg.Location
	st.Location = locationURL(dest.Bucket, objectstore.RunPrefix(l.Prefix, l.Namespace, l.Cluster, l.Run))
	st.Databases, st.ExpectedDatabases = dbs, int32(len(dbs))
	what := fmt.Sprintf("%d databases", len(dbs))
	if cfg.Whole {
		what = "all databases of the backup"
	}
	setSucceeded(run, metav1.ConditionUnknown, reasonStarted, what+" to process")
	if err := r.Status().Update(ctx, run.Object()); err != nil {
		return ctrl.Result{}, fmt.Errorf("record the start of the run: %w", err)
	}
	r.event(run, corev1.EventTypeNormal, reasonStarted, fmt.Sprintf("Started with %s, location %s", what, st.Location))
	return r.advance(ctx, run, c)
}

// locationURL is the status.location of a run with the given key prefix.
func locationURL(bucket, prefix string) string {
	return "s3://" + bucket + "/" + strings.TrimSuffix(prefix, "/")
}

// failStart ends the run for a *runError, and waits after any other error.
func (r *RunReconciler) failStart(ctx context.Context, run Run, c *v1alpha1.ArcadeDBCluster, err error) (ctrl.Result, error) {
	var final *runError
	var notYet *runWait
	switch {
	case errors.As(err, &final):
		return r.finish(ctx, run, v1alpha1.PhaseFailed, final.reason, final.message)
	case errors.As(err, &notYet):
		return r.wait(ctx, run, c, notYet.reason, notYet.message)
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
	deadline := deadlineOf(run)
	whole := run.WorkerConfig().Whole
	for {
		index := nextJob(st, whole)
		if index < 0 {
			return r.conclude(ctx, run)
		}
		// problem is why no report of the Job will ever come.
		problem := ""

		before := st.DeepCopy()
		name := resources.JobName(run.Object().GetName(), run.Object().GetUID(), index)
		job, pods, err := r.findJob(ctx, run, name)
		if err != nil {
			return ctrl.Result{}, err
		}
		var end jobEnd
		if job != nil && metav1.IsControlledBy(job, run.Object()) {
			end = observeJob(job, pods)
		}
		// A Job that is over has results, whatever happened to the cluster since. Anything else needs the cluster.
		switch {
		case end.over:
		case c == nil:
			return r.giveUp(ctx, run, reasonClusterNotFound, clusterGone(run))
		case c.Status.ActiveRun == nil || *c.Status.ActiveRun != refOf(run):
			// The cluster was re-created, or its status was edited: something else may be working on it.
			return r.giveUp(ctx, run, reasonClaimLost, fmt.Sprintf("the run lost its claim on cluster %s", c.Name))
		}

		switch {
		case job == nil && st.Jobs > int32(index):
			problem = fmt.Sprintf("Job %s is gone", name) + run.MayBeLeft()
		case job == nil:
			if !r.Now().Before(deadline) {
				return r.giveUp(ctx, run, reasonTimedOut, timedOut(run))
			}
			// The pod of a Job that somebody deleted can outlive it for a while.
			pods, err := r.workerPods(ctx, run, "")
			if err != nil {
				return ctrl.Result{}, err
			}
			if p := livePod(pods); p != nil {
				setSucceeded(run, metav1.ConditionUnknown, reasonJobRunning, fmt.Sprintf("waiting for %s to stop before the next Job%s", podOnNode(p), forceDelete))
				return ctrl.Result{RequeueAfter: requeueStopping}, r.saveStatus(ctx, run, before)
			}
			refused, err := r.createJob(ctx, run, c, index, deadline)
			switch {
			case err != nil:
				setSucceeded(run, metav1.ConditionUnknown, reasonJobNotCreated, fmt.Sprintf("Job %s cannot be created: %v", name, err))
				return ctrl.Result{}, errors.Join(err, r.saveStatus(ctx, run, before))
			case refused != nil:
				problem = refused.Error()
			default:
				st.Jobs = int32(index) + 1
				setSucceeded(run, metav1.ConditionUnknown, reasonJobRunning, jobMessage(st, name, index))
				return ctrl.Result{RequeueAfter: requeueJob}, r.saveStatus(ctx, run, before)
			}
		case !metav1.IsControlledBy(job, run.Object()):
			problem = fmt.Sprintf("a Job %s exists that does not belong to this run", name)
		case !end.over:
			st.Jobs = int32(index) + 1
			doing := podProblem(pods)
			if stop := deadline.Add(resources.StopMargin); r.Now().After(stop) {
				return r.giveUp(ctx, run, reasonTimedOut, timedOut(run)+": "+doing+run.MayBeLeft())
			}
			if r.Now().After(job.CreationTimestamp.Add(workerStartLimit)) && neverStarted(job, pods) {
				// The next Jobs of the run need the same image, Secrets and nodes: each would hold the cluster as long again.
				return r.giveUp(ctx, run, reasonWorkerNotStarted, notStarted(run, job, pods))
			}
			if p := livePod(pods); p != nil && p.DeletionTimestamp != nil {
				doing += forceDelete
			}
			setSucceeded(run, metav1.ConditionUnknown, reasonJobRunning, jobMessage(st, name, index)+": "+doing)
			return ctrl.Result{RequeueAfter: requeueJob}, r.saveStatus(ctx, run, before)
		default:
			st.Jobs = int32(index) + 1
			if stop := r.record(run, index, name, end); stop != nil {
				return r.giveUp(ctx, run, stop.reason, stop.message)
			}
		}
		switch {
		case problem != "" && whole:
			// Without the report nobody knows which databases the Job worked on, nor which ones come next.
			return r.giveUp(ctx, run, reasonNoReport, problem)
		case problem != "":
			failJob(st, index, problem)
		}
		if err := r.saveStatus(ctx, run, before); err != nil {
			return ctrl.Result{}, err
		}
	}
}

func clusterGone(run Run) string {
	return fmt.Sprintf("cluster %s does not exist or is being deleted", run.ClusterName())
}

// deadlineOf is when the workers of a run that has started stop themselves.
func deadlineOf(run Run) time.Time { return run.RunStatus().StartTime.Add(run.Timeout()) }

func timedOut(run Run) string { return fmt.Sprintf("the run reached its timeout of %s", run.Timeout()) }

// stoppedFor returns the condition of a run that ends for another reason than the results of its databases, else nil.
func stoppedFor(st *v1alpha1.RunStatus) *metav1.Condition {
	cond := meta.FindStatusCondition(st.Conditions, v1alpha1.ConditionSucceeded)
	if cond == nil {
		return nil
	}
	switch cond.Reason {
	case reasonTimedOut, reasonClusterNotFound, reasonClaimLost, reasonNoReport, reasonRefused, reasonWorkerNotStarted:
		return cond
	}
	return nil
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
// still deletes its archive from the database pod, and neither another run nor an upgrade may start meanwhile. The run
// says so when it ends without the word of a pod.
func (r *RunReconciler) conclude(ctx context.Context, run Run) (ctrl.Result, error) {
	st := run.RunStatus()
	reason, msg := "", ""
	if cond := stoppedFor(st); cond != nil {
		reason, msg = cond.Reason, cond.Message
		if i := strings.LastIndex(msg, nowWaiting); i >= 0 {
			msg = msg[:i]
		}
	}
	waiting, abandoned, err := r.stopJobs(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if waiting != "" {
		before := st.DeepCopy()
		waitReason, waitMsg := reason, msg
		if reason == "" {
			waitReason, waitMsg = reasonJobRunning, "every database has a result"
		}
		setSucceeded(run, metav1.ConditionUnknown, waitReason, waitMsg+nowWaiting+waiting)
		return ctrl.Result{RequeueAfter: requeueStopping}, r.saveStatus(ctx, run, before)
	}
	if abandoned != "" {
		abandoned = "; " + abandoned
	}

	var failed []string
	for _, d := range st.Databases {
		if d.Result != v1alpha1.ResultSucceeded {
			failed = append(failed, resultName(d))
		}
	}
	// Of a whole backup some databases may have no entry, because the Job that would have named them did not.
	named := len(st.Databases)
	total := max(named, int(st.ExpectedDatabases))
	if len(failed) == 0 && named == total && total > 0 {
		return r.finish(ctx, run, v1alpha1.PhaseSucceeded, reasonAllSucceeded, fmt.Sprintf("%d databases, location %s", total, st.Location)+abandoned)
	}
	phase := v1alpha1.PhasePartiallyFailed
	if len(failed) == named {
		phase = v1alpha1.PhaseFailed
	}
	var parts []string
	if len(failed) > 0 {
		text := fmt.Sprintf("%d of %d databases failed: %s", len(failed), total, strings.Join(failed[:min(len(failed), namedDatabases)], ", "))
		if len(failed) > namedDatabases {
			text += andMore
		}
		parts = append(parts, text)
	}
	if named < total {
		parts = append(parts, fmt.Sprintf("%d of %d databases have no result", total-named, total))
	}
	if total == 0 {
		parts = append(parts, "no database has a result")
	}
	summary := strings.Join(parts, "; ") + abandoned
	if reason == "" {
		return r.finish(ctx, run, phase, reasonDatabasesFailed, summary)
	}
	return r.finish(ctx, run, phase, reason, msg+"; "+summary)
}

// cancel ends a run that is being deleted.
func (r *RunReconciler) cancel(ctx context.Context, run Run) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(run.Object(), runFinalizer) {
		return ctrl.Result{}, nil
	}
	waiting, abandoned, err := r.stopJobs(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if waiting != "" {
		before := run.RunStatus().DeepCopy()
		setSucceeded(run, metav1.ConditionUnknown, reasonCancelled, "the run was deleted"+nowWaiting+waiting)
		return ctrl.Result{RequeueAfter: requeueStopping}, r.saveStatus(ctx, run, before)
	}
	switch {
	case abandoned != "":
		// The object goes away with its status: the Event is what stays.
		r.event(run, corev1.EventTypeWarning, reasonCancelled, "The run was deleted; "+abandoned)
	case run.RunStatus().Phase == v1alpha1.PhaseRunning:
		// The worker cleans up, but the server finishes what it had begun after its client is gone: a restore, and also
		// the archive of a backup, which then nobody deletes.
		r.event(run, corev1.EventTypeNormal, reasonCancelled, "Stopped because the run was deleted"+run.MayBeLeft())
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
		r.Recorder.Event(run.Object(), eventType, reason, bounded(msg, maxEventMessage))
	}
}

// bounded cuts s to limit bytes.
func bounded(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return strings.ToValidUTF8(s[:limit-3], "") + "..."
}

func setSucceeded(run Run, s metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&run.RunStatus().Conditions, metav1.Condition{
		Type: v1alpha1.ConditionSucceeded, Status: s, Reason: reason, Message: bounded(msg, maxConditionMessage),
		ObservedGeneration: run.Object().GetGeneration(),
	})
}
