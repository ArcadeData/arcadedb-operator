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
	"maps"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

// containerCreating is the reason a container waits with until its volumes are mounted: it says nothing about a problem.
const containerCreating = "ContainerCreating"

func jobMessage(st *v1alpha1.RunStatus, name string, index int) string {
	total := int(st.ExpectedDatabases)
	if total == 0 {
		return fmt.Sprintf("Job %s reads which databases the backup has, and works on the first %d", name, worker.MaxDatabases)
	}
	first := index * worker.MaxDatabases
	return fmt.Sprintf("Job %s works on databases %d to %d of %d", name, first+1, min(first+worker.MaxDatabases, total), total)
}

// resultName is the name a result stands for: a restore can restore one archive twice, under different names.
func resultName(d v1alpha1.DatabaseResult) string {
	if d.TargetName != "" {
		return d.TargetName
	}
	return d.Name
}

// nextJob is the index of the first Job that has a database without a result, -1 when there is none. The restore of a
// whole backup only has entries with a result: its next Job is the one after them, until all expected ones are there or
// the run was given up.
func nextJob(st *v1alpha1.RunStatus, whole bool) int {
	i := slices.IndexFunc(st.Databases, func(d v1alpha1.DatabaseResult) bool { return d.Result == "" })
	if i < 0 && whole && stoppedFor(st) == nil && (st.ExpectedDatabases == 0 || len(st.Databases) < int(st.ExpectedDatabases)) {
		i = len(st.Databases)
	}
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
	cfg.Members, err = r.members(ctx, c)
	if err != nil {
		return nil, err
	}
	ca, err := caBundle(ctx, r.APIReader, c)
	if err != nil {
		return nil, err
	}
	cfg.CA = string(ca)
	st := run.RunStatus()
	cfg.Databases = make([]string, len(st.Databases))
	for i, d := range st.Databases {
		cfg.Databases[i] = d.Name
		if cfg.Mode == worker.ModeRestore && !cfg.Whole {
			cfg.Targets = append(cfg.Targets, resultName(d))
		}
	}
	if cfg.Whole {
		cfg.Total, cfg.Digest = int(st.ExpectedDatabases), st.DatabasesDigest
	}
	job, cm := resources.WorkerJob(resources.RunInfo{
		Owner: run.Object(), Kind: run.Kind(), PasswordSecret: c.Spec.CredentialsSecret,
		Destination: *st.Destination, Worker: cfg, Now: r.Now(),
	}, index, r.WorkerImage)

	same, refused, err := r.createConfig(ctx, run, cm)
	if err == nil && refused == nil && !same {
		// The members or the bundle changed since. A ConfigMap of a run is immutable, and the operator may not delete one.
		// So this Job gets its own, and the old one goes with the run.
		resources.NameConfigByContent(job, cm)
		if same, refused, err = r.createConfig(ctx, run, cm); err == nil && refused == nil && !same {
			refused = fmt.Errorf("the ConfigMap %s has another content than its name says", cm.Name)
		}
	}
	if err != nil || refused != nil {
		return refused, err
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

// createConfig creates the ConfigMap of a Job, or finds the one left by a reconcile that did not get to the Job. same is
// false when that one has another content.
func (r *RunReconciler) createConfig(ctx context.Context, run Run, cm *corev1.ConfigMap) (same bool, refused, err error) {
	existing := &corev1.ConfigMap{}
	err = r.Create(ctx, cm)
	if apierrors.IsAlreadyExists(err) {
		err = r.APIReader.Get(ctx, client.ObjectKeyFromObject(cm), existing)
	} else {
		existing = cm
	}
	switch {
	case err != nil:
		return false, nil, fmt.Errorf("create ConfigMap %s: %w", cm.Name, err)
	case !metav1.IsControlledBy(existing, run.Object()):
		return false, fmt.Errorf("a ConfigMap %s exists that does not belong to this run", cm.Name), nil
	}
	return maps.Equal(existing.Data, cm.Data), nil, nil
}

// members returns the URL of every ordinal up to the largest of the replicas of the StatefulSet, those of the spec, and the
// members in the status, which may still run when somebody deleted the StatefulSet: the pods that exist and those a scale-up
// under way is about to add. A scale-up waits for no run, so one that is asked for after
// the Job was created adds members its worker does not know. If one of those leads, the worker finds no leader and fails
// its databases after its wait for one; the next Job gets the new list. A scale-down does wait for the run.
func (r *RunReconciler) members(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (map[string]string, error) {
	count := max(c.Spec.Replicas, int32(len(c.Status.Members)))
	sts := &appsv1.StatefulSet{}
	err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(c), sts)
	switch {
	case err == nil:
		count = max(count, replicasOf(sts))
	case !apierrors.IsNotFound(err):
		return nil, fmt.Errorf("get StatefulSet %s: %w", c.Name, err)
	}
	endpoint, err := r.podEndpoints(ctx, c)
	if err != nil {
		return nil, err
	}
	urls := make(map[string]string, count)
	for i := range count {
		urls[podName(c, i)] = endpoint(i)
	}
	return urls, nil
}

// podEndpoints returns the URL of a member by its pod, read now: status.members can be of before the pod was replaced, and
// the password must not go in clear to one that serves HTTPS since. A member without a pod will start with the settings in
// use, whatever its last pod did.
func (r *RunReconciler) podEndpoints(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (func(ordinal int32) string, error) {
	pods := &corev1.PodList{}
	if err := r.APIReader.List(ctx, pods, client.InNamespace(c.Namespace), client.MatchingLabels(resources.SelectorLabels(c))); err != nil {
		return nil, fmt.Errorf("list the pods of cluster %s: %w", c.Name, err)
	}
	https := make(map[string]bool, len(pods.Items))
	for i := range pods.Items {
		https[pods.Items[i].Name] = resources.ServesHTTPS(&pods.Items[i])
	}
	return func(ordinal int32) string {
		serves, found := https[podName(c, ordinal)]
		if !found {
			serves = startsWithHTTPS(c)
		}
		return r.Endpoint(c, ordinal, serves)
	}, nil
}

// findJob reads the Job with the given name, nil when there is none, and its pods.
func (r *RunReconciler) findJob(ctx context.Context, run Run, name string) (*batchv1.Job, []corev1.Pod, error) {
	job := &batchv1.Job{}
	err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: run.Object().GetNamespace(), Name: name}, job)
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get Job %s: %w", name, err)
	}
	pods, err := r.workerPods(ctx, run, name)
	return job, pods, err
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

// livePod returns the first pod whose worker has not stopped, nil when all have.
func livePod(pods []corev1.Pod) *corev1.Pod {
	for i := range pods {
		if !podEnded(&pods[i]) {
			return &pods[i]
		}
	}
	return nil
}

// podOnNode names a pod and the node it runs on.
func podOnNode(p *corev1.Pod) string {
	if p.Spec.NodeName == "" {
		return "pod " + p.Name
	}
	return "pod " + p.Name + " on node " + p.Spec.NodeName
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

// record takes what a Job left into the status, and returns why the run must stop there, if it must. A run whose worker
// failed at the deadline has timed out, whatever else the worker says.
func (r *RunReconciler) record(run Run, index int, name string, end jobEnd) *runError {
	late := !end.at.Before(deadlineOf(run))
	if run.WorkerConfig().Whole {
		if stop := addReported(run, end); stop != nil {
			if late {
				return &runError{reasonTimedOut, timedOut(run) + ": " + stop.message}
			}
			return stop
		}
	}
	if failed := r.collect(run, index, name, end); failed && late {
		setSucceeded(run, metav1.ConditionUnknown, reasonTimedOut, timedOut(run))
	}
	return nil
}

// addReported adds the databases that a Job of a whole restore says it worked on to the status, without their results,
// and records how many there are in all and the digest of their list, which the first Job finds out. It returns why the
// run cannot go on when the report does not say that beyond doubt, and changes nothing then: no name and no number is
// guessed.
func addReported(run Run, end jobEnd) *runError {
	st, rep := run.RunStatus(), end.report
	first, expected := len(st.Databases), int(st.ExpectedDatabases)
	switch {
	case end.err != nil:
		return &runError{reasonNoReport, end.err.Error() + run.MayBeLeft()}
	case rep.Refused != "":
		return &runError{reasonRefused, rep.Refused}
	case expected != 0 && rep.Total != expected:
		return &runError{reasonNoReport, fmt.Sprintf("the worker reported %d databases in all, the first one %d", rep.Total, expected)}
	case len(rep.Items) != min(rep.Total-first, worker.MaxDatabases):
		return &runError{reasonNoReport, fmt.Sprintf("the worker reported %d results for %d databases", len(rep.Items), rep.Total)}
	}
	seen := make(map[string]bool, first+len(rep.Items))
	for _, d := range st.Databases {
		seen[d.Name] = true
	}
	for _, it := range rep.Items {
		if seen[it.Name] {
			return &runError{reasonNoReport, fmt.Sprintf("the workers reported database %q twice", it.Name)}
		}
		seen[it.Name] = true
	}
	if expected == 0 {
		if rep.Digest == "" {
			return &runError{reasonNoReport, "the worker reported no digest of the list of databases"}
		}
		st.DatabasesDigest = rep.Digest
	}
	for _, it := range rep.Items {
		st.Databases = append(st.Databases, v1alpha1.DatabaseResult{Name: it.Name, TargetName: it.Name})
	}
	st.ExpectedDatabases = int32(rep.Total)
	return nil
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
		switch found := items[resultName(*d)]; {
		case d.Result != "":
		case end.err != nil:
			d.Result, d.Message = v1alpha1.ResultFailed, end.err.Error()+run.MayBeLeft()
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
	p := livePod(pods)
	if p == nil {
		return "it has no pod yet"
	}
	state := workerState(p)
	switch {
	case p.DeletionTimestamp != nil:
		return podOnNode(p) + " is being deleted"
	case state.Running != nil:
		return podOnNode(p) + " is running"
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse {
			return fmt.Sprintf("pod %s is not scheduled: %s", p.Name, joinNonEmpty(cond.Reason, cond.Message))
		}
	}
	if w := state.Waiting; w != nil && w.Reason != "" && w.Reason != containerCreating {
		return fmt.Sprintf("pod %s cannot start: %s", p.Name, joinNonEmpty(w.Reason, w.Message))
	}
	// Which one is missing is in the Events of the pod only, which the operator does not read.
	return fmt.Sprintf("pod %s has not started; one of its Secrets, or a key in it, may be missing: %s", p.Name, strings.Join(secretsOf(p), ", "))
}

// secretsOf returns the names of the Secrets without which the pod cannot start.
func secretsOf(p *corev1.Pod) []string {
	var names []string
	for _, v := range p.Spec.Volumes {
		if v.Secret != nil {
			names = append(names, v.Secret.SecretName)
		}
		if v.Projected == nil {
			continue
		}
		for _, src := range v.Projected.Sources {
			if s := src.Secret; s != nil && (s.Optional == nil || !*s.Optional) {
				names = append(names, s.Name)
			}
		}
	}
	return names
}

// neverStarted reports whether it is certain that no worker of an unfinished Job has ever started. A pod that is being
// deleted, or whose node never reported it, may be on a lost node and working.
func neverStarted(job *batchv1.Job, pods []corev1.Pod) bool {
	if len(pods) == 0 {
		// A pod that was there and is gone may have worked. The Job ends by itself when its controller notices.
		st := job.Status
		ended := st.UncountedTerminatedPods
		return st.Active == 0 && st.Failed == 0 && st.Succeeded == 0 && (ended == nil || len(ended.Failed)+len(ended.Succeeded) == 0)
	}
	return !slices.ContainsFunc(pods, func(p corev1.Pod) bool { return !waitsToStart(&p) })
}

// waitsToStart reports whether the pod is known not to have started its worker: it has no node, or its node says so.
func waitsToStart(p *corev1.Pod) bool {
	if p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodPending {
		return false
	}
	if p.Spec.NodeName == "" {
		return true
	}
	i := slices.IndexFunc(p.Status.ContainerStatuses, func(cs corev1.ContainerStatus) bool { return cs.Name == resources.WorkerContainerName })
	if i < 0 {
		return false
	}
	cs := p.Status.ContainerStatuses[i]
	return cs.State.Waiting != nil && cs.LastTerminationState.Terminated == nil && cs.RestartCount == 0
}

// notStarted says why the worker of a Job did not start. It can still have started since its pod was read, or on a node
// that was lost just before: until it is told to stop it works then, and its results do not count.
func notStarted(run Run, job *batchv1.Job, pods []corev1.Pod) string {
	doing := podProblem(pods)
	if len(pods) == 0 {
		doing += fmt.Sprintf("; a quota, an admission rule or a missing ServiceAccount %s can be why, see the Events of the Job",
			cmp.Or(job.Spec.Template.Spec.ServiceAccountName, "default"))
	}
	return fmt.Sprintf("the worker of Job %s did not start within %s: %s; if it started after all, %s",
		job.Name, workerStartLimit, doing, strings.TrimPrefix(run.MayBeLeft(), "; "))
}

// stopJobs deletes the Jobs of the run that can still do something. waiting names what has not stopped yet, and is empty
// once no Job can start a pod and every worker has stopped. A Job is deleted in the foreground: it is there until its
// pods are gone, and starts no new one.
//
// The wait has an end, because a pod on a lost node never reports its own. Its worker stops itself at the deadline of the
// run, also when it is cut off from the cluster. So after JobMargin nothing is waited for, and abandoned names what did
// not confirm its end.
func (r *RunReconciler) stopJobs(ctx context.Context, run Run) (waiting, abandoned string, err error) {
	jobs := &batchv1.JobList{}
	if err := r.APIReader.List(ctx, jobs, client.InNamespace(run.Object().GetNamespace()),
		client.MatchingLabels{resources.RunUIDLabel: string(run.Object().GetUID())}); err != nil {
		return "", "", fmt.Errorf("list the Jobs of the run: %w", err)
	}
	pods, err := r.workerPods(ctx, run, "")
	if err != nil {
		return "", "", err
	}
	podsOf := map[string]int{}
	for i := range pods {
		podsOf[pods[i].Labels[resources.JobLabel]]++
	}
	live, stopping := livePod(pods), ""
	for i := range jobs.Items {
		job := &jobs.Items[i]
		if job.DeletionTimestamp.IsZero() {
			// With a backoff limit of 0 a Job whose pod ended starts no other one, also before its status says so.
			if jobFinished(job) != nil || (live == nil && podsOf[job.Name] > 0) {
				continue
			}
			err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground), client.Preconditions{UID: &job.UID})
			if client.IgnoreNotFound(err) != nil {
				return "", "", fmt.Errorf("delete Job %s: %w", job.Name, err)
			}
			logf.FromContext(ctx).Info("Stopping a Job", "job", job.Name)
		}
		stopping = job.Name
	}

	// A run without a start time has no Job.
	tooLate := run.RunStatus().StartTime != nil && !r.Now().Before(deadlineOf(run).Add(resources.JobMargin))
	switch {
	case live == nil && stopping == "":
		return "", "", nil
	case tooLate && live != nil:
		return "", podOnNode(live) + " did not report its end in time" + run.MayBeLeft(), nil
	case tooLate:
		return "", "Job " + stopping + " was not removed in time" + run.MayBeLeft(), nil
	case live != nil:
		return podOnNode(live) + " to stop and clean up" + forceDelete, "", nil
	}
	return "Job " + stopping + " to be removed", "", nil
}
