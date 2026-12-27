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
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/security"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial"
)

const (
	// kindTemplate is a full restart for a change of the spec after a failed one, such as another image.
	kindTemplate = "Template"

	waitsForScaleDown = "the scale-down"

	reasonFullRestart                = "FullRestart"
	reasonFullRestartFailed          = "FullRestartFailed"
	reasonFullRestartTemplateChanged = "FullRestartTemplateChanged"
	// reasonFullRestartTokenMissing: see tokenArgsLost.
	reasonFullRestartTokenMissing = "FullRestartTokenMissing"
	reasonWaitingForFullRestart   = "WaitingForFullRestart"
	// reasonFullRestartWaitsForRun on Upgrading holds back the runs queued behind the run that a full restart waits for.
	// It is not WaitingForRun, which an upgrade sets for the same and which lets the upgrade go first.
	reasonFullRestartWaitsForRun = "FullRestartWaitingForRun"
	// reasonFullRestartWaits is for everything else that a full restart waits for and that nobody has to allow. It is on
	// Upgrading after a failed restart, and on Progressing for the token of a cluster without TLS.
	reasonFullRestartWaits = "FullRestartWaiting"
)

// restartRuns reports whether a full restart is under way: recorded, and not failed.
func restartRuns(c *v1alpha1.ArcadeDBCluster) bool {
	f := c.Status.FullRestart
	return f != nil && !f.Failed
}

func allowanceSet(c *v1alpha1.ArcadeDBCluster) bool {
	_, ok := c.Annotations[security.AnnotationAllowFullRestart]
	return ok
}

// afterFailedRestart turns a change of the pod template after a failed full restart into another full restart: the members
// that are back run on the template of the failed one, and those that are not have nothing to mix with. The image that
// repairs the cluster comes this way. moves reports whether the template would change.
func (r *ArcadeDBClusterReconciler) afterFailedRestart(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, step security.Step, allowed bool) (
	next security.Step, moves bool, err error,
) {
	f := c.Status.FullRestart
	if f == nil || !f.Failed || step.Mode != security.None || s.live == nil {
		return step, false, nil
	}
	kind := kindTemplate
	if tokenArgsLost(c, s.live) && !tokenUnusable(s.tokenNote) {
		// The template without a token looks like one with the derived token, which the spec now asks for: it still takes a restart.
		kind = security.KindToken
	} else if moves, err = r.templateMoves(ctx, c, s); err != nil || !moves {
		return step, moves, err
	}
	if allowed {
		return security.Step{Mode: security.FullRestart, Kind: kind, Settings: s.withToken(s.inUse)}, true, nil
	}
	return security.Step{Mode: security.Blocked, Kind: kindTemplate, Settings: s.inUse, Message: "after the failed full restart, " +
		changeName(kind) + " needs another one. In it all members stop, and the databases are unavailable until they are back. " +
		"To allow it, set the annotation " + security.AnnotationAllowFullRestart + ": \"true\""}, true, nil
}

// planWithoutTLS is the planner, and afterFailedRestart, for a cluster without TLS: what is left to change there is the
// token, or the template after a failed full restart, such as one that turned TLS off. started reports whether a new full
// restart was stored; in is what was planned on.
func (r *ArcadeDBClusterReconciler) planWithoutTLS(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, gate upgradeGate) (
	started bool, in security.Input, moves bool, err error,
) {
	in = security.Input{InUse: s.inUse, Want: s.inUse}
	if restartRuns(c) || s.live == nil {
		// A new cluster has the token of its first template, and one whose StatefulSet is gone gets it back as it was.
		return false, in, false, nil
	}
	if err = r.wantToken(ctx, c, s); err != nil {
		return false, in, false, err
	}
	in = security.Input{
		InUse: s.inUse, Want: s.withToken(s.inUse),
		Allowed:   c.Annotations[security.AnnotationAllowFullRestart] == annotationOn,
		Available: available(c),
		Failed:    c.Status.FullRestart != nil && c.Status.FullRestart.Failed,
	}
	if in.Failed || tokenChanges(in.InUse, in.Want) {
		// Only then: a cluster with nothing to change reads what it did before there were tokens.
		if s.pods, err = r.memberPods(ctx, c); err != nil {
			return false, in, false, err
		}
	}
	in.Members = max(c.Spec.Replicas, int32(len(s.pods)), s.replicas())
	step, moves, err := r.afterFailedRestart(ctx, c, s, security.Plan(in), in.Allowed || in.Members == 1)
	switch {
	case err != nil:
		return false, in, moves, err
	case step.Mode == security.Blocked:
		if step.Kind == kindTemplate {
			noteBlocked(s, step)
		} else {
			noteTokenStep(s, in, step)
		}
		return false, in, moves, nil
	case step.Mode != security.FullRestart:
		return false, in, moves, nil
	}
	started, err = r.fullRestart(ctx, c, s, gate, step, in)
	return started, in, moves, err
}

// restartNote is what a full restart that has not started waits for, for the Upgrading condition, which exists with and
// without TLS. reconcile sets it after the upgrade, unless an upgrade is recorded.
type restartNote struct{ reason, msg string }

// noteBlocked reports a change of the template after a failed full restart that waits for the annotation. It is no matter
// of TLS, so not on TLSReady.
func noteBlocked(s *securityState, step security.Step) {
	s.note = &restartNote{reason: reasonRestartRequired, msg: "the full restart that failed is open: " + step.Message}
}

// notedBlocked notes a blocked change of the template, and returns the step that is left for TLSReady.
func notedBlocked(s *securityState, step security.Step) security.Step {
	if step.Mode != security.Blocked || step.Kind != kindTemplate {
		return step
	}
	noteBlocked(s, step)
	return security.Step{}
}

// reportWaitingRestart says that a full restart waits, as the next change of the pods. A recorded upgrade keeps its own
// condition, and so does a restart that is under way, or recorded and waiting for a run: that condition holds back the runs
// behind it.
func reportWaitingRestart(c *v1alpha1.ArcadeDBCluster, n *restartNote) {
	if n == nil || c.Status.Upgrade != nil || restartRuns(c) || c.Status.FullRestart != nil && restartWaitsForRun(c) {
		return
	}
	setUpgrading(c, metav1.ConditionFalse, n.reason, n.msg)
}

// restartWaitsForRun reports whether a full restart that has not started waits for a run. The runs queued behind it wait.
func restartWaitsForRun(c *v1alpha1.ArcadeDBCluster) bool {
	up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
	return up != nil && up.Reason == reasonFullRestartWaitsForRun
}

// allowanceWaited reports whether a change waits for the annotation that allows a full restart. One that is set while none
// does is removed, so that it cannot allow a later change that nobody has looked at.
func (r *ArcadeDBClusterReconciler) allowanceWaited(c *v1alpha1.ArcadeDBCluster, s *securityState, in security.Input, moves bool) bool {
	if restartRuns(c) {
		return false
	}
	if restartWaitsForAllowance(c, moves) {
		return true
	}
	probe := in
	probe.Allowed, probe.Available = false, true
	if !in.Failed && !in.Expired && in.Members != 1 {
		// A renewal would roll ahead of a change that waits for the annotation, which then still waits for it once the
		// cluster is Available. The probe asks about those changes only. Where nothing rolls, the renewal itself waits.
		probe.RollCopy, probe.NewCA = in.InUse.TLSSecret, false
	}
	if c.Spec.TLS != nil && s.source == nil {
		// The certificate may still come, for the change the annotation was set for.
		probe.Want.HTTPS, probe.Want.Replication = true, replicationWanted(c)
	}
	return security.Plan(probe).Mode == security.Blocked
}

// restartWaitsForAllowance reports whether, after a failed full restart, a change of the template waits for the annotation.
func restartWaitsForAllowance(c *v1alpha1.ArcadeDBCluster, moves bool) bool {
	f := c.Status.FullRestart
	return f != nil && f.Failed && moves
}

// fullRestart starts the full restart of the step, or says what it waits for. in is what was planned on.
func (r *ArcadeDBClusterReconciler) fullRestart(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, gate upgradeGate, step security.Step, in security.Input) (
	started bool, err error,
) {
	reason, waits := restartWaits(c, s, gate, in)
	if waits == "" {
		return true, r.startFullRestart(ctx, c, s, step)
	}
	withTLS := c.Spec.TLS != nil || c.Status.TLS != nil
	note := &restartNote{reason: reasonFullRestartWaits, msg: "the full restart for " + changeName(step.Kind) + " waits for " + waits}
	switch {
	case reason == reasonWaitingForRun:
		// It holds back the runs queued behind the one it waits for.
		note.reason = reasonFullRestartWaitsForRun
		s.note = note
	case in.Failed:
		if waits == waitsForImage && gate.closed() {
			note.msg += ", which waits itself: " + gate.msg + ". To go on without it, set the image back, or upgradePolicy.preUpgradeBackup to false"
		}
		s.note = note
	case withTLS:
		// TLSReady says it.
	case waits == waitsForScaleDown:
		// Progressing is about the scale-down.
		s.note = note
	case s.tokenNote == nil:
		// Upgrading is about the image or the roll.
		s.tokenNote = note
	}
	if withTLS {
		r.reportTLS(c, s, security.Step{Kind: step.Kind}, waits)
	}
	return false, nil
}

// restartWaits returns what a full restart has to wait for, with the reason to report, and "" when it may start. While a Job
// runs, the members must stay where they are.
//
// After an expiry neither the replacement of a member, the backup before an upgrade nor a scale-down gets anywhere, as nobody can
// reach the members: the restart goes ahead of them, and they follow. It changes nothing but the settings of TLS and token in the
// pod template if a replacement held that when it started, or as long as the backup does. After a failure the backup may still
// run, and to go past it is up to the user. A scale-down stands still while a full restart is recorded, also a failed one, and
// follows the next one. A cluster that only a full restart repairs does not wait for a roll or an image either.
func restartWaits(c *v1alpha1.ArcadeDBCluster, s *securityState, gate upgradeGate, in security.Input) (reason, waits string) {
	switch {
	case s.live != nil && tokenUnusable(s.tokenNote) && tokenArgsLost(c, s.live):
		return reasonAsExpected, "a token: the token arguments that the members run on are neither in ha.extraArgs nor in the pod template. " +
			"Put them back into ha.extraArgs, or make the token of the spec usable, see " + v1alpha1.ConditionProgressing
	case restartHeld(c) && !in.Expired:
		return reasonAsExpected, waitsForNodeReplacement
	case gate.closed() && !in.Expired:
		return reasonAsExpected, waitsForImage
	case in.Expired || c.Status.FullRestart != nil:
	case c.Status.ScaleDown != nil, c.Status.Upgrade == nil && scaleDownAccepted(c, s.replicas()):
		return reasonAsExpected, waitsForScaleDown
	}
	switch {
	case c.Status.ActiveRun != nil:
		return reasonWaitingForRun, describeRun(c.Status.ActiveRun)
	case s.live == nil:
		return reasonAsExpected, "the StatefulSet, which is missing"
	case in.Expired || in.Failed:
		return "", ""
	case c.Status.Upgrade != nil && !paused(c):
		return reasonAsExpected, "the rolling restart that is in progress"
	case imagePending(c, s):
		return reasonAsExpected, waitsForImage
	}
	return "", ""
}

// startFullRestart writes the copy, and then the settings of the step with the restart in one write of the status. The
// template follows them in the same reconcile; no member stops before a later one has recorded its revision. The restart
// takes the place of a roll that it makes unnecessary, and of its upgrade.
func (r *ArcadeDBClusterReconciler) startFullRestart(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, step security.Step) error {
	prevTLS, prevToken := c.Status.TLS.DeepCopy(), c.Status.ClusterToken.DeepCopy()
	var to *tlsmaterial.Material
	if c.Status.TLS != nil || step.Settings.UsesTLS() {
		var err error
		if to, err = r.recordSettings(ctx, c, s, step.Settings); err != nil {
			return err
		}
	}
	if err := r.recordToken(ctx, c, s, step.Settings); err != nil {
		return err
	}
	c.Status.FullRestart = &v1alpha1.FullRestartState{
		Kind: step.Kind, PreviousTLS: prevTLS, PreviousToken: prevToken, Step: v1alpha1.FullRestartStopping, StartedAt: r.metaNow(),
		// Recorded, as the template that this restart writes ends the hold: the other members do not run it yet.
		SettingsOnly: replacement.HoldsTemplate(&c.Status),
	}
	if c.Status.FullRestart.SettingsOnly {
		// Not the last completed one: after a failed full restart the members may run a newer one.
		c.Status.FullRestart.Image = templateImage(s.live)
	}
	// Only then: without the replacement nothing holds the template.
	dropped, why := r.dropForRestart(ctx, c)
	c.Status.SecurityRoll, c.Status.Upgrade = nil, nil
	setUpgrading(c, metav1.ConditionTrue, reasonFullRestart, "a full restart for "+changeName(step.Kind)+" has started")
	if c.Spec.TLS != nil || c.Status.TLS != nil {
		r.reportTLS(c, s, security.Step{}, "")
	}
	if err := r.storeSecurity(ctx, c); err != nil {
		return err
	}
	r.event(c, corev1.EventTypeNormal, "FullRestartStarted", "Started a full restart for "+changeName(step.Kind)+
		": every member stops, and the databases are unavailable until they are back")
	if dropped != "" {
		r.eventDropped(c, dropped, why)
	}
	if to != nil && to == s.source {
		r.warnAboutServiceName(c, to)
	}
	return nil
}

// dropForRestart takes the replacement of a member out of the status when nothing was deleted for it yet: nobody has a majority
// during the restart, and it starts again afterwards. When that cannot be read the record stays, and replaceMember drops it once it
// can. It returns the pod, "" when nothing was dropped, and why; the caller stores the status.
func (r *ArcadeDBClusterReconciler) dropForRestart(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (pod, why string) {
	n := c.Status.NodeReplacement
	if n == nil {
		return "", ""
	}
	if passed, err := r.pastDeletion(ctx, c, n); err != nil || passed {
		return "", ""
	}
	why = aheadOfReplacement + r.describeGroup(ctx, c, nil, n)
	return r.forgetReplacement(c, reasonNodeLost, why, false), why
}

// reconcileFullRestart takes the members through a full restart, in place of the scale and the upgrade. The revision is
// recorded before a member stops, and the template stays from then on: a restarted operator stops no member that runs
// it already, and every member that starts, also one that restarts by itself, starts on it. The StatefulSet keeps its
// replicas: members that still stop while others start cannot form a second majority. token is why the token of the spec is
// not used yet, nil when it is.
func (r *ArcadeDBClusterReconciler) reconcileFullRestart(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, token *restartNote) (
	done bool, err error,
) {
	f := c.Status.FullRestart
	target := sts.Status.UpdateRevision
	switch {
	case target == "" || sts.Status.ObservedGeneration < sts.Generation:
		r.failLate(c, f)
		r.reportRestart(c, f, fmt.Sprintf("waiting for the StatefulSet controller to observe generation %d", sts.Generation))
		return false, nil
	case target != f.Revision && !restartCarried(c, sts):
		switch {
		case tokenArgsLost(c, sts):
			r.reportTokenArgsLost(c, f, token)
		case tokenArgsChanged(c, sts, f):
			reportTokenArgsChanged(c, f, token)
		default:
			r.reportTemplateChanged(c, f, target)
		}
		return false, nil
	case f.Failed && f.Step == v1alpha1.FullRestartStopping && c.Status.ActiveRun != nil:
		// Runs may start after a failure. This one has not stopped anybody yet, and must not do so under a run.
		msg := "the full restart for " + changeName(f.Kind) + " did not stop the members in time, and goes on after " + describeRun(c.Status.ActiveRun)
		setUpgrading(c, metav1.ConditionTrue, reasonFullRestartWaitsForRun, msg)
		setScaleDegraded(c, reasonFullRestartFailed, msg)
		return false, nil
	case f.Revision == "":
		// Under way again if it had failed: the write that says so excludes a run, and only a later reconcile stops anybody.
		f.Failed = false
		f.Revision, f.Step, f.StartedAt = target, v1alpha1.FullRestartStopping, r.metaNow()
		r.reportRestart(c, f, "stopping every member to start it on revision "+target)
		return false, nil
	}
	// A template that somebody else changed with the same settings, such as with kubectl rollout restart, is no reason to
	// stop anybody again: a member on either revision started after the stop. The difference is rolled after the restart.
	revisions := []string{f.Revision, target}
	v, err := r.upgradeView(ctx, c, sts, f.Revision)
	if err != nil {
		return false, err
	}
	if f.Step == v1alpha1.FullRestartStopping {
		if f.Failed {
			// As above: the next reconcile stops the members.
			f.Failed, f.StartedAt = false, r.metaNow()
			r.reportRestart(c, f, "stopping every member to start it on revision "+f.Revision)
			return false, nil
		}
		return false, r.stopMembers(ctx, c, v, f, revisions)
	}
	// Available needs a majority that counts the member that a scale-down removes. Without it, all the others have to be back.
	settled := available(c) || c.Status.ScaleDown != nil && c.Status.Leader != ""
	for i := range v.replicas {
		if sd := c.Status.ScaleDown; sd != nil && sd.Removing == podName(c, i) {
			// It leaves next, and may be out of the Raft group already, where it never catches up.
			continue
		}
		settled = settled && v.settledOnAny(c, podName(c, i), revisions)
	}
	if settled {
		c.Status.FullRestart = nil
		completeImage(c, v.image)
		setUpgrading(c, metav1.ConditionFalse, reasonAsExpected, "full restart to revision "+f.Revision+" complete")
		r.event(c, corev1.EventTypeNormal, "FullRestartComplete", "Every member runs revision "+f.Revision)
		return true, nil
	}
	r.failLate(c, f)
	r.reportRestart(c, f, fmt.Sprintf("waiting for every member to be Ready, caught up and following the leader on revision %s", f.Revision))
	return false, nil
}

// reportTemplateChanged says that somebody else changed the template to other settings, such as with kubectl rollout undo. A
// member that starts on it does not work with the others: nothing completes and nobody is stopped. After the step timeout the
// restart has failed, and the annotation allows another one, which writes the template again.
func (r *ArcadeDBClusterReconciler) reportTemplateChanged(c *v1alpha1.ArcadeDBCluster, f *v1alpha1.FullRestartState, target string) {
	r.failLate(c, f)
	msg := "the pod template was changed to settings of TLS or token other than those of the full restart, revision " + target
	if f.Revision != "" {
		msg += " instead of " + f.Revision
	}
	reason, annotation := reasonFullRestart, security.AnnotationAllowFullRestart+": \"true\""
	if f.Failed {
		reason = reasonFullRestartFailed
		msg += ". The full restart has failed: set the annotation " + annotation + " to start another one, which writes the template again"
	} else {
		msg += fmt.Sprintf(". The full restart fails after the step timeout of %s. To start another one, which writes the template again, "+
			"set the annotation %s once it has failed: one that is set earlier is removed", stepTimeout(c), annotation)
	}
	setUpgrading(c, metav1.ConditionTrue, reason, "full restart for "+changeName(f.Kind)+": "+msg)
	setScaleDegraded(c, reasonFullRestartTemplateChanged, msg)
}

// tokenArgsChanged reports whether only the token arguments keep the template of a failed restart from being its own. The status
// has no copy of them, so they are compared with those of the spec, which may have changed since the restart wrote the
// template. Once the revision is recorded, the template is recognised by that.
func tokenArgsChanged(c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, f *v1alpha1.FullRestartState) bool {
	want, have := restartSettings(c, sts)
	if !f.Failed || f.Revision != "" || len(have.TokenArgs) == 0 || !runsTokenArgs(c) {
		return false
	}
	have.TokenArgs = want.TokenArgs
	return apiequality.Semantic.DeepEqual(want, have)
}

// reportTokenArgsChanged says how to go on after tokenArgsChanged. It names no argument, as they hold the token. note is why
// the token of the spec is not used yet: the annotation does nothing for one that cannot be used.
func reportTokenArgsChanged(c *v1alpha1.ArcadeDBCluster, f *v1alpha1.FullRestartState, note *restartNote) {
	another := "To start another full restart, with the token that the spec asks for, set the annotation " +
		security.AnnotationAllowFullRestart + ": \"true\""
	if tokenUnusable(note) {
		another = "The token that the spec asks for cannot be used, see " + v1alpha1.ConditionProgressing + " (" + note.reason +
			"), and the members keep the token arguments of the pod template: once it can, the annotation " + security.AnnotationAllowFullRestart + ": \"true\" starts another full restart with it"
	}
	remove := ""
	if c.Spec.HA.ClusterToken != nil {
		remove = "remove ha.clusterToken and "
	}
	msg := "the full restart for " + changeName(f.Kind) + " failed before it stopped a member, and the token arguments in the pod template " +
		"are not those of the spec: ha.extraArgs or the pod template may have changed since. " + another +
		". To go on with this one instead, " + remove + "make the token arguments in ha.extraArgs and in the pod template " +
		"both those that this restart was started with"
	setUpgrading(c, metav1.ConditionTrue, reasonFullRestartFailed, msg)
	setScaleDegraded(c, reasonFullRestartFailed, msg)
}

// reportTokenArgsLost says how to go on after tokenArgsLost. note is why the token of the spec is not used yet.
func (r *ArcadeDBClusterReconciler) reportTokenArgsLost(c *v1alpha1.ArcadeDBCluster, f *v1alpha1.FullRestartState, note *restartNote) {
	r.failLate(c, f)
	putBack := "put the token arguments back into ha.extraArgs"
	if c.Spec.HA.ClusterToken != nil {
		putBack += ", in place of ha.clusterToken,"
	}
	msg := "the token arguments of the full restart are neither in ha.extraArgs nor in the pod template, which stays as it is, and no member is stopped. "
	reason, annotation := reasonFullRestart, "set the annotation "+security.AnnotationAllowFullRestart+": \"true\""
	switch {
	case !f.Failed && f.Revision != "":
		// The template stays from the record of the revision on, so the operator does not write them there.
		both := "put the token arguments back into both ha.extraArgs and the pod template"
		if c.Spec.HA.ClusterToken != nil {
			both += ", and remove ha.clusterToken"
		}
		msg += "For the restart to go on, " + both + fmt.Sprintf(". It fails after the step timeout of %s, and then the annotation %s allows another one",
			stepTimeout(c), security.AnnotationAllowFullRestart)
	case !f.Failed:
		msg += "For the restart to go on, " + putBack + fmt.Sprintf(" before the step timeout of %s", stepTimeout(c))
	case tokenUnusable(note):
		reason = reasonFullRestartFailed
		msg += "The full restart has failed. To start another one, " + putBack + " or make the token that the spec asks for usable, see " +
			v1alpha1.ConditionProgressing + " (" + note.reason + "), and then " + annotation
	default:
		reason = reasonFullRestartFailed
		msg += "The full restart has failed. To start another one, with the token that the spec asks for, " + annotation
	}
	setUpgrading(c, metav1.ConditionTrue, reason, "full restart for "+changeName(f.Kind)+": "+msg)
	setScaleDegraded(c, reasonFullRestartTokenMissing, msg)
}

// failLate marks the restart as failed once its step has taken longer than the step timeout.
func (r *ArcadeDBClusterReconciler) failLate(c *v1alpha1.ArcadeDBCluster, f *v1alpha1.FullRestartState) {
	if r.now().After(f.StartedAt.Add(stepTimeout(c))) {
		f.Failed = true
	}
}

// restartCarried reports whether the template of the StatefulSet has the TLS and token settings that the status records,
// with the token arguments that go with its token.
func restartCarried(c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet) bool {
	want, have := restartSettings(c, sts)
	if runsTokenArgs(c) && len(have.TokenArgs) == 0 {
		// Somebody took them out, and the members would start on the derived token.
		return false
	}
	return apiequality.Semantic.DeepEqual(want, have)
}

// annotationKeptToken is on the StatefulSet while a full restart keeps the token arguments that its template has, because the spec
// has none any more. The value is the generation that the operator wrote them, or anything after them, with: it goes with that
// write, so none can be lost without the other, and a template that somebody else changed since has another generation.
const annotationKeptToken = "arcadedb.com/kept-token-generation"

// markKeptToken sets annotationKeptToken for the update of live to sts, and removes it once the restart does not need it.
func (r *ArcadeDBClusterReconciler) markKeptToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, live, sts *appsv1.StatefulSet, forRestart bool) error {
	f := c.Status.FullRestart
	keeps := f != nil && f.Revision == "" && runsTokenArgs(c) &&
		(forRestart && len(statusTokenArgs(c)) == 0 || !forRestart && keptToken(live))
	if !keeps {
		delete(sts.Annotations, annotationKeptToken)
		return nil
	}
	// Only the API server knows whether the update makes a new generation: the defaults it fills in are no change. The real update
	// is made from the same resourceVersion, so it gets the generation of the dry run or a conflict.
	would := sts.DeepCopy()
	if err := r.Update(ctx, would, client.DryRunAll); err != nil {
		return fmt.Errorf("find the next generation: %w", statefulSetError(c, err, live, sts))
	}
	if sts.Annotations == nil {
		sts.Annotations = map[string]string{}
	}
	sts.Annotations[annotationKeptToken] = strconv.FormatInt(would.Generation, 10)
	return nil
}

// keptToken reports whether the template is the one that a full restart wrote with the token arguments it keeps.
func keptToken(sts *appsv1.StatefulSet) bool {
	return sts.Annotations[annotationKeptToken] == strconv.FormatInt(sts.Generation, 10)
}

// restartSettings returns the settings that the template of a full restart has to have, and those that it has.
func restartSettings(c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet) (want, have resources.Settings) {
	want, have = resources.InUse(c, nil), resources.TemplateSettings(&sts.Spec.Template.Spec)
	if !want.UsesTLS() {
		want.TLSSecret = ""
	}
	want.TokenArgs = statusTokenArgs(c)
	if f := c.Status.FullRestart; f != nil && f.Revision == "" && (!f.Failed || keptToken(sts)) {
		// As reconcileSecurity renders it, or rendered it before the restart failed. Nobody has stopped yet, so every member starts
		// on this template.
		want.TokenArgs = restartTokenArgs(c, sts)
	}
	return want, have
}

// settledOnAny is settled with any of the revisions as the target.
func (v *upgradeView) settledOnAny(c *v1alpha1.ArcadeDBCluster, name string, revisions []string) bool {
	target := v.target
	defer func() { v.target = target }()
	for _, v.target = range revisions {
		if v.settled(c, name) {
			return true
		}
	}
	return false
}

// stopMembers deletes, in one go, every member that runs none of the revisions, each only if it is still the pod that was
// read.
func (r *ArcadeDBClusterReconciler) stopMembers(ctx context.Context, c *v1alpha1.ArcadeDBCluster, v *upgradeView, f *v1alpha1.FullRestartState,
	revisions []string) error {
	var stopped []string
	for _, p := range v.outdated() {
		if slices.Contains(revisions, v.revision(p)) {
			continue
		}
		deleted, err := r.deletePod(ctx, p)
		if err != nil {
			return err
		}
		if deleted {
			stopped = append(stopped, p.Name)
			actionsTotal.WithLabelValues("full_restart_pod").Inc()
		}
	}
	if len(stopped) > 0 {
		r.event(c, corev1.EventTypeNormal, "FullRestartPods", fmt.Sprintf("Deleted pods %s to start them on revision %s",
			strings.Join(stopped, ", "), f.Revision))
	}
	f.Step, f.StartedAt = v1alpha1.FullRestartStarting, r.metaNow()
	r.reportRestart(c, f, "every member was stopped and starts on revision "+f.Revision)
	return nil
}

// reportRestart sets the Upgrading condition, and Degraded once the members are not back in time.
func (r *ArcadeDBClusterReconciler) reportRestart(c *v1alpha1.ArcadeDBCluster, f *v1alpha1.FullRestartState, msg string) {
	if !f.Failed {
		setUpgrading(c, metav1.ConditionTrue, reasonFullRestart, "full restart for "+changeName(f.Kind)+": "+msg)
		return
	}
	failed := restartFailure(c, f)
	setUpgrading(c, metav1.ConditionTrue, reasonFullRestartFailed, failed)
	setScaleDegraded(c, reasonFullRestartFailed, failed)
}

// restartFailure says why the restart has failed and how it goes on. A template that somebody else changed has its own message.
func restartFailure(c *v1alpha1.ArcadeDBCluster, f *v1alpha1.FullRestartState) string {
	what := fmt.Sprintf("the members did not start on revision %s within the step timeout of %s; members that come back "+
		"later complete the full restart", f.Revision, stepTimeout(c))
	if f.Step == v1alpha1.FullRestartStopping {
		what = fmt.Sprintf("the members were not stopped within the step timeout of %s: the StatefulSet controller has not observed "+
			"the pod template of the restart; the full restart goes on once it has", stepTimeout(c))
	}
	return what + fmt.Sprintf(". Any change of the spec, with the annotation %s: \"true\" (not needed with one member), "+
		"starts another one, also when the cluster is not Available", security.AnnotationAllowFullRestart)
}
