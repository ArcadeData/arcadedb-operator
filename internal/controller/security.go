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
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/security"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial"
)

const (
	// reasonRestartRequired: a change of TLS waits for somebody to allow the restart it needs.
	reasonRestartRequired = "RestartRequired"
	// waitsForImage: an image change goes first, as its own upgrade.
	waitsForImage = "the upgrade of the image"
)

// securityOutcome is what the rest of a reconcile needs to know about TLS and the token.
type securityOutcome struct {
	// settings are those to render.
	settings resources.Settings
	// hold keeps the image of the live template: a roll that applies a change of TLS ends first.
	hold bool
	// ready is false for a new cluster that has to wait for its certificate.
	ready bool
	// expiry is when the first certificate that a member runs on expires, zero without TLS.
	expiry time.Time
	// stored is the status as it was written, nil when it was not.
	stored *v1alpha1.ArcadeDBClusterStatus
	// keepTemplate keeps the whole pod template of the live StatefulSet: a full restart has recorded its revision, or
	// failed, or its token is lost, see tokenArgsLost.
	keepTemplate bool
	// writeTemplate writes the pod template of a full restart that just started, also behind a closed gate, which then lets
	// only the settings through.
	writeTemplate bool
	// settingsOnly keeps everything of the live pod template but the settings.
	settingsOnly bool
	// dropAllowance removes the annotation that allows a full restart, once the status is stored: nothing waits for it.
	dropAllowance bool
	// restart is what a full restart that has not started waits for, nil when nothing.
	restart *restartNote
	// token is why the token of the spec is not used yet, for Progressing; nil when it is.
	token *restartNote
	// tokenLost is set when the StatefulSet that is gone is not created again: see tokenWithoutStatefulSet.
	tokenLost *restartNote
}

// securityState is what one reconcile decides on.
type securityState struct {
	live  *appsv1.StatefulSet
	pods  []corev1.Pod
	inUse resources.Settings
	src   v1alpha1.TLSSpec
	// source is the material of the source, nil when it is not good, with the reason and the message.
	source      *tlsmaterial.Material
	reason, msg string
	// copies are those in use, and known also the material of those that may come next.
	copies, known map[string]*tlsmaterial.Material
	// next is the copy the members may roll to for a renewal, see findNext.
	next string
	// note is what a full restart that has not started waits for.
	note *restartNote
	// wantSecret and wantArgs are the token the spec asks for, see wantToken.
	wantSecret string
	wantArgs   []string
	// tokenNote is why the token of the spec is not used yet.
	tokenNote *restartNote
}

// replicas is the number of members the StatefulSet has.
func (s *securityState) replicas() int32 {
	if s.live == nil {
		return 0
	}
	return replicasOf(s.live)
}

// reconcileSecurity runs between gateUpgrade and applyOwned and returns the settings to render. They are those in use, which
// the status records, until a step of the planner has its turn. Such a step is the copy of the certificate first, then one
// write of the status, and then, by the caller, the template: an operator that stops in between goes on from the status.
func (r *ArcadeDBClusterReconciler) reconcileSecurity(ctx context.Context, c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet, gate upgradeGate) (
	securityOutcome, error,
) {
	tokenArgs := resources.InUse(c, live).TokenArgs
	var stored *v1alpha1.ArcadeDBClusterStatus
	if live == nil && runsTokenArgs(c) {
		args, lost, err := r.tokenWithoutStatefulSet(ctx, c)
		if err != nil || lost != nil {
			return securityOutcome{tokenLost: lost}, err
		}
		if !runsTokenArgs(c) {
			stored = c.Status.DeepCopy()
		}
		tokenArgs = args
	} else if live == nil && c.Status.ClusterToken != nil && c.Status.FullRestart != nil {
		// The restart is to a token that is none of ha.extraArgs. Arguments there have come later, and wait for the annotation.
		tokenArgs = nil
	} else if live == nil && c.Status.ClusterToken != nil && len(c.Status.Members) > 0 {
		// Token arguments of the spec are a change that waits for the annotation, also when somebody deleted the StatefulSet.
		pods, err := r.memberPods(ctx, c)
		if err != nil {
			return securityOutcome{}, err
		}
		pods = withoutLeftBehind(pods, createdReplicas(c, pods))
		tokenArgs = podTokenArgs(pods, false, resources.TokenArgs(c.Spec.HA.ExtraArgs))
	}
	out, err := r.decideSecurity(ctx, c, live, tokenArgs, gate)
	if out.stored == nil {
		out.stored = stored
	}
	switch f := c.Status.FullRestart; {
	case f == nil || live == nil:
	case f.Revision != "" || f.Failed:
		// Every member starts on the revision of the restart, also one that restarts by itself.
		out.keepTemplate = true
	case tokenArgsLost(c, live):
		// Better the template of before than one without a token.
		out.keepTemplate = true
	default:
		// The live template may not have the token arguments of the restart yet, if the operator stopped after its start.
		out.settings.TokenArgs = restartTokenArgs(c, live)
		out.writeTemplate = true
	}
	return out, err
}

func (r *ArcadeDBClusterReconciler) decideSecurity(ctx context.Context, c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet, tokenArgs []string, gate upgradeGate) (
	securityOutcome, error,
) {
	s := &securityState{live: live, known: map[string]*tlsmaterial.Material{}}
	var err error
	if c.Spec.TLS != nil || c.Status.TLS != nil {
		if s.pods, err = r.memberPods(ctx, c); err != nil {
			return securityOutcome{}, err
		}
		dropUnusedTLS(c, s)
	}
	s.inUse = resources.InUse(c, live)
	s.inUse.TokenArgs = tokenArgs
	isNew := live == nil && len(c.Status.Members) == 0
	if c.Spec.TLS == nil && (c.Status.TLS == nil || isNew) {
		return r.withoutTLS(ctx, c, s, gate)
	}

	if err := r.readSource(ctx, c, s); err != nil {
		return securityOutcome{}, err
	}
	if isNew {
		return r.startWithTLS(ctx, c, s)
	}
	if s.copies, err = r.copiesInUse(ctx, c, s.pods, s.source); err != nil {
		return securityOutcome{}, err
	}
	s.next = s.findNext(c, r.now())
	recordSource(c, s)

	if restartRuns(c) {
		// The members are on their way to the settings in use. Nothing else starts before they are back.
		r.reportTLS(c, s, security.Step{}, "")
		return securityOutcome{settings: s.inUse, ready: true, expiry: s.expiry(c), dropAllowance: allowanceSet(c)}, nil
	}

	if err := r.wantToken(ctx, c, s); err != nil {
		return securityOutcome{}, err
	}
	in := r.planInput(c, s)
	step, moves, err := r.afterFailedRestart(ctx, c, s, security.Plan(in), in.Allowed || in.Members == 1)
	if err != nil {
		return securityOutcome{}, err
	}
	out := securityOutcome{settings: s.inUse, ready: true}
	waits := ""
	switch step.Mode {
	case security.FullRestart:
		started, err := r.fullRestart(ctx, c, s, gate, step, in)
		if isCopyError(err) {
			r.setTLSReady(c, reasonCertificateInvalid, err.Error())
			break
		}
		if err != nil {
			return securityOutcome{}, err
		}
		if started {
			out.settings, out.stored = resources.InUse(c, live), c.Status.DeepCopy()
		}
	case security.Roll:
		allowed := false
		if waits, allowed, err = r.stepWaits(ctx, c, s, gate, step); err != nil {
			return securityOutcome{}, err
		}
		switch {
		case !allowed:
			r.setTLSReady(c, reasonRestartRequired, waits)
		case waits == "":
			in.InUse, in.RollCopy, in.NewCA = step.Settings, step.Settings.TLSSecret, false
			if err := r.startRoll(ctx, c, s, step, tlsStep(in, security.Plan(in))); err != nil {
				if isCopyError(err) {
					r.setTLSReady(c, reasonCertificateInvalid, err.Error())
					break
				}
				return securityOutcome{}, err
			}
			out.settings, out.stored = resources.InUse(c, live), c.Status.DeepCopy()
			out.settings.TokenArgs = s.inUse.TokenArgs
		default:
			r.reportTLS(c, s, step, waits)
		}
	default:
		step = notedBlocked(s, step)
		noteTokenStep(s, in, step)
		r.reportTLS(c, s, tlsStep(in, step), "")
	}
	out.hold, out.expiry, out.restart, out.token = holdsImage(c, live), s.expiry(c), s.note, s.tokenNote
	out.dropAllowance = allowanceSet(c) && !r.allowanceWaited(c, s, in, moves)
	return out, nil
}

// recordSource notes the source of the spec when it has the certificate in use. Nothing rests on it before tls is removed.
func recordSource(c *v1alpha1.ArcadeDBCluster, s *securityState) {
	if c.Spec.TLS != nil && s.next != "" && c.Status.TLS != nil && c.Status.TLS.SecretName == s.next {
		c.Status.TLS.Source = *c.Spec.TLS.DeepCopy()
	}
}

// withoutTLS is a cluster that neither has TLS nor wants it. Only one that never started can still have it in the status.
func (r *ArcadeDBClusterReconciler) withoutTLS(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, gate upgradeGate) (securityOutcome, error) {
	out := securityOutcome{settings: s.inUse, hold: holdsImage(c, s.live), ready: true}
	meta.RemoveStatusCondition(&c.Status.Conditions, v1alpha1.ConditionTLSReady)
	if c.Status.TLS == nil {
		// A change of the token, or one of the template after a failed full restart, such as one that turned TLS off.
		started, in, moves, err := r.planWithoutTLS(ctx, c, s, gate)
		if err != nil {
			return out, err
		}
		if started {
			out.stored = c.Status.DeepCopy()
		}
		out.settings, out.restart, out.token = s.inUse, s.note, s.tokenNote
		out.dropAllowance = allowanceSet(c) && !r.allowanceWaited(c, s, in, moves)
		return out, nil
	}
	out.dropAllowance = allowanceSet(c)
	retire(c, c.Status.TLS.SecretName, "")
	c.Status.TLS = nil
	if err := r.storeSecurity(ctx, c); err != nil {
		return out, err
	}
	out.stored = c.Status.DeepCopy()
	out.settings.TLSSecret, out.settings.HTTPS, out.settings.Replication = "", false, false
	return out, nil
}

// startWithTLS gives a new cluster everything from its first template. Nothing runs yet, so nothing has to roll.
func (r *ArcadeDBClusterReconciler) startWithTLS(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState) (securityOutcome, error) {
	if s.source == nil {
		r.setTLSReady(c, s.reason, s.msg+"; the members start once the certificate is good")
		return securityOutcome{}, nil
	}
	if err := r.ensureCopy(ctx, c, s.source); err != nil {
		if isCopyError(err) {
			r.setTLSReady(c, reasonCertificateInvalid, err.Error())
			return securityOutcome{}, nil
		}
		return securityOutcome{}, err
	}
	name, before, old := resources.TLSCopyName(c, s.source), c.Status.TLS, ""
	if before != nil {
		old = before.SecretName
	}
	c.Status.TLS = &v1alpha1.TLSStatus{Source: *c.Spec.TLS.DeepCopy(), SecretName: name, NotAfter: notAfter(s.source),
		HTTPS: true, Replication: replicationWanted(c)}
	retire(c, old, name)
	r.reportTLS(c, s, security.Step{}, "")
	out := securityOutcome{settings: resources.InUse(c, nil), ready: true, expiry: c.Status.TLS.NotAfter.Time}
	if !apiequality.Semantic.DeepEqual(before, c.Status.TLS) {
		if err := r.storeSecurity(ctx, c); err != nil {
			return securityOutcome{}, err
		}
		out.stored = c.Status.DeepCopy()
		r.warnAboutServiceName(c, s.source)
	}
	return out, nil
}

// readSource reads the material of the spec or, after tls was removed from it, of the source in the status: the members
// keep their certificate until they can do without.
func (r *ArcadeDBClusterReconciler) readSource(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState) (err error) {
	if c.Spec.TLS != nil {
		s.src = *c.Spec.TLS
	} else {
		s.src = c.Status.TLS.Source
		// Only what runs counts now.
		s.src.Replication = &c.Status.TLS.Replication
	}
	// A scale-up that the certificate does not cover waits by itself.
	members := s.replicas()
	if s.live == nil {
		members = c.Spec.Replicas
	}
	s.source, s.reason, s.msg, err = r.source(ctx, c, s.src, members)
	return err
}

// planInput compares what runs with what is wanted.
func (r *ArcadeDBClusterReconciler) planInput(c *v1alpha1.ArcadeDBCluster, s *securityState) security.Input {
	want := s.withToken(s.inUse)
	switch {
	case c.Spec.TLS == nil:
		// Turning it off needs no certificate.
		want.TLSSecret, want.HTTPS, want.Replication = "", false, false
	case s.source != nil:
		want.TLSSecret, want.HTTPS, want.Replication = resources.TLSCopyName(c, s.source), true, replicationWanted(c)
		s.known[want.TLSSecret] = s.source
		if m := s.copies[s.inUse.TLSSecret]; m != nil && !s.inUse.UsesTLS() && m.Check(r.requirements(c, s.replicas(), false)) == nil {
			// HTTPS was being turned off. The members that still have it verify the others with this copy.
			want.TLSSecret = s.inUse.TLSSecret
			s.known[want.TLSSecret] = m
		}
	}
	in := security.Input{
		InUse: s.inUse, Want: want, RollCopy: s.inUse.TLSSecret,
		Expired:   r.expiredInUse(c, s),
		Members:   max(c.Spec.Replicas, int32(len(s.pods)), s.replicas()),
		Allowed:   c.Annotations[security.AnnotationAllowFullRestart] == annotationOn,
		Available: available(c),
		Failed:    c.Status.FullRestart != nil && c.Status.FullRestart.Failed,
	}
	// HTTPS that is to go off needs no new certificate first, and a paused HTTPSOn could not be undone after a renewal.
	// With encrypted replication it waits for a full restart, and until then the certificate must not expire.
	goesOff := c.Spec.TLS == nil && !s.inUse.Replication
	if s.next != "" && s.inUse.UsesTLS() && !goesOff {
		in.RollCopy = s.next
	}
	in.NewCA = s.source != nil && in.RollCopy != resources.TLSCopyName(c, s.source)
	return in
}

// expiredInUse reports whether a member runs on an expired certificate and only a full restart helps. The operator cannot
// verify that member any more, so a roll gets no further, but one that still does is not to be interrupted.
func (r *ArcadeDBClusterReconciler) expiredInUse(c *v1alpha1.ArcadeDBCluster, s *securityState) bool {
	if s.source == nil && c.Spec.TLS != nil {
		// There is nothing to start the members with.
		return false
	}
	// That of the status can be the next one already, which not every member has.
	expiry := s.expiry(c)
	return !expiry.IsZero() && r.now().After(expiry) && !r.rollGoesOn(c)
}

// rollGoesOn reports whether a rolling restart is under way and not stuck. With pauseOnFailure false a step that times out
// without a pod leaves no trace, so a cluster that is not Available for the time of a step counts as stuck as well.
func (r *ArcadeDBClusterReconciler) rollGoesOn(c *v1alpha1.ArcadeDBCluster) bool {
	u := c.Status.Upgrade
	if u == nil && c.Status.SecurityRoll == nil {
		return false
	}
	if paused(c) || (u != nil && len(u.TimedOut) > 0) {
		return false
	}
	up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionAvailable)
	return up == nil || up.Status == metav1.ConditionTrue || r.now().Before(up.LastTransitionTime.Add(stepTimeout(c)))
}

// findNext returns the copy the members may roll to for a renewal. It is "" when there is none that works with every
// member: the copies that pods mount can differ while a roll is paused, and the second roll of a new CA must not start
// before every member has had the first one.
func (s *securityState) findNext(c *v1alpha1.ArcadeDBCluster, now time.Time) string {
	if s.source == nil {
		return ""
	}
	next := ""
	for name, m := range s.copies {
		if m == nil {
			return ""
		}
		to, done := tlsmaterial.Next(m, s.source, now)
		if !done {
			name = resources.TLSCopyName(c, to)
			if to.Check(tlsmaterial.Requirements{Now: now, Replication: s.inUse.Replication}) != nil {
				// The source may be good only for what is wanted, such as no encrypted replication.
				return ""
			}
			s.known[name] = to
		}
		if next != "" && next != name {
			return ""
		}
		next = name
	}
	return next
}

// stepWaits returns what a roll has to wait for, "" when it may start. allowed is false when it is for somebody to allow it.
func (r *ArcadeDBClusterReconciler) stepWaits(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, gate upgradeGate, step security.Step) (
	waits string, allowed bool, err error,
) {
	halted := c.Status.Upgrade != nil && paused(c)
	roll := c.Status.SecurityRoll
	switch {
	case restartHeld(c):
		return waitsForNodeReplacement, true, nil
	case gate.closed():
		return waitsForImage, true, nil
	case c.Status.FullRestart != nil:
		return "the full restart", true, nil
	case c.Status.ScaleDown != nil, c.Status.Upgrade == nil && scaleDownAccepted(c, s.replicas()):
		// Also one that is not recorded yet. During an upgrade it would itself wait for the upgrade.
		return waitsForScaleDown, true, nil
	case c.Status.ActiveRun != nil:
		// The URLs of the members must not change under a Job.
		return describeRun(c.Status.ActiveRun), true, nil
	case s.live == nil:
		return "the StatefulSet, which is missing", true, nil
	case roll != nil && (!halted || !mayReplace(roll.Kind, step.Kind)):
		return "the rolling restart for " + changeName(roll.Kind), true, nil
	case imagePending(c, s):
		return waitsForImage, true, nil
	case c.Status.Upgrade != nil && !halted:
		return "the rolling restart that is in progress", true, nil
	case s.replicas() != 2:
		return "", true, nil
	case !certificateStep(step.Kind):
		if c.Annotations[AnnotationAllowDisruptiveUpgrade] != annotationOn {
			// Left to the upgrade, a pod that restarts by itself would come back with HTTPS and not reach the other one.
			return changeName(step.Kind) + " restarts every member: " + needsThreeMembersMsg, false, nil
		}
		return "", true, nil
	}
	// Two members restart for a certificate without being asked. Nothing else may come along.
	current, err := r.runsCurrentTemplate(ctx, c, s)
	if err != nil || current {
		return "", true, err
	}
	return "another change of the pod template, which has not reached every member", true, nil
}

func certificateStep(kind string) bool {
	return kind == security.KindRenewal || kind == security.KindNewCA
}

// mayReplace reports whether a paused roll may give way to another one: a certificate to a newer one, and HTTPS on to off or
// back, which is how a user undoes it. A certificate never replaces a change of HTTPS, whose order of restarts would be lost.
func mayReplace(old, next string) bool { return certificateStep(old) == certificateStep(next) }

// imagePending reports whether the members do not all run the image of the spec. A change of it goes first, on its own.
func imagePending(c *v1alpha1.ArcadeDBCluster, s *securityState) bool {
	image := templateImage(s.live)
	if image != c.EffectiveImage() || image != c.Status.LastCompletedImage {
		return true
	}
	// An upgrade that was taken back half way. The pods are compared with each other, not with the template: an admission
	// webhook may rewrite the image of every pod.
	images := map[string]bool{}
	for i := range s.pods {
		for _, ct := range s.pods[i].Spec.Containers {
			if ct.Name == resources.ContainerName {
				images[ct.Image] = true
			}
		}
	}
	return len(images) > 1
}

// holdsImage reports whether the template keeps its image because a roll for a change of TLS is under way. Once a step of it
// has timed out the image may be what repairs it.
func holdsImage(c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet) bool {
	if c.Status.SecurityRoll == nil || live == nil || templateImage(live) == c.EffectiveImage() {
		return false
	}
	u := c.Status.Upgrade
	return u == nil || (!paused(c) && len(u.TimedOut) == 0)
}

// reportHeldImage adds to the Upgrading condition that the image of the spec has to wait, while it is held.
func reportHeldImage(c *v1alpha1.ArcadeDBCluster, held bool) {
	if !held {
		return
	}
	up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
	note := fmt.Sprintf("; the upgrade to %s waits for the change of TLS", c.EffectiveImage())
	if up != nil && !strings.HasSuffix(up.Message, note) {
		setUpgrading(c, up.Status, up.Reason, up.Message+note)
	}
}

// runsCurrentTemplate reports whether every member runs the template that the spec gives with the settings in use.
func (r *ArcadeDBClusterReconciler) runsCurrentTemplate(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState) (bool, error) {
	if s.live.Status.ObservedGeneration < s.live.Generation || len(s.pods) < int(s.replicas()) {
		return false, nil
	}
	for i := range s.pods {
		if s.pods[i].Labels[appsv1.ControllerRevisionHashLabelKey] != s.live.Status.UpdateRevision {
			return false, nil
		}
	}
	moves, err := r.templateMoves(ctx, c, s)
	return !moves, err
}

// templateMoves reports whether the spec, with the settings in use, gives another pod template than the live one. Only the
// API server knows its defaults, so it is asked what an update would change.
func (r *ArcadeDBClusterReconciler) templateMoves(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState) (bool, error) {
	would := s.live.DeepCopy()
	would.Spec.Template = resources.StatefulSet(c, s.inUse).Spec.Template
	if err := r.Update(ctx, would, client.DryRunAll); err != nil {
		return false, fmt.Errorf("compare the pod template: %w", statefulSetError(c, err, s.live, would))
	}
	return !apiequality.Semantic.DeepEqual(would.Spec.Template, s.live.Spec.Template), nil
}

// statefulSetError is the error of a write of the StatefulSet as it may be logged. The API server can quote the container
// arguments, so it is a summary when the spec has extraArgs, or when one of the StatefulSets still has a token of them.
func statefulSetError(c *v1alpha1.ArcadeDBCluster, err error, written ...*appsv1.StatefulSet) error {
	if len(c.Spec.HA.ExtraArgs) > 0 || slices.ContainsFunc(written, func(sts *appsv1.StatefulSet) bool {
		return len(resources.TemplateSettings(&sts.Spec.Template.Spec).TokenArgs) > 0
	}) {
		return apiErrorSummary(err)
	}
	return err
}

// apiErrorSummary keeps the reason and the code of an error of the API server, and the types of its causes, such as that of
// a namespace that is terminating. It drops the messages and the other details: they can quote the container arguments, and
// with them a token of extraArgs.
func apiErrorSummary(err error) error {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return err
	}
	st := status.Status()
	summary := metav1.Status{
		Status: st.Status, Code: st.Code, Reason: st.Reason,
		Message: fmt.Sprintf("the API server answered %s (%d)", st.Reason, st.Code),
	}
	if st.Details != nil && len(st.Details.Causes) > 0 {
		summary.Details = &metav1.StatusDetails{}
		for _, cause := range st.Details.Causes {
			summary.Details.Causes = append(summary.Details.Causes, metav1.StatusCause{Type: cause.Type})
		}
	}
	return &apierrors.StatusError{ErrStatus: summary}
}

// startRoll writes the copy, and then the settings of the step with the roll in one write of the status. rest is what is
// left to do after it.
func (r *ArcadeDBClusterReconciler) startRoll(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, step, rest security.Step) error {
	to, err := r.recordSettings(ctx, c, s, step.Settings)
	if err != nil {
		return err
	}
	// The revision is that of the template that follows.
	c.Status.SecurityRoll = &v1alpha1.SecurityRoll{Kind: step.Kind}
	r.reportTLS(c, s, rest, "")
	if err := r.storeSecurity(ctx, c); err != nil {
		return err
	}
	r.event(c, corev1.EventTypeNormal, "SecurityRollStarted", "Started a rolling restart for "+changeName(step.Kind))
	if to != nil && to == s.source {
		r.warnAboutServiceName(c, to)
	}
	return nil
}

// recordSettings writes the copy the settings name and puts them into the status, which the caller stores. to is the
// material of the copy, nil without one.
func (r *ArcadeDBClusterReconciler) recordSettings(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, settings resources.Settings) (
	to *tlsmaterial.Material, err error,
) {
	st := c.Status.TLS.DeepCopy()
	if st == nil {
		st = &v1alpha1.TLSStatus{}
	}
	old := st.SecretName
	if settings.TLSSecret != "" {
		to = s.known[settings.TLSSecret]
		kept := to == nil && settings.TLSSecret == old
		if kept {
			// The copy in use passed the checks when it was recorded. A full restart keeps it while the source is not good.
			to = s.copies[old]
		}
		if to == nil {
			return nil, fmt.Errorf("the certificate copy %q is not known", settings.TLSSecret)
		}
		if err := r.ensureCopy(ctx, c, to); err != nil {
			return nil, err
		}
		st.SecretName, st.NotAfter = settings.TLSSecret, notAfter(to)
		if c.Spec.TLS != nil && !kept {
			// A copy that is kept did not come from the source of the spec: it can only be renewed from its own.
			st.Source = *c.Spec.TLS.DeepCopy()
		}
	}
	// With HTTPS off the copy stays in the status: it verifies the members that still have it on.
	st.HTTPS, st.Replication = settings.HTTPS, settings.Replication
	retire(c, old, st.SecretName)
	c.Status.TLS = st
	// The token is recordToken's.
	s.inUse.TLSSecret, s.inUse.HTTPS, s.inUse.Replication = settings.TLSSecret, settings.HTTPS, settings.Replication
	return to, nil
}

// storeSecurity writes the status. A conflict reaches the caller as one.
func (r *ArcadeDBClusterReconciler) storeSecurity(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	if err := r.writeStatus(ctx, c); err != nil {
		return fmt.Errorf("record the change of TLS: %w", err)
	}
	return nil
}

// dropUnusedTLS ends TLS in the status once it is off and neither a pod nor the template has anything of it.
func dropUnusedTLS(c *v1alpha1.ArcadeDBCluster, s *securityState) {
	t := c.Status.TLS
	if t == nil || t.HTTPS || t.Replication {
		return
	}
	if s.live != nil && (s.live.Status.ObservedGeneration < s.live.Generation || resources.TLSSecretOf(&s.live.Spec.Template.Spec) != "") {
		return
	}
	if slices.ContainsFunc(s.pods, func(p corev1.Pod) bool { return resources.TLSSecretOf(&p.Spec) != "" || resources.ServesHTTPS(&p) }) {
		return
	}
	retire(c, t.SecretName, "")
	c.Status.TLS = nil
}

// expiry is when the first certificate that the status names or a pod mounts expires.
func (s *securityState) expiry(c *v1alpha1.ArcadeDBCluster) time.Time {
	var first time.Time
	if c.Status.TLS != nil && s.inUse.UsesTLS() {
		first = c.Status.TLS.NotAfter.Time
	}
	for i := range s.pods {
		if m := s.copies[resources.TLSSecretOf(&s.pods[i].Spec)]; m != nil && (first.IsZero() || m.Chain[0].NotAfter.Before(first)) {
			first = m.Chain[0].NotAfter
		}
	}
	return first
}

// reportTLS sets TLSReady from the source and the next step, which waits for something when waits is not empty.
func (r *ArcadeDBClusterReconciler) reportTLS(c *v1alpha1.ArcadeDBCluster, s *securityState, step security.Step, waits string) {
	switch {
	case s.source == nil && c.Spec.TLS != nil:
		msg := s.msg
		if s.inUse.UsesTLS() {
			msg += "; the members keep the certificate they have"
		}
		r.setTLSReady(c, s.reason, msg)
	case step.Mode == security.Blocked, step.Mode == security.FullRestart:
		msg := step.Message
		if msg == "" {
			msg = "a full restart is needed for " + changeName(step.Kind)
		}
		if s.source == nil && s.inUse.UsesTLS() {
			msg += ". Until then the certificate cannot be renewed: " + s.msg
		}
		r.setTLSReady(c, reasonRestartRequired, msg)
	case waits != "":
		r.setTLSReady(c, reasonAsExpected, changeName(step.Kind)+" waits for "+waits)
	case restartRuns(c):
		r.setTLSReady(c, reasonAsExpected, "a full restart is under way for "+changeName(c.Status.FullRestart.Kind))
	case c.Status.SecurityRoll != nil:
		r.setTLSReady(c, reasonAsExpected, "a rolling restart is under way for "+changeName(c.Status.SecurityRoll.Kind))
	default:
		r.setTLSReady(c, reasonAsExpected, "the certificate is good and in use")
	}
}

// setTLSReady sets the condition, which is True only for AsExpected, with an Event for every new problem.
func (r *ArcadeDBClusterReconciler) setTLSReady(c *v1alpha1.ArcadeDBCluster, reason, msg string) {
	status, prev := metav1.ConditionFalse, meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionTLSReady)
	if reason == reasonAsExpected {
		status = metav1.ConditionTrue
	} else if prev == nil || prev.Reason != reason {
		r.event(c, corev1.EventTypeWarning, reason, bounded(msg, maxEventMessage))
	}
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionTLSReady, Status: status, Reason: reason, Message: bounded(msg, maxConditionMessage), ObservedGeneration: c.Generation,
	})
}

func (r *ArcadeDBClusterReconciler) warnAboutServiceName(c *v1alpha1.ArcadeDBCluster, m *tlsmaterial.Material) {
	if names := missingServiceNames(c, m); len(names) > 0 {
		r.event(c, corev1.EventTypeWarning, "ServiceNameNotCovered", "The certificate does not cover "+strings.Join(names, ", ")+
			": clients that verify it cannot use the Service by that name")
	}
}

// memberPods lists the pods of the cluster by their names, uncached. One above the replica count is also a member.
func (r *ArcadeDBClusterReconciler) memberPods(ctx context.Context, c *v1alpha1.ArcadeDBCluster) ([]corev1.Pod, error) {
	list := &corev1.PodList{}
	if err := r.reader().List(ctx, list, client.InNamespace(c.Namespace), client.MatchingLabels(resources.SelectorLabels(c))); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	return slices.DeleteFunc(list.Items, func(p corev1.Pod) bool {
		o := ordinalOf(p.Name)
		return o < 0 || p.Name != podName(c, o)
	}), nil
}

// liveStatefulSet reads the StatefulSet uncached, nil when there is none.
func (r *ArcadeDBClusterReconciler) liveStatefulSet(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{}
	err := r.reader().Get(ctx, client.ObjectKeyFromObject(c), sts)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get StatefulSet: %w", err)
	}
	return sts, nil
}

func replicationWanted(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Spec.TLS.Replication == nil || *c.Spec.TLS.Replication
}

func notAfter(m *tlsmaterial.Material) metav1.Time { return metav1.NewTime(m.Chain[0].NotAfter) }

// changeName says a kind of change in words.
func changeName(kind string) string {
	switch kind {
	case security.KindRenewal:
		return "the renewal of the certificate"
	case security.KindNewCA:
		return "the move to a new CA"
	case security.KindHTTPSOn:
		return "turning HTTPS on"
	case security.KindHTTPSOff:
		return "turning HTTPS off"
	case security.KindReplication:
		return "a change of the encryption of the replication"
	case security.KindExpired:
		return "replacing the expired certificate"
	case security.KindToken:
		return "changing the cluster token"
	case kindTemplate:
		return "a change of the pod template"
	}
	return "a change of TLS or the token"
}
