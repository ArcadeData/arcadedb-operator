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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/security"
	"github.com/ArcadeData/arcadedb-operator/internal/status"
)

const (
	// Why the token of the spec cannot be used: reasons of Progressing.
	reasonTokenSecretMissing  = "TokenSecretMissing"
	reasonTokenInvalid        = "TokenInvalid"
	reasonTokenSecretConflict = "TokenSecretConflict"

	// reasonClusterTokenMissing is a reason of Degraded: see tokenWithoutStatefulSet.
	reasonClusterTokenMissing = "ClusterTokenMissing"

	// minTokenLength is the shortest token accepted, after trimming as the server does.
	minTokenLength = 32
	// tokenBytes are the random bytes of a generated token, which is twice as long in hex.
	tokenBytes = 32

	keepsToken = "; the members keep the token they have"
)

// tokenReasons are the Progressing reasons of the token. The scale leaves them alone, and the token clears them.
var tokenReasons = map[string]bool{
	reasonTokenSecretMissing: true, reasonTokenInvalid: true, reasonTokenSecretConflict: true, reasonRestartRequired: true,
	reasonFullRestartWaits: true,
}

// tokenUnusable reports whether the note says that the token of the spec cannot be used, and not that it waits for a restart.
func tokenUnusable(note *restartNote) bool {
	if note == nil {
		return false
	}
	switch note.reason {
	case reasonTokenSecretMissing, reasonTokenInvalid, reasonTokenSecretConflict:
		return true
	}
	return false
}

// freshToken reports whether the cluster has never been given a token: no initial peers either. One with initial peers and
// without a token is from before the operator gave clusters a token of their own, and keeps the derived one.
func freshToken(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Status.ClusterToken == nil && c.Status.InitialPeers == 0
}

// token returns the token the spec asks for, as the status records it. reason and msg say why it cannot be used, and then
// st is empty. A token that no copy holds yet gets a new copy, written only when fresh is true: until then st names the copy
// that would be written. Its suffix comes from the uid and the resourceVersion of the cluster, so the status write that
// records it succeeds once, and a reconcile that stopped before it writes the same copy again.
func (r *ArcadeDBClusterReconciler) token(ctx context.Context, c *v1alpha1.ArcadeDBCluster, fresh bool) (
	st v1alpha1.ClusterTokenStatus, reason, msg string, err error,
) {
	inUse, spec := c.Status.ClusterToken, c.Spec.HA.ClusterToken
	value := ""
	switch {
	case spec != nil && spec.SecretName != "":
		if value, reason, msg, err = r.userToken(ctx, c, spec.SecretName); reason != "" || err != nil {
			return st, reason, msg, err
		}
		return r.tokenCopy(ctx, c, v1alpha1.TokenSecret, value, fresh)
	case spec == nil && len(resources.TokenArgs(c.Spec.HA.ExtraArgs)) > 0:
		return v1alpha1.ClusterTokenStatus{Source: v1alpha1.TokenExtraArgs}, "", "", nil
	case spec == nil && !freshToken(c):
		if undo, ok := undoneToken(c); ok {
			return undo, "", "", nil
		}
		if inUse == nil || inUse.Source != v1alpha1.TokenGenerated {
			// Once the cluster runs on an explicit token, going back to the derived one has no use.
			if inUse != nil && inUse.Source == v1alpha1.TokenSecret {
				return *inUse, "", "", nil
			}
			return v1alpha1.ClusterTokenStatus{Source: v1alpha1.TokenDerived}, "", "", nil
		}
	}
	if value, reason, msg, err = r.generatedToken(ctx, c); reason != "" || err != nil {
		return st, reason, msg, err
	}
	return r.tokenCopy(ctx, c, v1alpha1.TokenGenerated, value, fresh)
}

// undoneToken is the token to go back to after a failed full restart, when the spec no longer asks for one.
func undoneToken(c *v1alpha1.ArcadeDBCluster) (v1alpha1.ClusterTokenStatus, bool) {
	f := c.Status.FullRestart
	if f == nil || !f.Failed {
		return v1alpha1.ClusterTokenStatus{}, false
	}
	if p := f.PreviousToken; p != nil && p.Source != v1alpha1.TokenExtraArgs {
		return *p, true
	}
	// The arguments are those of the spec, which has none any more.
	return v1alpha1.ClusterTokenStatus{Source: v1alpha1.TokenDerived}, true
}

// userToken reads the token of the Secret the spec names.
func (r *ArcadeDBClusterReconciler) userToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, name string) (value, reason, msg string, err error) {
	secret := &corev1.Secret{}
	err = r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, secret)
	switch {
	case apierrors.IsNotFound(err):
		return "", reasonTokenSecretMissing, fmt.Sprintf("the Secret %q of the cluster token does not exist", name), nil
	case err != nil:
		return "", "", "", fmt.Errorf("read the Secret %q of the cluster token: %w", name, err)
	}
	data, ok := secret.Data[resources.ClusterTokenKey]
	if !ok {
		return "", reasonTokenSecretMissing, fmt.Sprintf("the Secret %q of the cluster token has no key %q", name, resources.ClusterTokenKey), nil
	}
	return checkedToken(name, data)
}

// checkedToken trims the token as the server does, and refuses one that is too short.
func checkedToken(name string, data []byte) (value, reason, msg string, err error) {
	value = strings.TrimSpace(string(data))
	if len(value) < minTokenLength {
		return "", reasonTokenInvalid, fmt.Sprintf("the cluster token in Secret %q is shorter than %d characters", name, minTokenLength), nil
	}
	return value, "", "", nil
}

// generatedToken reads the generated token, and generates it when it is missing. A Secret deleted by somebody gets the
// token of the copy the members run on back, so that nothing has to restart.
func (r *ArcadeDBClusterReconciler) generatedToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (value, reason, msg string, err error) {
	name := resources.GeneratedTokenName(c)
	secret := &corev1.Secret{}
	err = r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, secret)
	switch {
	case err == nil && !metav1.IsControlledBy(secret, c):
		return "", reasonTokenSecretConflict, fmt.Sprintf("Secret %q exists and does not belong to this cluster; it has the name of the "+
			"token the operator generates: delete it, or name it in ha.clusterToken.secretName", name), nil
	case err == nil:
		return checkedToken(name, secret.Data[resources.ClusterTokenKey])
	case !apierrors.IsNotFound(err):
		return "", "", "", fmt.Errorf("read the Secret %q of the cluster token: %w", name, err)
	}
	if in := c.Status.ClusterToken; in != nil && in.Source == v1alpha1.TokenGenerated {
		value, _ = r.copiedToken(ctx, c, in.SecretName)
	}
	if value == "" {
		random := make([]byte, tokenBytes)
		if _, err := rand.Read(random); err != nil {
			return "", "", "", fmt.Errorf("generate the cluster token: %w", err)
		}
		value = hex.EncodeToString(random)
	}
	secret = resources.GeneratedToken(c, value)
	if err := controllerutil.SetControllerReference(c, secret, r.Scheme); err != nil {
		return "", "", "", err
	}
	if err := r.Create(ctx, secret); err != nil {
		return "", "", "", fmt.Errorf("create the Secret %q of the cluster token: %w", name, err)
	}
	return value, "", "", nil
}

// tokenCopy returns the copy that holds the token: the one in use, the one of before a full restart, or a new one.
func (r *ArcadeDBClusterReconciler) tokenCopy(ctx context.Context, c *v1alpha1.ArcadeDBCluster, source, value string, fresh bool) (
	st v1alpha1.ClusterTokenStatus, reason, msg string, err error,
) {
	known := []*v1alpha1.ClusterTokenStatus{c.Status.ClusterToken}
	if f := c.Status.FullRestart; f != nil {
		known = append(known, f.PreviousToken)
	}
	for _, k := range known {
		if k == nil || k.SecretName == "" {
			continue
		}
		if have, err := r.copiedToken(ctx, c, k.SecretName); err != nil || have == value {
			return v1alpha1.ClusterTokenStatus{Source: source, SecretName: k.SecretName}, "", "", err
		}
	}
	sum := sha256.Sum256([]byte(string(c.UID) + "/" + c.ResourceVersion))
	cp := resources.TokenCopy(c, value, hex.EncodeToString(sum[:])[:nameHashLength])
	st = v1alpha1.ClusterTokenStatus{Source: source, SecretName: cp.Name}
	if !fresh {
		return st, "", "", nil
	}
	have, err := r.copiedToken(ctx, c, cp.Name)
	switch {
	case err != nil:
		return st, "", "", err
	case have == value:
		// Written by a reconcile that stopped before the status.
		return st, "", "", nil
	case have != "":
		return v1alpha1.ClusterTokenStatus{}, reasonTokenSecretConflict, fmt.Sprintf("Secret %q exists and is not the copy of this "+
			"cluster token: delete it", cp.Name), nil
	}
	if err := controllerutil.SetControllerReference(c, cp, r.Scheme); err != nil {
		return st, "", "", err
	}
	if err := r.Create(ctx, cp); err != nil {
		return st, "", "", fmt.Errorf("create the copy %q of the cluster token: %w", cp.Name, err)
	}
	return st, "", "", nil
}

// copiedToken is the token of a copy, "" when it is missing or not one of the cluster's.
func (r *ArcadeDBClusterReconciler) copiedToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, name string) (string, error) {
	secret := &corev1.Secret{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, secret)
	switch {
	case apierrors.IsNotFound(err):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("read the copy %q of the cluster token: %w", name, err)
	case !metav1.IsControlledBy(secret, c):
		return "", nil
	}
	return strings.TrimSpace(string(secret.Data[resources.ClusterTokenKey])), nil
}

// wantToken puts the token the spec asks for into s.want. A token that cannot be used leaves the one in use, with a note.
// A cluster from before the operator gave clusters a token gets the one it runs on into the status first.
func (r *ArcadeDBClusterReconciler) wantToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState) error {
	if c.Status.ClusterToken == nil {
		source := v1alpha1.TokenDerived
		if len(s.inUse.TokenArgs) > 0 {
			source = v1alpha1.TokenExtraArgs
		}
		c.Status.ClusterToken = &v1alpha1.ClusterTokenStatus{Source: source}
	}
	s.wantSecret, s.wantArgs = s.inUse.TokenSecret, s.inUse.TokenArgs
	st, reason, msg, err := r.token(ctx, c, false)
	if err != nil {
		return err
	}
	if reason != "" {
		s.tokenNote = &restartNote{reason: reason, msg: msg + keepsToken}
		return nil
	}
	s.wantSecret, s.wantArgs = st.SecretName, recordedTokenArgs(c, st.Source)
	if !tokenChanges(s.inUse, s.withToken(s.inUse)) && !restartLostToken(c, s) {
		// The same token from another source, such as the generated one named in secretName.
		c.Status.ClusterToken = &st
	}
	return nil
}

// recordedTokenArgs are the token arguments that go with a source: those of the spec for ExtraArgs, none for the others.
func recordedTokenArgs(c *v1alpha1.ArcadeDBCluster, source string) []string {
	if source != v1alpha1.TokenExtraArgs {
		return nil
	}
	return resources.TokenArgs(c.Spec.HA.ExtraArgs)
}

// statusTokenArgs are the token arguments of the token that the status records.
func statusTokenArgs(c *v1alpha1.ArcadeDBCluster) []string {
	if t := c.Status.ClusterToken; t != nil {
		return recordedTokenArgs(c, t.Source)
	}
	return nil
}

// restartTokenArgs are the token arguments of a full restart that has not recorded its revision. The status has no copy of
// them. When they left the spec, for a token that cannot be used or that waits for its turn, those of the pod template stay:
// without any, the members would fall back to the derived token.
func restartTokenArgs(c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet) []string {
	if args := statusTokenArgs(c); len(args) > 0 || !runsTokenArgs(c) {
		return args
	}
	return resources.TemplateSettings(&live.Spec.Template.Spec).TokenArgs
}

// tokenArgsLost reports whether the members run a token of ha.extraArgs that is neither in the spec nor in the pod template any
// more. A template rendered now would have no token at all, and its members would use the derived one.
func tokenArgsLost(c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet) bool {
	return runsTokenArgs(c) && len(restartTokenArgs(c, live)) == 0
}

// restartLostToken is tokenArgsLost for a full restart that is recorded. The settings in use come from the pod template, which
// then looks like one with the derived token, but the members do not run on that.
func restartLostToken(c *v1alpha1.ArcadeDBCluster, s *securityState) bool {
	return c.Status.FullRestart != nil && s.live != nil && tokenArgsLost(c, s.live)
}

// runsTokenArgs reports whether the token that the status records is one of ha.extraArgs.
func runsTokenArgs(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Status.ClusterToken != nil && c.Status.ClusterToken.Source == v1alpha1.TokenExtraArgs
}

// podTokenArgs are the token arguments of ha.extraArgs that the members are to go on with, nil without any. Outside a full
// restart they are the same on every pod, except on one that has restarted on a pod template that somebody changed. argsRun is
// whether the token is one of ha.extraArgs, and ofSpec are the token arguments there.
//
// With another token there are none, as soon as one pod runs without. With one of ha.extraArgs, pods without any never count, as
// they are on the derived token. If the oldest pod, which started before such a change, runs those of the spec, these are the
// ones, also when most pods have restarted since. Otherwise it is those that most pods have, and of as many, the older ones.
func podTokenArgs(pods []corev1.Pod, argsRun bool, ofSpec []string) []string {
	pods = slices.Clone(pods)
	slices.SortFunc(pods, func(a, b corev1.Pod) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(ordinalOf(a.Name), ordinalOf(b.Name)))
	})
	without := func(p corev1.Pod) bool { return len(resources.PodTokenArgs(&p)) == 0 }
	if !argsRun && slices.ContainsFunc(pods, without) {
		return nil
	}
	pods = slices.DeleteFunc(pods, without)
	if len(pods) > 0 && slices.Equal(resources.PodTokenArgs(&pods[0]), ofSpec) {
		return ofSpec
	}
	var args []string
	most := 0
	for i := range pods {
		have, n := resources.PodTokenArgs(&pods[i]), 0
		for k := range pods {
			if slices.Equal(have, resources.PodTokenArgs(&pods[k])) {
				n++
			}
		}
		if n > most {
			args, most = have, n
		}
	}
	return args
}

// withoutLeftBehind drops the pods at or above the replicas. A scale-down took them out of the group, and one that is stuck in its
// deletion, such as on a lost node, was not there for a change of the token since.
func withoutLeftBehind(pods []corev1.Pod, replicas int32) []corev1.Pod {
	return slices.DeleteFunc(slices.Clone(pods), func(p corev1.Pod) bool { return ordinalOf(p.Name) >= replicas })
}

// leftBehind returns the first pod from cur up to want that is still being deleted, on token arguments other than those of the
// pod template, "" without one. A scale-up over it would make it count as a member again.
func (r *ArcadeDBClusterReconciler) leftBehind(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, cur, want int32) (string, error) {
	pods, err := r.memberPods(ctx, c)
	if err != nil {
		return "", err
	}
	args := resources.TemplateSettings(&sts.Spec.Template.Spec).TokenArgs
	for i := range pods {
		if o := ordinalOf(pods[i].Name); o >= cur && o < want && !pods[i].DeletionTimestamp.IsZero() &&
			!slices.Equal(resources.PodTokenArgs(&pods[i]), args) {
			return pods[i].Name, nil
		}
	}
	return "", nil
}

// restoreTokenArgs gives a pod template whose token arguments somebody changed those that the members run with, before anything is
// decided on it: a member that starts with others, or without them, cannot work with the rest. A change of the token in the
// spec does not come this way: it takes a full restart, and the template keeps the arguments until then. It returns the
// StatefulSet as it is afterwards. During a full restart the members may run on another token than the one to come, and
// tokenArgsLost says how to go on.
func (r *ArcadeDBClusterReconciler) restoreTokenArgs(ctx context.Context, c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet) (*appsv1.StatefulSet, error) {
	if live == nil || c.Status.FullRestart != nil || c.Status.ClusterToken == nil {
		return live, nil
	}
	have := resources.TemplateSettings(&live.Spec.Template.Spec).TokenArgs
	if len(have) == 0 && !runsTokenArgs(c) {
		return live, nil
	}
	pods, err := r.memberPods(ctx, c)
	if err != nil {
		return nil, err
	}
	// The replicas of a StatefulSet that somebody edited do not say that a member left.
	pods = withoutLeftBehind(pods, max(replicasOf(live), int32(len(c.Status.Members))))
	// Nor do they say that a pod that is on its way out above the replicas of the spec is a member again.
	pods = slices.DeleteFunc(pods, func(p corev1.Pod) bool {
		return !p.DeletionTimestamp.IsZero() && ordinalOf(p.Name) >= c.Spec.Replicas
	})
	ofSpec := resources.TokenArgs(c.Spec.HA.ExtraArgs)
	args := podTokenArgs(pods, runsTokenArgs(c), ofSpec)
	switch {
	case len(pods) == 0 || slices.Equal(args, have):
		return live, nil
	case runsTokenArgs(c) && len(args) == 0:
		// No member runs with any: there is nothing to go by, and nothing better than what somebody has put there.
		return live, nil
	case len(pods) == 1 && len(c.Status.Members) <= 1 && len(have) > 0 && slices.Equal(have, ofSpec):
		// The only member has nobody to disagree with.
		return live, nil
	}
	settings := resources.InUse(c, live)
	settings.TokenArgs = args
	sts := live.DeepCopy()
	template, whole := resources.WithSettings(live.Spec.Template, settings)
	if !whole {
		desired := resources.StatefulSet(c, settings)
		setTemplateImage(desired, templateImage(live))
		template = desired.Spec.Template
	}
	for i := range pods {
		if resources.OrderTokenArgs(&template, &pods[i]) {
			break
		}
	}
	sts.Spec.Template = template
	if err := r.Update(ctx, sts); err != nil {
		return nil, fmt.Errorf("put the token arguments back into the pod template: %w", statefulSetError(c, err, live, sts))
	}
	r.event(c, corev1.EventTypeWarning, "ClusterTokenRestored", "The token arguments in the pod template were not those that the members "+
		"run with: they are again, as a member that starts with others cannot work with the rest")
	if !whole {
		r.event(c, corev1.EventTypeWarning, "PodTemplateReplaced", "The pod template was changed by somebody else: to put the token arguments "+
			"back, it is replaced with that of the spec, and only the image stays")
	}
	return sts, nil
}

// tokenWithoutStatefulSet decides on the token for a StatefulSet that is to be created again, after somebody deleted it, while the
// status says that the members run a token of ha.extraArgs. args are the token arguments to create it with: those of the pods
// that are left, or else those of the spec. Without either, and without a pod, every member starts anew, so the token that the
// spec asks for goes into the status. lost is set when the StatefulSet has to wait, and says why. A full restart that failed before it
// stopped the members needs the annotation again, as the template would let it go on, maybe days later.
func (r *ArcadeDBClusterReconciler) tokenWithoutStatefulSet(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (args []string, lost *restartNote, err error) {
	ofSpec := resources.TokenArgs(c.Spec.HA.ExtraArgs)
	pods, err := r.memberPods(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	if f := c.Status.FullRestart; f != nil {
		if f.Step == v1alpha1.FullRestartStarting {
			// Every member was stopped, and those of the revision of the restart run on its token.
			own := slices.DeleteFunc(slices.Clone(pods), func(p corev1.Pod) bool { return p.Labels[appsv1.ControllerRevisionHashLabelKey] != f.Revision })
			if args = podTokenArgs(own, true, ofSpec); len(args) > 0 {
				return args, nil, nil
			}
		}
		// Other pods may be those of before the restart.
		stops := f.Step == v1alpha1.FullRestartStopping && len(pods) > 0 && max(createdReplicas(c, pods), int32(len(pods))) > 1
		// The operator may not have been there to record it.
		failed := f.Failed || r.now().After(f.StartedAt.Add(stepTimeout(c)))
		allow := "set the annotation " + security.AnnotationAllowFullRestart + ": \"true\""
		const goesOn = ". The full restart then goes on: every member stops, and the databases are unavailable until they are back"
		switch {
		case len(ofSpec) == 0 && failed && stops:
			lost = &restartNote{msg: tokenArgsGone + ", and " + allow + goesOn}
		case len(ofSpec) == 0 && stops:
			lost = &restartNote{msg: tokenArgsGone + goesOn + fmt.Sprintf(". After the step timeout of %s that takes the annotation %s: \"true\" too: "+
				"set it once the restart has failed, as one that is set earlier is removed", stepTimeout(c), security.AnnotationAllowFullRestart)}
		case len(ofSpec) == 0:
			lost = &restartNote{msg: tokenArgsGone}
		case failed && stops && c.Annotations[security.AnnotationAllowFullRestart] != annotationOn:
			lost = &restartNote{msg: "the full restart failed before it stopped the members. To create the StatefulSet, " + allow + goesOn}
		}
		return ofSpec, lost, nil
	}
	if len(c.Status.Members) > 0 {
		pods = withoutLeftBehind(pods, createdReplicas(c, pods))
	}
	if args = podTokenArgs(pods, true, ofSpec); len(args) > 0 {
		return args, nil, nil
	}
	if len(ofSpec) > 0 || len(pods) > 0 {
		return ofSpec, nil, nil
	}
	st, reason, msg, err := r.token(ctx, c, true)
	if err != nil {
		return nil, nil, err
	}
	if reason != "" {
		return nil, &restartNote{reason: reason, msg: msg}, nil
	}
	c.Status.ClusterToken = &st
	return nil, nil, r.storeSecurity(ctx, c)
}

// waitForLostToken stores the status of a cluster whose StatefulSet is not created again, see tokenWithoutStatefulSet. The members
// stay in the status, with whatever still runs: their volumes have the peers of before.
func (r *ArcadeDBClusterReconciler) waitForLostToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, orig *v1alpha1.ArcadeDBClusterStatus,
	gate upgradeGate, lost *restartNote) (ctrl.Result, error) {
	members := int32(len(c.Status.Members))
	if members == 0 && lost.reason != "" {
		// Nothing ever ran on the token that left the spec.
		return r.waitForToken(ctx, c, orig, lost.reason, lost.msg)
	}
	cl, _, err := r.connect(ctx, c)
	if err != nil {
		return ctrl.Result{}, err
	}
	pods, err := r.memberPods(ctx, c)
	if err != nil {
		return ctrl.Result{}, err
	}
	members = max(members, createdReplicas(c, pods))
	sts := resources.StatefulSet(c, resources.InUse(c, nil))
	sts.Spec.Replicas = &members
	obs, err := r.observe(ctx, c, sts, cl)
	if err != nil {
		return ctrl.Result{}, err
	}
	prev := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded).DeepCopy()
	c.Status = status.Compute(c, obs, r.now())
	msg := "the StatefulSet is gone and is not created again: "
	if lost.reason != "" {
		msg += tokenArgsGone + ", or make the token that the spec asks for usable: "
	}
	msg += lost.msg
	if f := c.Status.FullRestart; f != nil {
		// Once it has failed it does not hold the backups back any more, while the members of an orphan delete still run.
		r.failLate(c, f)
		reason := reasonFullRestart
		if f.Failed {
			reason = reasonFullRestartFailed
		}
		setUpgrading(c, metav1.ConditionTrue, reason, bounded("full restart for "+changeName(f.Kind)+": "+msg, maxConditionMessage))
	}
	if u := c.Status.Upgrade; u != nil && !paused(c) {
		// Its step cannot go on here. Its time starts again once it can, also after a run that started meanwhile.
		u.StartedAt = metav1.Time{}
	}
	setDegraded(c, reasonClusterTokenMissing, bounded(msg, maxConditionMessage))
	_, backupsErr := r.reportBackups(ctx, c)
	r.reportDegraded(c, prev)
	conflict, err := r.storeStatus(ctx, c, orig)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflict {
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	}
	if f := c.Status.FullRestart; f != nil && !f.Failed && allowanceSet(c) {
		// Nothing asks for it before the restart has failed. Kept, it would let the restart go on days later.
		if err := r.removeAnnotations(ctx, c, security.AnnotationAllowFullRestart); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := errors.Join(backupsErr, gate.err); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueNotReady}, nil
}

// tokenArgsGone is why waitForLostToken waits, and what to do.
const tokenArgsGone = "the members ran on token arguments of ha.extraArgs that are not there any more, and without them they would start " +
	"on the derived token. Put them back into ha.extraArgs, in place of ha.clusterToken if that is set"

// waitsForLostToken reports whether the status is that of waitForLostToken.
func waitsForLostToken(st *v1alpha1.ArcadeDBClusterStatus) bool {
	d := meta.FindStatusCondition(st.Conditions, v1alpha1.ConditionDegraded)
	return d != nil && d.Status == metav1.ConditionTrue && d.Reason == reasonClusterTokenMissing
}

// withToken is the settings with the token the spec asks for.
func (s *securityState) withToken(settings resources.Settings) resources.Settings {
	settings.TokenSecret, settings.TokenArgs = s.wantSecret, s.wantArgs
	return settings
}

func tokenChanges(a, b resources.Settings) bool {
	return a.TokenSecret != b.TokenSecret || !slices.Equal(a.TokenArgs, b.TokenArgs)
}

// recordToken writes the copy of the token of the settings and puts the token into the status, which the caller stores.
func (r *ArcadeDBClusterReconciler) recordToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, s *securityState, settings resources.Settings) error {
	if !tokenChanges(s.inUse, settings) && !restartLostToken(c, s) {
		return nil
	}
	st, reason, msg, err := r.token(ctx, c, true)
	if err != nil {
		return err
	}
	if reason != "" {
		return fmt.Errorf("the cluster token cannot be used: %s", msg)
	}
	old := ""
	if c.Status.ClusterToken != nil {
		old = c.Status.ClusterToken.SecretName
	}
	retire(c, old, st.SecretName)
	c.Status.ClusterToken = &st
	s.inUse.TokenSecret, s.inUse.TokenArgs = st.SecretName, recordedTokenArgs(c, st.Source)
	return nil
}

// noteTokenStep notes a change of the token that waits for the annotation or the cluster, for Progressing.
func noteTokenStep(s *securityState, in security.Input, step security.Step) {
	if step.Mode == security.Blocked && s.tokenNote == nil && tokenChanges(in.InUse, in.Want) {
		s.tokenNote = &restartNote{reason: reasonRestartRequired, msg: step.Message}
	}
}

// tlsStep is the step as far as TLS goes: TLSReady says nothing of a change of the token alone.
func tlsStep(in security.Input, step security.Step) security.Step {
	if step.Mode != security.Blocked || !tokenChanges(in.InUse, in.Want) {
		return step
	}
	in.Want.TokenSecret, in.Want.TokenArgs = in.InUse.TokenSecret, in.InUse.TokenArgs
	if only := security.Plan(in); only.Mode == security.Blocked {
		return only
	}
	return security.Step{}
}

// reportToken sets Progressing for the token, unless a scale has something to say there. While the replacement of a member goes
// first, the reason stays that of the replacement, and the note is added to its message. A reason of the token that has gone is
// cleared. before is the status that this reconcile read: it tells whether the Event of the note was sent already.
func (r *ArcadeDBClusterReconciler) reportToken(c *v1alpha1.ArcadeDBCluster, note *restartNote, before *v1alpha1.ArcadeDBClusterStatus) {
	prog := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionProgressing)
	switch {
	case prog != nil && scaleReasons[prog.Reason]:
	case note != nil:
		if note.reason != reasonFullRestartWaits && (prog == nil || prog.Reason != note.reason) && !toldNextToReplacement(before, note, prog) {
			r.event(c, corev1.EventTypeWarning, note.reason, bounded(note.msg, maxEventMessage))
		}
		if prog != nil && prog.Reason == reasonReplacingMember && replacementGoesFirst(c) {
			added := bounded(besideReplacement(note)+note.msg, maxConditionMessage/2)
			setProgressing(c, metav1.ConditionTrue, reasonReplacingMember, bounded(prog.Message, maxConditionMessage-len(added))+added)
			return
		}
		setProgressing(c, metav1.ConditionFalse, note.reason, bounded(note.msg, maxConditionMessage))
	case prog != nil && tokenReasons[prog.Reason]:
		setProgressing(c, metav1.ConditionFalse, reasonAsExpected, "no scaling in progress")
	}
}

// besideReplacement goes before the text of a note that is added to the message about a replacement.
func besideReplacement(note *restartNote) string { return ". " + note.reason + ": " }

// toldNextToReplacement reports whether the stored Progressing has the note already, although now it is about a replacement, or was
// until now: every reconcile writes that anew.
func toldNextToReplacement(before *v1alpha1.ArcadeDBClusterStatus, note *restartNote, now *metav1.Condition) bool {
	stored := meta.FindStatusCondition(before.Conditions, v1alpha1.ConditionProgressing)
	switch {
	case stored == nil:
		return false
	case stored.Reason == reasonReplacingMember:
		return strings.Contains(stored.Message, besideReplacement(note))
	}
	return stored.Reason == note.reason && (before.NodeReplacement != nil || now != nil && now.Reason == reasonReplacingMember)
}

// firstToken gives a new cluster its token, for the write of the initial peers: later, a cluster with initial peers and
// without a token is one from before tokens. wait is true, with the result to return, while the token cannot be used.
func (r *ArcadeDBClusterReconciler) firstToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, orig *v1alpha1.ArcadeDBClusterStatus) (
	wait bool, res ctrl.Result, err error,
) {
	if !freshToken(c) {
		return false, res, nil
	}
	st, reason, msg, err := r.token(ctx, c, true)
	if err != nil {
		return true, res, err
	}
	if reason != "" {
		res, err = r.waitForToken(ctx, c, orig, reason, msg)
		return true, res, err
	}
	c.Status.ClusterToken = &st
	return false, res, nil
}

// waitForToken stores the status of a new cluster whose token cannot be used. It starts once it can.
func (r *ArcadeDBClusterReconciler) waitForToken(ctx context.Context, c *v1alpha1.ArcadeDBCluster, orig *v1alpha1.ArcadeDBClusterStatus, reason, msg string) (
	ctrl.Result, error,
) {
	r.reportToken(c, &restartNote{reason: reason, msg: msg + "; the members start once the token is good"}, orig)
	return r.waitForCertificate(ctx, c, orig)
}
