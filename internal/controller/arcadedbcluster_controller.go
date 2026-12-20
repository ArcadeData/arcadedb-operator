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
	"maps"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/status"
)

const (
	// rootUser is the ArcadeDB user the operator logs in as.
	rootUser = resources.RootUser

	observeTimeout    = 5 * time.Second
	requeueNotReady   = 15 * time.Second
	requeueReady      = 60 * time.Second
	requeueCredential = 30 * time.Second
	// requeueConflict retries soon after a stale-read conflict (Result.Requeue is deprecated).
	requeueConflict = 100 * time.Millisecond

	reasonCredentialsMissing = "CredentialsMissing"
	reasonUnauthorized       = "Unauthorized"
	reasonAsExpected         = "AsExpected"
)

// ArcadeDBClusterReconciler reconciles a ArcadeDBCluster object
type ArcadeDBClusterReconciler struct {
	client.Client
	// APIReader reads from the API server, bypassing the cache. The cluster and
	// its StatefulSet are read through it on every reconcile, so membership
	// actions are never decided on a stale cached status or replica count.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  record.EventRecorder
	// Arcade builds the client that talks to the members. caPEM is the bundle to verify them with, nil without TLS.
	Arcade func(user, password string, caPEM []byte) (arcade.ArcadeClient, error)
	// Endpoint is the HTTP or HTTPS base URL of the member with the given ordinal.
	Endpoint func(c *v1alpha1.ArcadeDBCluster, ordinal int32, https bool) string
	// Now is the clock; tests fix it.
	Now func() time.Time

	// waitingSince is when this process first looked at a backup that had not started; firstWait sets it.
	waitingSince time.Time
	firstWait    sync.Once
}

// Least privilege: each verb below has a caller.
// - arcadedbclusters: watched and read; patch removes one-shot annotations. Never created, updated or deleted.
// - arcadedbclusters/finalizers update: SetControllerReference sets blockOwnerDeletion on the owned
//   objects, which the OwnerReferencesPermissionEnforcement admission plugin checks against this verb.
// - pods: read uncached (get, list) and deleted for an upgrade; never watched.
// - persistentvolumeclaims: only deleted, after a scale-down with pvcRetention Delete.
// - arcadedbbackups: read, created, watched, and deleted before its start when not wanted any more, for the backup before an upgrade.
// - arcadedbbackupschedules are listed and watched with the permissions of their own controller.
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackups,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbclusters,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile creates and updates the objects of an ArcadeDBCluster, observes
// its members and reports the result in status.
func (r *ArcadeDBClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	res, err := r.reconcile(ctx, req)
	if err != nil {
		reconcileErrorsTotal.Inc()
	}
	return res, err
}

func (r *ArcadeDBClusterReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	c := &v1alpha1.ArcadeDBCluster{}
	if err := r.reader().Get(ctx, req.NamespacedName, c); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !c.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	orig := c.Status.DeepCopy()

	// The initial peer list is fixed before the StatefulSet is first built and never changes.
	if c.Status.InitialPeers == 0 {
		c.Status.InitialPeers = c.Spec.Replicas
		// Written alone, before any owned object is built, from the resourceVersion this
		// reconcile read: a stale read conflicts here and nothing is applied.
		if err := r.writeStatus(ctx, c); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: requeueConflict}, nil
			}
			return ctrl.Result{}, fmt.Errorf("record initial peers: %w", err)
		}
		orig = c.Status.DeepCopy()
	}

	if err := r.dropOrphanClaim(ctx, c); err != nil {
		return ctrl.Result{}, err
	}

	// Before the pod template is touched. Its writes store all of the status, so what is to be written is counted from them.
	read := c.ResourceVersion
	gate, err := r.gateUpgrade(ctx, c)
	if c.ResourceVersion != read {
		orig = c.Status.DeepCopy()
	}
	var sts *appsv1.StatefulSet
	if err == nil {
		sts, err = r.applyOwned(ctx, c, gate.image)
	}
	switch {
	case apierrors.IsConflict(err):
		// The cluster changed, or the StatefulSet controller wrote its object, since it was read: retry on a fresh read.
		log.V(1).Info("object changed since it was read; requeueing", "error", err.Error())
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	case apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause):
		// The namespace is being deleted, with this cluster in it: nothing is left to do.
		log.V(1).Info("namespace is terminating", "namespace", c.Namespace)
		return ctrl.Result{}, nil
	case err != nil:
		return ctrl.Result{}, err
	}

	// One client per reconcile, for the observation and every action; nil without credentials.
	cl, credErr, err := r.connect(ctx, c)
	if err != nil {
		return ctrl.Result{}, err
	}

	obs, err := r.observe(ctx, c, sts, cl)
	if err != nil {
		return ctrl.Result{}, err
	}

	prevDegraded := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded)
	c.Status = status.Compute(c, obs, r.now())
	switch {
	case credErr != nil:
		setDegraded(c, reasonCredentialsMissing, credErr.Error())
	case anyUnauthorized(obs):
		setDegraded(c, reasonUnauthorized, "a member rejected the root password from Secret "+c.Spec.CredentialsSecret)
	default:
		clearDegraded(c)
	}
	// Before the scale and the upgrade, which may store the status and return early. An error waits until the status is
	// stored: the schedules are no reason to stop looking after the members.
	lookAgain, backupsErr := r.reportBackups(ctx, c)

	// Scale and upgrade may mark the cluster Degraded again for a reason of their own.
	scaleDone, err := r.reconcileScale(ctx, c, sts, cl)
	if err != nil {
		return ctrl.Result{}, err
	}
	upgradeDone, resumed, err := r.upgradeBehindGate(ctx, c, sts, cl, gate)
	if err != nil {
		return ctrl.Result{}, err
	}

	r.reportDegraded(c, prevDegraded)

	stamp(c)
	if !apiStatusEqual(orig, &c.Status) {
		if err := r.writeStatus(ctx, c); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: requeueConflict}, nil
			}
			return ctrl.Result{}, fmt.Errorf("write status: %w", err)
		}
	}
	// One-shot annotations are consumed only once the status that used them is stored.
	if consumed := consumedAnnotations(orig, c, resumed); len(consumed) > 0 {
		if err := r.removeAnnotations(ctx, c, consumed...); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := errors.Join(backupsErr, gate.err); err != nil {
		return ctrl.Result{}, err
	}

	after := requeueReady
	if !meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) || !scaleDone || !upgradeDone {
		after = requeueNotReady
	}
	if credErr != nil {
		after = requeueCredential
	}
	if !lookAgain.IsZero() {
		// Never 0, which would mean not to look again at all.
		after = min(after, max(lookAgain.Sub(r.now()), requeueConflict))
	}
	log.V(1).Info("reconciled", "leader", c.Status.Leader, "requeueAfter", after)
	return ctrl.Result{RequeueAfter: after}, nil
}

// dropOrphanClaim clears status.activeRun when the run that holds it is gone, or is finished and has no finalizer any
// more, for example because somebody removed it by hand: such a run releases nothing itself. A run of the same name with
// another uid is another run. The status write at the end of the reconcile stores it.
func (r *ArcadeDBClusterReconciler) dropOrphanClaim(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	ref := c.Status.ActiveRun
	if ref == nil {
		return nil
	}
	var run Run
	switch ref.Kind {
	case kindBackup:
		run = backupRun{&v1alpha1.ArcadeDBBackup{}}
	case kindRestore:
		run = restoreRun{r: &v1alpha1.ArcadeDBRestore{}}
	default:
		return nil
	}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: ref.Name}, run.Object())
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("get %s: %w", describeRun(ref), err)
	}
	if err == nil && run.Object().GetUID() == ref.UID &&
		(!runFinished(run.RunStatus().Phase) || controllerutil.ContainsFinalizer(run.Object(), runFinalizer)) {
		return nil
	}
	logf.FromContext(ctx).Info("Releasing the claim of a run that is gone or finished", "kind", ref.Kind, "name", ref.Name, "uid", ref.UID)
	c.Status.ActiveRun = nil
	return nil
}

// consumedAnnotations returns the one-shot annotations this reconcile used up:
// the resume of a paused upgrade, the force of a scale-down that finished, and
// the disruptive upgrade allowance of an upgrade that completed, unless that was a renewal, which does not need it.
func consumedAnnotations(orig *v1alpha1.ArcadeDBClusterStatus, c *v1alpha1.ArcadeDBCluster, resumed bool) []string {
	var keys []string
	if resumed {
		keys = append(keys, AnnotationResumeUpgrade)
	}
	if _, ok := c.Annotations[AnnotationForceScaleDown]; ok && orig.ScaleDown != nil && c.Status.ScaleDown == nil {
		keys = append(keys, AnnotationForceScaleDown)
	}
	// One that a backup is taken for is still to come.
	if _, ok := c.Annotations[AnnotationAllowDisruptiveUpgrade]; ok && orig.Upgrade != nil && c.Status.Upgrade == nil && c.Status.PreUpgrade == nil &&
		!exemptRoll(orig.SecurityRoll, orig.Upgrade.TargetRevision) {
		keys = append(keys, AnnotationAllowDisruptiveUpgrade)
	}
	return keys
}

// reportDegraded keeps the transition time of a Degraded condition cleared and
// set again within this reconcile, and emits a Warning when it turns True or changes reason.
func (r *ArcadeDBClusterReconciler) reportDegraded(c *v1alpha1.ArcadeDBCluster, prevDegraded *metav1.Condition) {
	cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded)
	if cond != nil && prevDegraded != nil && prevDegraded.Status == cond.Status {
		// Cleared and set again within this reconcile is no transition.
		cond.LastTransitionTime = prevDegraded.LastTransitionTime
	}
	if cond != nil && cond.Status == metav1.ConditionTrue &&
		(prevDegraded == nil || prevDegraded.Status != metav1.ConditionTrue || prevDegraded.Reason != cond.Reason) {
		r.event(c, corev1.EventTypeWarning, cond.Reason, cond.Message)
	}
}

// reader is the uncached reader, or the client when none is set.
func (r *ArcadeDBClusterReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// readThrough is a client whose Get goes to reader; writes go to the embedded client.
type readThrough struct {
	client.Client
	reader client.Reader
}

func (rt readThrough) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return rt.reader.Get(ctx, key, obj, opts...)
}

// setScaleDegraded marks the cluster Degraded for a scale reason, unless it
// already is for a credentials problem, which is the cause to report.
func setScaleDegraded(c *v1alpha1.ArcadeDBCluster, reason, msg string) {
	if cur := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded); cur != nil && cur.Status == metav1.ConditionTrue &&
		(cur.Reason == reasonCredentialsMissing || cur.Reason == reasonUnauthorized) {
		return
	}
	setDegraded(c, reason, msg)
}

func (r *ArcadeDBClusterReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *ArcadeDBClusterReconciler) event(c *v1alpha1.ArcadeDBCluster, eventType, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(c, eventType, reason, msg)
	}
}

// setDegraded marks the cluster Degraded. Scale-down and upgrade reuse it.
func setDegraded(c *v1alpha1.ArcadeDBCluster, reason, msg string) {
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionDegraded, Status: metav1.ConditionTrue, Reason: reason, Message: msg, ObservedGeneration: c.Generation,
	})
}

// clearDegraded marks the cluster as not Degraded.
func clearDegraded(c *v1alpha1.ArcadeDBCluster) {
	meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionDegraded, Status: metav1.ConditionFalse, Reason: reasonAsExpected, Message: "no problem detected", ObservedGeneration: c.Generation,
	})
}

// stamp records the generation the status was computed from, on the status and every condition.
func stamp(c *v1alpha1.ArcadeDBCluster) {
	c.Status.ObservedGeneration = c.Generation
	for i := range c.Status.Conditions {
		c.Status.Conditions[i].ObservedGeneration = c.Generation
	}
}

func apiStatusEqual(a, b *v1alpha1.ArcadeDBClusterStatus) bool {
	return apiequality.Semantic.DeepEqual(a, b)
}

// writeStatus stores c.Status using the resourceVersion c was read with. A
// conflict means the input was stale; the caller requeues so the next
// reconcile recomputes from fresh data instead of overwriting newer status.
func (r *ArcadeDBClusterReconciler) writeStatus(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	return r.Status().Update(ctx, c)
}

// mergeLabels adds want to have, keeping labels set by others.
func mergeLabels(have, want map[string]string) map[string]string {
	if have == nil {
		have = make(map[string]string, len(want))
	}
	maps.Copy(have, want)
	return have
}

// readPassword returns the root password. credErr is set (and password empty)
// when the Secret or its key is missing; err is for anything else.
func readPassword(ctx context.Context, reader client.Reader, c *v1alpha1.ArcadeDBCluster) (password string, credErr, err error) {
	secret := &corev1.Secret{}
	name := types.NamespacedName{Namespace: c.Namespace, Name: c.Spec.CredentialsSecret}
	if err := reader.Get(ctx, name, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("credentials Secret %q (key %q) not found", c.Spec.CredentialsSecret, resources.RootPasswordKey), nil
		}
		return "", nil, fmt.Errorf("read credentials Secret %q: %w", c.Spec.CredentialsSecret, err)
	}
	pw, ok := secret.Data[resources.RootPasswordKey]
	if !ok || len(pw) == 0 {
		return "", fmt.Errorf("credentials Secret %q has no key %q", c.Spec.CredentialsSecret, resources.RootPasswordKey), nil
	}
	return string(pw), nil, nil
}

// caBundle returns the CA bundle of the copy the members run on, nil without TLS. A copy that is missing is an error: to
// go on without it would look like a cluster without TLS.
func caBundle(ctx context.Context, reader client.Reader, c *v1alpha1.ArcadeDBCluster) ([]byte, error) {
	if c.Status.TLS == nil || c.Status.TLS.SecretName == "" {
		return nil, nil
	}
	secret := &corev1.Secret{}
	name := types.NamespacedName{Namespace: c.Namespace, Name: c.Status.TLS.SecretName}
	if err := reader.Get(ctx, name, secret); err != nil {
		return nil, fmt.Errorf("read the certificate copy %q: %w", name.Name, err)
	}
	ca := secret.Data[resources.CABundleKey]
	if len(ca) == 0 {
		return nil, fmt.Errorf("the certificate copy %q has no key %q", name.Name, resources.CABundleKey)
	}
	return ca, nil
}

// connect builds the client of the members. credErr is set, and the client nil, when the credentials are missing.
func (r *ArcadeDBClusterReconciler) connect(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (cl arcade.ArcadeClient, credErr, err error) {
	password, credErr, err := readPassword(ctx, r.Client, c)
	if credErr != nil || err != nil {
		return nil, credErr, err
	}
	cl, err = memberClient(ctx, r.reader(), r.Arcade, c, password)
	return cl, nil, err
}

// memberClient builds the client that talks to the members of the cluster, with the bundle of the copy they run on.
func memberClient[C any](ctx context.Context, reader client.Reader, build func(user, password string, caPEM []byte) (C, error),
	c *v1alpha1.ArcadeDBCluster, password string) (cl C, err error) {
	ca, err := caBundle(ctx, reader, c)
	if err != nil {
		return cl, err
	}
	if cl, err = build(rootUser, password, ca); err != nil {
		return cl, fmt.Errorf("build the client of the members: %w", err)
	}
	return cl, nil
}

// memberEndpoint returns the URL of a member by what status.members says of its pod. One that is not there yet will start
// with the settings in use.
func memberEndpoint(endpoint func(*v1alpha1.ArcadeDBCluster, int32, bool) string, c *v1alpha1.ArcadeDBCluster, ordinal int32) string {
	https := startsWithHTTPS(c)
	if m := memberOf(c, podName(c, ordinal)); m != nil {
		https = m.HTTPS
	}
	return endpoint(c, ordinal, https)
}

// startsWithHTTPS reports whether a pod that starts now serves HTTPS.
func startsWithHTTPS(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Status.TLS != nil && c.Status.TLS.HTTPS
}

func anyUnauthorized(obs []status.Observation) bool {
	for _, o := range obs {
		if errors.Is(o.Err, arcade.ErrUnauthorized) {
			return true
		}
	}
	return false
}

// observe asks every ordinal 0..replicas-1 of the StatefulSet, in parallel.
// Pods that exist but are not Ready are still asked.
func (r *ArcadeDBClusterReconciler) observe(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, ac arcade.ArcadeClient) ([]status.Observation, error) {
	selector := resources.SelectorLabels(c)
	if sts.Spec.Selector != nil && len(sts.Spec.Selector.MatchLabels) > 0 {
		selector = sts.Spec.Selector.MatchLabels
	}
	pods := &corev1.PodList{}
	// Uncached, like the cluster and the StatefulSet: actions are decided on these pods.
	if err := r.reader().List(ctx, pods, client.InNamespace(c.Namespace), client.MatchingLabels(selector)); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	byName := make(map[string]corev1.Pod, len(pods.Items))
	for _, p := range pods.Items {
		byName[p.Name] = p
	}

	replicas := replicasOf(sts)
	obs := make([]status.Observation, replicas)
	var wg sync.WaitGroup
	for i := range replicas {
		name := fmt.Sprintf("%s-%d", sts.Name, i)
		pod, ok := byName[name]
		if !ok {
			obs[i] = status.Observation{Pod: corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}}, Err: status.ErrPodMissing}
			continue
		}
		obs[i].Pod = pod
		if ac == nil {
			obs[i].Err = status.ErrCredentialsUnavailable
			continue
		}
		wg.Go(func() {
			cctx, cancel := context.WithTimeout(ctx, observeTimeout)
			defer cancel()
			// From the pod just listed: the status is of an earlier reconcile.
			m, err := ac.Status(cctx, r.Endpoint(c, i, resources.ServesHTTPS(&pod)))
			obs[i].Member, obs[i].Err = m, err
		})
	}
	wg.Wait()
	return obs, nil
}

// applyOwned creates or updates the Services, StatefulSet and PDB and returns the StatefulSet. With keepImage the pod
// template stays as it is, or has that image when somebody deleted the StatefulSet.
func (r *ArcadeDBClusterReconciler) applyOwned(ctx context.Context, c *v1alpha1.ArcadeDBCluster, keepImage string) (*appsv1.StatefulSet, error) {
	settings := resources.Settings{TokenArgs: resources.TokenArgs(c.Spec.HA.ExtraArgs)}
	for _, want := range []*corev1.Service{resources.HeadlessService(c, settings), resources.ClientService(c, settings)} {
		if err := r.applyService(ctx, c, want); err != nil {
			return nil, err
		}
	}

	desired := resources.StatefulSet(c, settings)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: desired.Namespace}}
	// Read uncached: the scale state machine decides on this replica count.
	op, err := controllerutil.CreateOrUpdate(ctx, readThrough{Client: r.Client, reader: r.reader()}, sts, func() error {
		sts.Labels = mergeLabels(sts.Labels, desired.Labels)
		if sts.CreationTimestamp.IsZero() {
			// Replicas is written only here; scaling afterwards belongs to the scale state machine.
			sts.Spec = desired.Spec
			if keepImage != "" {
				setTemplateImage(sts, keepImage)
			}
		} else {
			if keepImage == "" {
				sts.Spec.Template = desired.Spec.Template
			}
			sts.Spec.UpdateStrategy = desired.Spec.UpdateStrategy
			sts.Spec.PersistentVolumeClaimRetentionPolicy = desired.Spec.PersistentVolumeClaimRetentionPolicy
		}
		return controllerutil.SetControllerReference(c, sts, r.Scheme)
	})
	if err != nil {
		return nil, fmt.Errorf("apply StatefulSet: %w", err)
	}
	if op == controllerutil.OperationResultCreated {
		actionsTotal.WithLabelValues("create_statefulset").Inc()
		r.event(c, corev1.EventTypeNormal, "Created", fmt.Sprintf("Created StatefulSet %s with %d replicas", sts.Name, *sts.Spec.Replicas))
	}

	if err := r.applyPDB(ctx, c); err != nil {
		return nil, err
	}
	return sts, nil
}

func (r *ArcadeDBClusterReconciler) applyService(ctx context.Context, c *v1alpha1.ArcadeDBCluster, want *corev1.Service) error {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		svc.Labels = mergeLabels(svc.Labels, want.Labels)
		if svc.CreationTimestamp.IsZero() {
			svc.Spec = want.Spec
		} else {
			// ClusterIP and friends are allocated by the API server and immutable.
			svc.Spec.Selector = want.Spec.Selector
			svc.Spec.Ports = want.Spec.Ports
			svc.Spec.PublishNotReadyAddresses = want.Spec.PublishNotReadyAddresses
		}
		return controllerutil.SetControllerReference(c, svc, r.Scheme)
	})
	if err != nil {
		return fmt.Errorf("apply Service %s: %w", want.Name, err)
	}
	return nil
}

func (r *ArcadeDBClusterReconciler) applyPDB(ctx context.Context, c *v1alpha1.ArcadeDBCluster) error {
	want := resources.PDB(c)
	if want == nil {
		existing := &policyv1.PodDisruptionBudget{}
		err := r.Get(ctx, client.ObjectKeyFromObject(c), existing)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("get PodDisruptionBudget: %w", err)
		}
		if !metav1.IsControlledBy(existing, c) {
			return nil
		}
		if err := r.Delete(ctx, existing); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete PodDisruptionBudget: %w", err)
		}
		return nil
	}
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: want.Name, Namespace: want.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
		pdb.Labels = mergeLabels(pdb.Labels, want.Labels)
		pdb.Spec = want.Spec
		return controllerutil.SetControllerReference(c, pdb, r.Scheme)
	})
	if err != nil {
		return fmt.Errorf("apply PodDisruptionBudget: %w", err)
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ArcadeDBClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ArcadeDBCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		// The backup before an upgrade, when it ends or is deleted.
		Owns(&v1alpha1.ArcadeDBBackup{}, builder.WithPredicates(backupEnded())).
		Watches(&v1alpha1.ArcadeDBBackupSchedule{}, clusterOfSchedule(), builder.WithPredicates(backupEvidencePredicate())).
		Named("arcadedbcluster").
		Complete(r)
}
