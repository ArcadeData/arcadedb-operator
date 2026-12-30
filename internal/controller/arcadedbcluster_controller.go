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
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/security"
	"github.com/ArcadeData/arcadedb-operator/internal/status"
)

const (
	// rootUser is the ArcadeDB user the operator logs in as.
	rootUser = resources.RootUser

	observeTimeout  = 5 * time.Second
	requeueNotReady = 15 * time.Second
	// requeueReady is as short: Kubernetes takes most of a minute to say that the pods of a node that stopped are not Ready, and
	// until then only a look at the members tells.
	requeueReady      = 15 * time.Second
	requeueCredential = 30 * time.Second
	// requeueConflict retries soon after a stale-read conflict (Result.Requeue is deprecated).
	requeueConflict = 100 * time.Millisecond

	reasonCredentialsMissing = "CredentialsMissing"
	reasonUnauthorized       = "Unauthorized"
	reasonAsExpected         = "AsExpected"
	// reasonReplicationTLSNeedsNewerServer: encrypted replication on a server too old to start it on every platform.
	reasonReplicationTLSNeedsNewerServer = "ReplicationTLSNeedsNewerServer"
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
	// NodeKeys are the node labels besides kubernetes.io/hostname that name one node, from --node-keys.
	NodeKeys []string

	// waitingSince is when this process first looked at a backup that had not started; firstWait sets it.
	waitingSince time.Time
	firstWait    sync.Once
	// looked has the clusters whose last reconcile of this process observed the members and stored that, with a pointer that is
	// new for each. Between two such looks the time does not matter for a block of a replacement, see blockedGap: only a queue of
	// other clusters makes it long.
	looked sync.Map
	// unlisted has, by cluster, the pods that the leader did not list as peers when this process last observed the members, as a
	// map[string]bool. See noteUnlisted.
	unlisted sync.Map
	// retryWithin is for tests, see longestRetry.
	retryWithin time.Duration
}

// Least privilege: each verb below has a caller.
// - arcadedbclusters: watched and read; patch removes one-shot annotations. Never created, updated or deleted.
// - arcadedbclusters/finalizers update: SetControllerReference sets blockOwnerDeletion on the owned
//   objects, which the OwnerReferencesPermissionEnforcement admission plugin checks against this verb.
// - pods: read uncached (get, list) and deleted, for an upgrade, a full restart and a member that is replaced; never watched.
// - persistentvolumeclaims: read, to find the volume of a member that has no node, and deleted: after a scale-down with
//   pvcRetention Delete, and when the volume was lost with its node.
// - persistentvolumes: read, to tell whether that volume was on a node that is gone. Never deleted.
// - nodes: listed, their metadata only, while a member has no node.
//   Volumes and nodes are cluster-scoped, so the chart grants these two apart from the other rules.
// - arcadedbbackups: read, created, watched, and deleted before its start when not wanted any more, for the backup before an upgrade.
// - secrets: read uncached by name; the copies of certificates that the pods mount are created, and deleted once no pod
//   refers to them. Never listed or watched, which would show every Secret of the namespace.
// - certificates (cert-manager): read uncached, created and patched for tls.issuerRef. Never watched, as the kind may not
//   exist, and never deleted: the owner reference does that.
// - servicemonitors (Prometheus Operator): read uncached, created and patched for spec.monitoring, and deleted when it is
//   turned off. Never watched, as the kind may not exist.
// - arcadedbbackupschedules are listed and watched with the permissions of their own controller.
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackups,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbclusters,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get
// +kubebuilder:rbac:groups="",resources=nodes,verbs=list
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create;delete
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates,verbs=get;create;patch
// +kubebuilder:rbac:groups=monitoring.coreos.com,resources=servicemonitors,verbs=get;create;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile creates and updates the objects of an ArcadeDBCluster, observes
// its members and reports the result in status.
func (r *ArcadeDBClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	last, _ := r.looked.Load(req.NamespacedName)
	res, err := r.reconcile(ctx, req)
	if res.RequeueAfter != requeueConflict {
		// Still the same one: this reconcile did not store a look. A conflict is tried again at once, and says nothing.
		r.looked.CompareAndDelete(req.NamespacedName, last)
	}
	if err != nil {
		reconcileErrorsTotal.Inc()
	}
	return res, err
}

func (r *ArcadeDBClusterReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	c := &v1alpha1.ArcadeDBCluster{}
	if err := r.reader().Get(ctx, req.NamespacedName, c); err != nil {
		if apierrors.IsNotFound(err) {
			r.unlisted.Delete(req.NamespacedName)
			setExpiryMetric(req.Namespace, req.Name, time.Time{})
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !c.DeletionTimestamp.IsZero() {
		setExpiryMetric(c.Namespace, c.Name, time.Time{})
		return ctrl.Result{}, nil
	}
	orig := c.Status.DeepCopy()
	before := orig
	r.warnAboutReplicationTLS(c)

	// The initial peer list is fixed before the StatefulSet is first built, and never changes after that.
	follows, err := r.initialPeersFollow(ctx, c)
	if err != nil {
		return ctrl.Result{}, err
	}
	if follows {
		if wait, res, err := r.firstToken(ctx, c, orig); wait || err != nil {
			return res, err
		}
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

	// Before the template can be written: the loss of a member holds it.
	read := c.ResourceVersion
	loss, wrote, err := r.detectLoss(ctx, c)
	switch {
	case apierrors.IsConflict(err), err == nil && wrote:
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	case err != nil:
		return ctrl.Result{}, err
	case c.ResourceVersion != read:
		orig = c.Status.DeepCopy()
	}

	sts, gate, sec, orig, err := r.applySpec(ctx, c, orig)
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
	case sec.tokenLost != nil:
		return r.waitForLostToken(ctx, c, orig, gate, sec.tokenLost)
	case !sec.ready:
		return r.waitForCertificate(ctx, c, orig)
	}

	// One client per reconcile, for the observation and every action; nil when no member can be asked.
	cl, problem, err := r.connect(ctx, c)
	if err != nil {
		return ctrl.Result{}, err
	}

	obs, err := r.observe(ctx, c, sts, cl)
	if err != nil {
		return ctrl.Result{}, err
	}

	prevDegraded := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded)
	c.Status = status.Compute(c, obs, r.now())
	r.noteUnlisted(c, obs)
	reportAccess(c, problem, obs)
	r.judgeWait(c, &loss)
	// Before the scale and the upgrade, which may store the status and return early. An error waits until the status is
	// stored: the schedules are no reason to stop looking after the members.
	lookAgain, backupsErr := r.reportBackups(ctx, c)
	if r.reconcileMonitoring(ctx, c, orig, sec.settings) {
		// Before a scale or an upgrade that the cluster may not ask for any more.
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	}

	// Scale and upgrade may mark the cluster Degraded again for a reason of their own. A full restart takes their place.
	var scaleDone, upgradeDone, resumed bool
	// The stored status may still let a run start next to a recorded change: the one that ends that goes first.
	if !waitsForLostToken(orig) {
		if scaleDone, upgradeDone, resumed, err = r.restartScaleOrUpgrade(ctx, c, sts, cl, gate, sec.token, &loss); err != nil {
			return ctrl.Result{}, err
		}
	}
	reportWaitingRestart(c, sec.restart)
	r.reportToken(c, sec.token, before)
	reportHeldImage(c, sec.hold)
	r.reportExpiry(c, sec.expiry)
	r.reportLoss(c, loss)
	// Like the backups: no reason to lose the status.
	retiredErr := r.deleteRetired(ctx, c, sts, orig.RetiredSecrets)

	r.reportDegraded(c, prevDegraded)

	conflict, err := r.storeStatus(ctx, c, orig)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflict {
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	}
	r.noteLook(c, loss)
	// One-shot annotations are consumed only once the status that used them is stored.
	consumed := consumedAnnotations(orig, c, loss.scaleKept, resumed, sec.dropAllowance)
	if err := r.removeAnnotations(ctx, c, consumed...); err != nil {
		return ctrl.Result{}, err
	}
	if err := errors.Join(backupsErr, gate.err, retiredErr); err != nil {
		return ctrl.Result{}, err
	}

	after := r.nextLook(c, problem, scaleDone && upgradeDone, lookAgain)
	log.V(1).Info("reconciled", "leader", c.Status.Leader, "requeueAfter", after)
	return ctrl.Result{RequeueAfter: after}, nil
}

// restartScaleOrUpgrade runs the full restart while one is recorded, and the scale and the upgrade otherwise. The replacement of a
// member goes ahead of all of them. It also goes on next to a full restart, which would wait for ever for a pod that has lost its
// volume. After its timeout it holds back none of them.
func (r *ArcadeDBClusterReconciler) restartScaleOrUpgrade(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet,
	cl arcade.ArcadeClient, gate upgradeGate, token *restartNote, loss *replaceView) (scaleDone, upgradeDone, resumed bool, err error) {
	var busy bool
	if c.Status.NodeReplacement == nil {
		r.announceReplacement(c, loss)
	} else if busy, err = r.replaceMember(ctx, c, sts, cl, loss); err != nil {
		return false, false, false, err
	}
	if c.Status.FullRestart != nil {
		ran := restartRuns(c)
		done, err := r.reconcileFullRestart(ctx, c, sts, token)
		if n := c.Status.NodeReplacement; n != nil && n.Step == v1alpha1.ReplaceWaitForMember && ran && !restartRuns(c) {
			// The wait for the new member starts now.
			n.StartedAt = r.metaNow()
		}
		return done, true, false, err
	}
	if busy {
		if u := c.Status.Upgrade; u != nil && r.frozen(c, u) {
			reportFrozen(c, u)
		}
		return false, false, false, nil
	}
	if scaleDone, err = r.reconcileScale(ctx, c, sts, cl, loss); err != nil || loss.scaleTakenBack {
		// After a scale-down that was taken back, the replacement is next, and no upgrade that waited for that scale-down.
		return false, false, false, err
	}
	upgradeDone, resumed, err = r.upgradeBehindGate(ctx, c, sts, cl, gate)
	return scaleDone, upgradeDone, resumed, err
}

// initialPeersFollow reports whether the initial peers are to be set to the replicas of the spec: when they are not known, and
// also later while the cluster waits for its certificate and no member ever started. A StatefulSet that somebody deleted
// leaves its members in the status, and its volumes have the peers of before.
func (r *ArcadeDBClusterReconciler) initialPeersFollow(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (bool, error) {
	switch {
	case c.Status.InitialPeers == 0:
		return true, nil
	case c.Status.InitialPeers == c.Spec.Replicas || len(c.Status.Members) > 0:
		return false, nil
	}
	live, err := r.liveStatefulSet(ctx, c)
	return err == nil && live == nil, err
}

// nextLook is when to reconcile again. The Secrets of certificates are not watched, so this is also how a change of one is seen.
func (r *ArcadeDBClusterReconciler) nextLook(c *v1alpha1.ArcadeDBCluster, problem *accessProblem, done bool, lookAgain time.Time) time.Duration {
	after := requeueReady
	tls := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionTLSReady)
	switch {
	case problem != nil:
		after = requeueCredential
	case !done, !available(c), len(c.Status.LostMembers) > 0, c.Status.NodeReplacement != nil, tls != nil && sourceProblem(tls.Reason):
		// Nodes are not watched either, so a lost member is looked at as often.
		after = requeueNotReady
	}
	if !lookAgain.IsZero() {
		// Never 0, which would mean not to look again at all.
		after = min(after, max(lookAgain.Sub(r.now()), requeueConflict))
	}
	return after
}

// storeStatus writes the status when it differs from orig, which is what is stored. conflict is for a cluster that changed
// since it was read.
func (r *ArcadeDBClusterReconciler) storeStatus(ctx context.Context, c *v1alpha1.ArcadeDBCluster, orig *v1alpha1.ArcadeDBClusterStatus) (conflict bool, err error) {
	stamp(c)
	up, before := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading), meta.FindStatusCondition(orig.Conditions, v1alpha1.ConditionUpgrading)
	if up != nil && before != nil && up.Status == before.Status {
		// Changed and changed back within this reconcile is no transition.
		up.LastTransitionTime = before.LastTransitionTime
	}
	if apiStatusEqual(orig, &c.Status) {
		return false, nil
	}
	err = r.writeStatus(ctx, c)
	if apierrors.IsConflict(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("write status: %w", err)
	}
	return false, nil
}

// applySpec decides on the image and on TLS, and brings the owned objects in line. A lost member holds the pod template: a full
// restart that started all the same, after an expired certificate, has recorded that it changes only the settings. stored is
// the status as it is stored after that: the writes in between store all of it, so what is still to be written is counted from
// them.
func (r *ArcadeDBClusterReconciler) applySpec(ctx context.Context, c *v1alpha1.ArcadeDBCluster, orig *v1alpha1.ArcadeDBClusterStatus) (
	sts *appsv1.StatefulSet, gate upgradeGate, sec securityOutcome, stored *v1alpha1.ArcadeDBClusterStatus, err error,
) {
	stored = orig
	read := c.ResourceVersion
	gate, err = r.gateUpgrade(ctx, c)
	if c.ResourceVersion != read {
		stored = c.Status.DeepCopy()
	}
	if err != nil {
		return nil, gate, sec, stored, err
	}
	live, err := r.liveStatefulSet(ctx, c)
	if err != nil {
		return nil, gate, sec, stored, err
	}
	if live, err = r.restoreTokenArgs(ctx, c, live); err != nil {
		return nil, gate, sec, stored, err
	}
	sec, err = r.reconcileSecurity(ctx, c, live, gate)
	if sec.stored != nil {
		stored = sec.stored
	}
	if err != nil || !sec.ready {
		return nil, gate, sec, stored, err
	}
	keep := gate.image
	switch {
	case sec.keepTemplate:
		keep = templateImage(live)
	case sec.writeTemplate:
		if gate.closed() || c.Status.FullRestart.SettingsOnly {
			keep, sec.settingsOnly = "", true
		}
	case live == nil && c.Status.FullRestart != nil && c.Status.FullRestart.Image != "":
		// Also when the hold is over: the restart brings the members back on this image, and the other one is an upgrade after it.
		keep = c.Status.FullRestart.Image
	case gate.closed() || !replacement.HoldsTemplate(&c.Status):
	case live == nil:
		// Only the image can be kept. During and after a full restart the members may run a newer one than the last completed.
		if c.Status.FullRestart == nil {
			keep = c.Status.LastCompletedImage
		}
	case rollUnwritten(c):
		sec.settingsOnly = true
	default:
		keep = templateImage(live)
	}
	sts, err = r.applyOwned(ctx, c, live, sec, keep)
	if err == nil && sec.writeTemplate && sts.Generation != live.Generation {
		// The step timeout is for the StatefulSet controller, not for an operator that was down before this write.
		c.Status.FullRestart.StartedAt = r.metaNow()
	}
	return sts, gate, sec, stored, err
}

// waitForCertificate stores the status of a new cluster that has no members before its certificate is good.
func (r *ArcadeDBClusterReconciler) waitForCertificate(ctx context.Context, c *v1alpha1.ArcadeDBCluster, orig *v1alpha1.ArcadeDBClusterStatus) (ctrl.Result, error) {
	setExpiryMetric(c.Namespace, c.Name, time.Time{})
	c.Status = status.Compute(c, nil, r.now())
	conflict, err := r.storeStatus(ctx, c, orig)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflict {
		return ctrl.Result{RequeueAfter: requeueConflict}, nil
	}
	return ctrl.Result{RequeueAfter: requeueNotReady}, nil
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

// createdReplicas is the number of replicas to create the StatefulSet with: that of the spec for a new cluster, and the members that
// the cluster has when somebody deleted the StatefulSet. A member that goes leaves the Raft group first, so the way to the
// replicas of the spec is the scale. The status lags behind a scale-up, so the pods count too: those above the replicas would be
// deleted, and may have joined.
func createdReplicas(c *v1alpha1.ArcadeDBCluster, pods []corev1.Pod) int32 {
	if len(c.Status.Members) == 0 {
		return c.Spec.Replicas
	}
	if sd := c.Status.ScaleDown; sd != nil && (sd.Step == stepShrinkStatefulSet || sd.Step == stepHandlePVC) {
		if o := ordinalOf(sd.Removing); o > 0 {
			// It is out of the group already.
			return o
		}
	}
	size := int32(len(c.Status.Members))
	for i := range pods {
		if pods[i].DeletionTimestamp.IsZero() {
			size = max(size, ordinalOf(pods[i].Name)+1)
		}
	}
	return size
}

// consumedAnnotations returns the one-shot annotations this reconcile used up:
// the resume of a paused upgrade, the force of a scale-down that finished, and is not kept to start again, and
// the disruptive upgrade allowance of an upgrade that completed, unless that was a renewal, which does not need it. dropAllowance
// is for that of a full restart.
func consumedAnnotations(orig *v1alpha1.ArcadeDBClusterStatus, c *v1alpha1.ArcadeDBCluster, kept, resumed, dropAllowance bool) []string {
	var keys []string
	if resumed {
		keys = append(keys, AnnotationResumeUpgrade)
	}
	if _, ok := c.Annotations[AnnotationForceScaleDown]; ok && orig.ScaleDown != nil && c.Status.ScaleDown == nil && !kept {
		keys = append(keys, AnnotationForceScaleDown)
	}
	// One that a backup is taken for is still to come.
	if _, ok := c.Annotations[AnnotationAllowDisruptiveUpgrade]; ok && orig.Upgrade != nil && c.Status.Upgrade == nil && c.Status.PreUpgrade == nil &&
		!exemptRoll(orig.SecurityRoll, orig.Upgrade.TargetRevision) {
		keys = append(keys, AnnotationAllowDisruptiveUpgrade)
	}
	if dropAllowance {
		keys = append(keys, security.AnnotationAllowFullRestart)
	}
	return keys
}

// reportAccess sets Degraded from what keeps the operator from asking the members, and clears it without that.
func reportAccess(c *v1alpha1.ArcadeDBCluster, problem *accessProblem, obs []status.Observation) {
	switch {
	case problem != nil:
		setDegraded(c, problem.reason, problem.message)
	case anyUnauthorized(obs):
		setDegraded(c, reasonUnauthorized, "a member rejected the root password from Secret "+c.Spec.CredentialsSecret)
	default:
		clearDegraded(c)
	}
}

// reportDegraded keeps the transition time of a Degraded condition cleared and
// set again within this reconcile, and emits a Warning when it turns True or changes reason.
func (r *ArcadeDBClusterReconciler) reportDegraded(c *v1alpha1.ArcadeDBCluster, prevDegraded *metav1.Condition) {
	cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded)
	if cond != nil && prevDegraded != nil && prevDegraded.Status == cond.Status {
		// Cleared and set again within this reconcile is no transition.
		cond.LastTransitionTime = prevDegraded.LastTransitionTime
	}
	// The Event of a lost member comes with its entry: once, whatever else the condition says in between.
	if cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason != reasonNodeLost &&
		(prevDegraded == nil || prevDegraded.Status != metav1.ConditionTrue || prevDegraded.Reason != cond.Reason) {
		r.event(c, corev1.EventTypeWarning, cond.Reason, bounded(cond.Message, maxEventMessage))
	}
}

// reader is the uncached reader, or the client when none is set.
func (r *ArcadeDBClusterReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// setScaleDegraded marks the cluster Degraded for a scale reason, unless it
// already is because the operator cannot talk to the members, which is the cause to report.
func setScaleDegraded(c *v1alpha1.ArcadeDBCluster, reason, msg string) {
	if cur := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded); cur != nil && cur.Status == metav1.ConditionTrue &&
		(cur.Reason == reasonCredentialsMissing || cur.Reason == reasonUnauthorized || cur.Reason == reasonCertificateCopyUnusable) {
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

// warnAboutReplicationTLS says, once for each generation of the spec, that the image of a cluster with encrypted
// replication is older than the first version on which it starts everywhere. It changes nothing. A tag that is no
// version (a digest, latest, a custom tag) says nothing.
func (r *ArcadeDBClusterReconciler) warnAboutReplicationTLS(c *v1alpha1.ArcadeDBCluster) {
	if c.Spec.TLS == nil || !replicationWanted(c) || c.Status.ObservedGeneration == c.Generation {
		return
	}
	version := status.ImageVersion(c.EffectiveImage())
	if err := arcade.ReplicationTLSSupported(version); errors.Is(err, arcade.ErrUnsupported) {
		r.event(c, corev1.EventTypeWarning, reasonReplicationTLSNeedsNewerServer, fmt.Sprintf(
			"Encrypted replication (spec.tls.replication) needs ArcadeDB %s or later; on amd64, %s hangs when Raft starts "+
				"TLS and elects no leader. Use %s or later, or set tls.replication: false",
			arcade.MinReplicationTLSVersion, version, arcade.MinReplicationTLSVersion))
	}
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

// accessProblem is why the operator can ask no member, as a reason to be Degraded.
type accessProblem struct{ reason, message string }

// connect builds the client of the members. problem is set, and the client nil, when the credentials or the copy of the
// certificate are missing.
func (r *ArcadeDBClusterReconciler) connect(ctx context.Context, c *v1alpha1.ArcadeDBCluster) (cl arcade.ArcadeClient, problem *accessProblem, err error) {
	password, credErr, err := readPassword(ctx, r.Client, c)
	if err != nil {
		return nil, nil, err
	}
	if credErr != nil {
		return nil, &accessProblem{reasonCredentialsMissing, credErr.Error()}, nil
	}
	cl, err = memberClient(ctx, r.reader(), r.Arcade, c, password)
	if isCopyError(err) {
		return nil, &accessProblem{reasonCertificateCopyUnusable, err.Error()}, nil
	}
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

// applyOwned creates or updates the Services, StatefulSet and PDB and returns the StatefulSet. live is the StatefulSet that
// everything was decided on, nil when there is none. With keepImage the pod template stays as it is, or has that image when
// somebody deleted the StatefulSet.
func (r *ArcadeDBClusterReconciler) applyOwned(ctx context.Context, c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet, sec securityOutcome, keepImage string) (
	*appsv1.StatefulSet, error,
) {
	for _, want := range []*corev1.Service{resources.HeadlessService(c, sec.settings), resources.ClientService(c, sec.settings)} {
		if err := r.applyService(ctx, c, want); err != nil {
			return nil, err
		}
	}

	desired := resources.StatefulSet(c, sec.settings)
	if sec.hold {
		setTemplateImage(desired, templateImage(live))
	}
	if sec.settingsOnly {
		if template, ok := resources.WithSettings(live.Spec.Template, sec.settings); ok {
			desired.Spec.Template = template
		} else {
			// Somebody else changed it so much that only the image can be kept. The restart must not get stuck on that.
			setTemplateImage(desired, templateImage(live))
			r.event(c, corev1.EventTypeWarning, "PodTemplateReplaced", "The pod template was changed by somebody else: to change the settings of TLS or the token, "+
				"it is replaced with that of the spec, and only the image waits")
		}
	}
	sts, err := r.applyStatefulSet(ctx, c, live, desired, keepImage, sec.writeTemplate)
	if err != nil {
		return nil, fmt.Errorf("apply StatefulSet: %w", err)
	}
	if err := r.applyPDB(ctx, c); err != nil {
		return nil, err
	}
	return sts, nil
}

// applyStatefulSet writes from the read that the settings were decided on: a change of the StatefulSet since is a conflict.
// The errors of the API server do not show the arguments of extraArgs, see statefulSetError. forRestart is whether the template
// is written for a full restart.
func (r *ArcadeDBClusterReconciler) applyStatefulSet(ctx context.Context, c *v1alpha1.ArcadeDBCluster, live, desired *appsv1.StatefulSet, keepImage string, forRestart bool) (
	*appsv1.StatefulSet, error,
) {
	if live == nil {
		// Replicas is written only here; scaling afterwards belongs to the scale state machine.
		sts := desired
		pods, err := r.memberPods(ctx, c)
		if err != nil {
			return nil, err
		}
		size := createdReplicas(c, pods)
		sts.Spec.Replicas = &size
		if keepImage != "" {
			setTemplateImage(sts, keepImage)
		}
		if err := controllerutil.SetControllerReference(c, sts, r.Scheme); err != nil {
			return nil, err
		}
		if err := r.Create(ctx, sts); err != nil {
			return nil, statefulSetError(c, err, sts)
		}
		actionsTotal.WithLabelValues("create_statefulset").Inc()
		r.event(c, corev1.EventTypeNormal, "Created", fmt.Sprintf("Created StatefulSet %s with %d replicas", sts.Name, *sts.Spec.Replicas))
		return sts, nil
	}
	sts := live.DeepCopy()
	sts.Labels = mergeLabels(sts.Labels, desired.Labels)
	if keepImage == "" {
		sts.Spec.Template = desired.Spec.Template
	}
	sts.Spec.UpdateStrategy = desired.Spec.UpdateStrategy
	sts.Spec.PersistentVolumeClaimRetentionPolicy = desired.Spec.PersistentVolumeClaimRetentionPolicy
	if err := controllerutil.SetControllerReference(c, sts, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.markKeptToken(ctx, c, live, sts, forRestart); err != nil {
		return nil, err
	}
	if apiequality.Semantic.DeepEqual(live, sts) {
		return sts, nil
	}
	if err := r.Update(ctx, sts); err != nil {
		return nil, statefulSetError(c, err, live, sts)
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

// longestRetry is the longest wait after a reconcile that failed. RequeueAfter does not count then, and by default the waits
// double up to 17 minutes, in which nobody would look after the members.
func (r *ArcadeDBClusterReconciler) longestRetry() time.Duration {
	return cmp.Or(r.retryWithin, requeueNotReady)
}

// SetupWithManager sets up the controller with the Manager.
func (r *ArcadeDBClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ArcadeDBCluster{}, builder.WithPredicates(clusterChanged())).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		// The backup before an upgrade, when it ends or is deleted.
		Owns(&v1alpha1.ArcadeDBBackup{}, builder.WithPredicates(backupEnded())).
		Watches(&v1alpha1.ArcadeDBBackupSchedule{}, clusterOfSchedule(), builder.WithPredicates(backupEvidencePredicate())).
		Named("arcadedbcluster").
		WithOptions(controller.Options{
			RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[ctrl.Request](5*time.Millisecond, r.longestRetry()),
		}).
		Complete(r)
}

// clusterChanged lets every change of a cluster through but one of only the progress of its members. With a write load that is
// another one at every look, so the operator would wake itself up again and again by storing it.
func clusterChanged() predicate.Predicate {
	// What is left of a cluster without that, and without what every write changes.
	rest := func(obj client.Object) *v1alpha1.ArcadeDBCluster {
		c, ok := obj.(*v1alpha1.ArcadeDBCluster)
		if !ok {
			return nil
		}
		c = c.DeepCopy()
		c.ResourceVersion, c.ManagedFields = "", nil
		for i := range c.Status.Members {
			c.Status.Members[i].AppliedIndex, c.Status.Members[i].Lag = 0, 0
		}
		return c
	}
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		return !apiequality.Semantic.DeepEqual(rest(e.ObjectOld), rest(e.ObjectNew))
	}}
}
