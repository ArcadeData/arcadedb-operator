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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

var errStopped = errors.New("the operator stopped")

var _ = Describe("ArcadeDBCluster backup before an upgrade", func() {
	const (
		oldVersion = "27.1.1"
		newVersion = "27.2.1"
		badVersion = "27.3.1"
		// Spelled out, so a renamed constant fails here.
		resumeKey = "arcadedb.com/resume-upgrade"
		allowKey  = "arcadedb.com/allow-disruptive-upgrade"
	)
	var (
		// staleAt is the number of the next status write of the cluster that gets a conflict, because somebody else changed
		// the object just before; 0 is none. staleHit says that it happened.
		staleAt  int
		staleHit bool

		name string
		fake *arcade.Fake
		rec  *record.FakeRecorder
		cr   *ArcadeDBClusterReconciler
		br   *ArcadeDBBackupReconciler
		now  time.Time
		// writesLeft is how many writes of the cluster reconciler still succeed before it stops; negative is no limit.
		writesLeft int
		// createError, when it is set, is the answer to the creation of a backup by the cluster reconciler.
		createError error
		// deleteError is the same for the deletion of a backup, and beforeDelete runs once just before it.
		deleteError  error
		beforeDelete func()
	)
	bg := context.Background()
	start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	image := func(version string) string { return "arcadedata/arcadedb:" + version }
	member := func(i int) string { return fmt.Sprintf("%s-%d", name, i) }
	nsName := func(n string) types.NamespacedName { return types.NamespacedName{Namespace: testNamespace, Name: n} }

	// startOperator replaces the reconcilers, as a restart does.
	startOperator := func() {
		GinkgoHelper()
		write := func(do func() error) error {
			if writesLeft == 0 {
				return errStopped
			}
			if err := do(); err != nil {
				return err
			}
			writesLeft--
			return nil
		}
		cl := interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*v1alpha1.ArcadeDBBackup); ok && createError != nil {
					return createError
				}
				return write(func() error { return c.Create(ctx, obj, opts...) })
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				return write(func() error { return c.Update(ctx, obj, opts...) })
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				return write(func() error { return c.Patch(ctx, obj, patch, opts...) })
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*v1alpha1.ArcadeDBBackup); ok {
					if do := beforeDelete; do != nil {
						beforeDelete = nil
						do()
					}
					if deleteError != nil {
						return deleteError
					}
				}
				return write(func() error { return c.Delete(ctx, obj, opts...) })
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if cluster, ok := obj.(*v1alpha1.ArcadeDBCluster); ok && staleAt > 0 {
					if staleAt--; staleAt == 0 {
						staleHit = true
						other := cluster.DeepCopy()
						other.Labels = map[string]string{"touched": rand.String(8)}
						if err := k8sClient.Patch(ctx, other, client.MergeFrom(cluster)); err != nil {
							return err
						}
					}
				}
				return write(func() error { return c.SubResource(sub).Update(ctx, obj, opts...) })
			},
		})
		endpoint := func(c *v1alpha1.ArcadeDBCluster, i int32) string { return fmt.Sprintf("%s-%d", c.Name, i) }
		clock := func() time.Time { return now }
		cr = &ArcadeDBClusterReconciler{Client: cl, APIReader: k8sClient, Scheme: k8sClient.Scheme(), Recorder: rec,
			Arcade: func(_, _ string) arcade.ArcadeClient { return fake }, Endpoint: endpoint, Now: clock}
		br = &ArcadeDBBackupReconciler{RunReconciler{Client: k8sClient, APIReader: k8sClient, Recorder: rec,
			Arcade: func(_, _ string) arcade.BackupClient { return fake }, Endpoint: endpoint, Now: clock, WorkerImage: testWorker}}
	}

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("pre-%d", seq)
		fake = arcade.NewFake()
		rec = record.NewFakeRecorder(5000)
		now = start
		writesLeft = -1
		staleAt, staleHit = 0, false
		createError, deleteError, beforeDelete = nil, nil, nil
		startOperator()
	})

	getCluster := func() *v1alpha1.ArcadeDBCluster {
		GinkgoHelper()
		c := &v1alpha1.ArcadeDBCluster{}
		Expect(k8sClient.Get(bg, nsName(name), c)).To(Succeed())
		return c
	}
	getSts := func() *appsv1.StatefulSet {
		GinkgoHelper()
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(bg, nsName(name), sts)).To(Succeed())
		return sts
	}
	templateOf := func() string {
		GinkgoHelper()
		out, err := json.Marshal(getSts().Spec.Template)
		Expect(err).NotTo(HaveOccurred())
		return string(out)
	}
	stsImage := func() string { return getSts().Spec.Template.Spec.Containers[0].Image }
	condition := func(t string) metav1.Condition {
		GinkgoHelper()
		cond := meta.FindStatusCondition(getCluster().Status.Conditions, t)
		Expect(cond).NotTo(BeNil())
		return *cond
	}
	events := func() string {
		var out []string
		for {
			select {
			case e := <-rec.Events:
				out = append(out, e)
			default:
				return strings.Join(out, "|")
			}
		}
	}
	// reconcileCluster reconciles until nothing asks for a retry right away.
	reconcileCluster := func() {
		GinkgoHelper()
		for range 10 {
			res, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
			Expect(err).NotTo(HaveOccurred())
			if res.RequeueAfter != requeueConflict {
				return
			}
		}
		Fail("the cluster reconciler keeps asking for a retry")
	}
	reconcileBackup := func(b string) {
		GinkgoHelper()
		_, err := br.Reconcile(bg, reconcile.Request{NamespacedName: nsName(b)})
		Expect(err).NotTo(HaveOccurred())
	}
	getBackup := func(b string) *v1alpha1.ArcadeDBBackup {
		GinkgoHelper()
		got := &v1alpha1.ArcadeDBBackup{}
		Expect(k8sClient.Get(bg, nsName(b), got)).To(Succeed())
		return got
	}
	phaseOf := func(b string) string {
		GinkgoHelper()
		return getBackup(b).Status.Phase
	}
	// ownBackups are the names of the backups the cluster reconciler created.
	ownBackups := func() []string {
		GinkgoHelper()
		list := &v1alpha1.ArcadeDBBackupList{}
		Expect(k8sClient.List(bg, list, client.InNamespace(testNamespace))).To(Succeed())
		var out []string
		for i := range list.Items {
			if metav1.IsControlledBy(&list.Items[i], getCluster()) {
				out = append(out, list.Items[i].Name)
			}
		}
		return out
	}
	theBackup := func() string {
		GinkgoHelper()
		Expect(ownBackups()).To(HaveLen(1))
		return ownBackups()[0]
	}
	userBackup := func(suffix string) string {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: name + "-" + suffix, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: name}}
		Expect(k8sClient.Create(bg, b)).To(Succeed())
		return b.Name
	}
	jobOf := func(b string) *batchv1.Job {
		GinkgoHelper()
		list := &batchv1.JobList{}
		Expect(k8sClient.List(bg, list, client.InNamespace(testNamespace))).To(Succeed())
		for i := range list.Items {
			if ref := metav1.GetControllerOf(&list.Items[i]); ref != nil && ref.Name == b {
				return &list.Items[i]
			}
		}
		return nil
	}
	// finishBackup starts the backup, plays its Job and ends it.
	finishBackup := func(b, result string) {
		GinkgoHelper()
		reconcileBackup(b)
		j := jobOf(b)
		Expect(j).NotTo(BeNil(), "backup %s is %s: %v", b, phaseOf(b), getBackup(b).Status.Conditions)
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(bg, client.ObjectKeyFromObject(j), cm)).To(Succeed())
		var cfg worker.Config
		Expect(json.Unmarshal([]byte(cm.Data["config.json"]), &cfg)).To(Succeed())
		rep := worker.Report{Total: len(cfg.Databases)}
		for _, db := range cfg.Databases {
			it := worker.Item{Name: db, Result: result, Size: 7, SHA256: "abc"}
			if result != v1alpha1.ResultSucceeded {
				it = worker.Item{Name: db, Result: result, Message: "no space left"}
			}
			rep.Items = append(rep.Items, it)
		}
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: j.Name + "-pod", Namespace: testNamespace, Labels: j.Spec.Template.Labels}, Spec: j.Spec.Template.Spec}
		Expect(k8sClient.Create(bg, p)).To(Succeed())
		p.Status.Phase = corev1.PodRunning
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: resources.WorkerContainerName, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{Message: string(rep.Encode()), FinishedAt: metav1.NewTime(now)}}}}
		Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
		reconcileBackup(b)
		Expect(phaseOf(b)).NotTo(Equal(v1alpha1.PhaseRunning))
	}
	succeed := func(b string) {
		GinkgoHelper()
		finishBackup(b, v1alpha1.ResultSucceeded)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseSucceeded))
	}
	fail := func(b string) {
		GinkgoHelper()
		finishBackup(b, v1alpha1.ResultFailed)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseFailed))
	}

	getPod := func(i int) *corev1.Pod {
		GinkgoHelper()
		p := &corev1.Pod{}
		err := k8sClient.Get(bg, nsName(member(i)), p)
		if apierrors.IsNotFound(err) {
			return nil
		}
		Expect(err).NotTo(HaveOccurred())
		return p
	}
	// kubernetes plays the StatefulSet controller and the kubelet: the revision follows the template, and missing pods come
	// back on it. Without ready they come back crashing.
	kubernetes := func(ready bool) {
		GinkgoHelper()
		sts := getSts()
		rev := fmt.Sprintf("rev-%x", sha256.Sum256([]byte(templateOf())))[:14]
		sts.Status.UpdateRevision, sts.Status.Replicas, sts.Status.ObservedGeneration = rev, *sts.Spec.Replicas, sts.Generation
		Expect(k8sClient.Status().Update(bg, sts)).To(Succeed())
		for i := range int(*sts.Spec.Replicas) {
			if getPod(i) != nil {
				continue
			}
			labels := maps.Clone(sts.Spec.Template.Labels)
			labels[revisionLabel] = rev
			p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: member(i), Namespace: testNamespace, Labels: labels},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: resources.ContainerName, Image: sts.Spec.Template.Spec.Containers[0].Image}}}}
			Expect(k8sClient.Create(bg, p)).To(Succeed())
			if ready {
				p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
			}
			fake.Lock()
			if fake.Members[member(i)] == nil {
				fake.Members[member(i)] = &arcade.Member{PeerID: member(i), IsLeader: i == 0, LeaderID: member(0), Capabilities: []string{"some"}}
				fake.Versions[member(i)] = oldVersion
				fake.Databases[member(i)] = fake.Databases[member(0)]
			}
			fake.Unlock()
		}
	}
	podImages := func() []string {
		GinkgoHelper()
		var out []string
		for i := range int(*getSts().Spec.Replicas) {
			if p := getPod(i); p != nil {
				out = append(out, p.Spec.Containers[0].Image)
			}
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	// settle reconciles until the upgrade is over.
	settle := func() {
		GinkgoHelper()
		for range 40 {
			reconcileCluster()
			kubernetes(true)
			reconcileCluster()
			st := getCluster().Status
			if st.Upgrade == nil && slices.Equal(podImages(), []string{stsImage()}) &&
				meta.FindStatusCondition(st.Conditions, v1alpha1.ConditionUpgrading).Reason == "AsExpected" {
				return
			}
		}
		Fail(fmt.Sprintf("the upgrade did not finish: %+v %+v", getCluster().Status, podImages()))
	}
	change := func(mutate func(c *v1alpha1.ArcadeDBCluster)) {
		GinkgoHelper()
		c := getCluster()
		mutate(c)
		Expect(k8sClient.Update(bg, c)).To(Succeed())
	}
	setVersion := func(v string) {
		GinkgoHelper()
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Version = v })
	}
	resume := func() {
		GinkgoHelper()
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = map[string]string{resumeKey: annotationOn} })
	}
	option := func(on bool) {
		GinkgoHelper()
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PreUpgradeBackup = on })
	}
	// startCluster brings up a cluster on oldVersion with the option on.
	startCluster := func(mutate func(c *v1alpha1.ArcadeDBCluster), databases ...string) {
		GinkgoHelper()
		Expect(k8sClient.Create(bg, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-root", Namespace: testNamespace},
			StringData: map[string]string{resources.RootPasswordKey: testPassword},
		})).To(Succeed())
		fake.Databases[member(0)] = databases
		fake.OnCall = func(call string) {
			if _, to, ok := strings.Cut(call, "->"); ok && strings.HasPrefix(call, "transfer:") {
				fake.Lock()
				defer fake.Unlock()
				for ep, m := range fake.Members {
					m.LeaderID, m.IsLeader = to, ep == to
				}
			}
		}
		c := &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBClusterSpec{Version: oldVersion, Replicas: 3, CredentialsSecret: name + "-root",
				Backup:        &v1alpha1.BackupDefaults{Destination: v1alpha1.S3Destination{Bucket: "archives", Prefix: "clusters", CredentialsSecretRef: "s3-keys"}},
				UpgradePolicy: v1alpha1.UpgradePolicy{PreUpgradeBackup: true}},
		}
		if mutate != nil {
			mutate(c)
		}
		Expect(k8sClient.Create(bg, c)).To(Succeed())
		settle()
		Expect(available(getCluster())).To(BeTrue())
		Expect(ownBackups()).To(BeEmpty(), "a new cluster needs no backup")
		Expect(getCluster().Status.LastCompletedImage).To(Equal(c.EffectiveImage()))
		events()
	}
	expectPaused := func(parts ...string) {
		GinkgoHelper()
		up, deg := condition(v1alpha1.ConditionUpgrading), condition(v1alpha1.ConditionDegraded)
		Expect(up.Status).To(Equal(metav1.ConditionTrue))
		Expect(up.Reason).To(Equal("Paused"))
		Expect(deg.Status).To(Equal(metav1.ConditionTrue))
		Expect(deg.Reason).To(Equal("UpgradePaused"))
		for _, part := range parts {
			Expect(up.Message).To(ContainSubstring(part))
			Expect(deg.Message).To(ContainSubstring(part))
		}
		Expect(stsImage()).To(Equal(image(oldVersion)))
	}
	expectQuiet := func() {
		GinkgoHelper()
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
		Expect(condition(v1alpha1.ConditionUpgrading).Status).To(Equal(metav1.ConditionFalse))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("AsExpected"))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
	}
	// beginUpgrade takes the backup and replaces the first pod, which comes back crashing unless ready.
	beginUpgrade := func(ready bool) string {
		GinkgoHelper()
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		succeed(b)
		for range 10 {
			reconcileCluster()
			kubernetes(ready)
			if len(podImages()) > 1 {
				reconcileCluster()
				return b
			}
		}
		Fail("no pod was replaced")
		return ""
	}

	It("keeps the old pod template until the backup has succeeded, whatever else changes", func() {
		startCluster(nil, "a", "b")
		before := templateOf()
		setVersion(newVersion)
		reconcileCluster()
		b := getBackup(theBackup())
		Expect(b.Spec.ClusterRef).To(Equal(name))
		Expect(b.Spec.Databases).To(BeEmpty())
		Expect(b.Spec.Destination).To(Equal(&getCluster().Spec.Backup.Destination))
		Expect(b.Spec.Timeout.Duration).To(Equal(12 * time.Hour))
		state := getCluster().Status.PreUpgrade
		Expect(state.StartedAt.Time).To(BeTemporally("==", start))
		state.StartedAt = metav1.Time{}
		Expect(state).To(Equal(&v1alpha1.PreUpgradeState{
			Image: image(newVersion), KeptImage: image(oldVersion), BackupName: b.Name, BackupUID: b.UID, Phase: v1alpha1.PreUpgradeBackup}))
		up := condition(v1alpha1.ConditionUpgrading)
		Expect(up.Status).To(Equal(metav1.ConditionTrue))
		Expect(up.Reason).To(Equal("WaitingForBackup"))
		Expect(up.Message).To(And(ContainSubstring(image(newVersion)), ContainSubstring(b.Name)))
		Expect(templateOf()).To(Equal(before))

		By("other template fields wait too, and everything else goes on")
		change(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
			c.Spec.PVCRetention = v1alpha1.PVCDelete
			c.Spec.Replicas = 5
		})
		reconcileBackup(b.Name)
		for range 3 {
			reconcileCluster()
			Expect(templateOf()).To(Equal(before))
		}
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		Expect(getSts().Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted).To(Equal(appsv1.DeletePersistentVolumeClaimRetentionPolicyType))

		By("a pod that crashes comes back on the old image")
		Expect(k8sClient.Delete(bg, getPod(2), client.GracePeriodSeconds(0))).To(Succeed())
		kubernetes(true)
		Expect(podImages()).To(Equal([]string{image(oldVersion)}))

		By("the backup may take longer than the timeout of an upgrade step")
		now = now.Add(5 * time.Hour)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))

		succeed(b.Name)
		reconcileCluster()
		tmpl := getSts().Spec.Template.Spec.Containers[0]
		Expect(tmpl.Image).To(Equal(image(newVersion)))
		Expect(tmpl.Resources.Requests).NotTo(BeEmpty(), "the changes that waited go with the image")
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		Expect(getCluster().Status.LastCompletedImage).To(Equal(image(newVersion)))
		expectQuiet()
		Expect(theBackup()).To(Equal(b.Name))
	})

	It("takes a backup of its own for a later upgrade, also when it is set through spec.image", func() {
		startCluster(nil, "a")
		first := beginUpgrade(true)
		settle()
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = "example.com/arcadedb:custom" })
		reconcileCluster()
		Expect(ownBackups()).To(HaveLen(2))
		Expect(getCluster().Status.PreUpgrade.BackupName).NotTo(Equal(first))
		Expect(stsImage()).To(Equal(image(newVersion)))
		succeed(getCluster().Status.PreUpgrade.BackupName)
		settle()
		Expect(stsImage()).To(Equal("example.com/arcadedb:custom"))
	})

	It("takes no backup when the image does not change, or the option is off", func() {
		startCluster(nil, "a")
		change(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
		})
		settle()
		Expect(getSts().Spec.Template.Spec.Containers[0].Resources.Requests).NotTo(BeEmpty())
		By("the same image, written in the other field")
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image, c.Spec.Version = image(oldVersion), "" })
		settle()
		Expect(ownBackups()).To(BeEmpty())

		option(false)
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = image(newVersion) })
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(newVersion)))
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
		settle()
		Expect(ownBackups()).To(BeEmpty())
		Expect(getCluster().Status.LastCompletedImage).To(Equal(image(newVersion)))
	})

	It("records the image of a cluster from before this release, and takes a backup even without it", func() {
		startCluster(nil, "a")
		forget := func() {
			c := getCluster()
			c.Status.LastCompletedImage = ""
			Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		}
		forget()
		reconcileCluster()
		Expect(getCluster().Status.LastCompletedImage).To(Equal(image(oldVersion)))

		forget()
		setVersion(newVersion)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(oldVersion)))
		succeed(theBackup())
		settle()
		Expect(getCluster().Status.LastCompletedImage).To(Equal(image(newVersion)))
	})

	It("does not stop an upgrade that was under way when the operator was updated", func() {
		startCluster(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PreUpgradeBackup = false }, "a")
		setVersion(newVersion)
		for len(podImages()) < 2 {
			reconcileCluster()
			kubernetes(false)
		}
		c := getCluster()
		c.Status.LastCompletedImage = ""
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		option(true)
		setVersion(oldVersion)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(oldVersion)))
		Expect(ownBackups()).To(BeEmpty())
	})

	It("goes ahead of the Pending runs, after the one that is running, and keeps others out until the upgrade has started", func() {
		startCluster(nil, "a")
		running := userBackup("running")
		reconcileBackup(running)
		queued := userBackup("queued")
		reconcileBackup(queued)
		setVersion(newVersion)
		reconcileCluster()
		own := theBackup()
		reconcileBackup(own)
		Expect(phaseOf(own)).To(Equal(v1alpha1.PhasePending))
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Message).To(ContainSubstring(running), "what the backup itself waits for")

		expectWaiting := func(b string) {
			GinkgoHelper()
			reconcileBackup(b)
			Expect(phaseOf(b)).To(Equal(v1alpha1.PhasePending))
			cond := meta.FindStatusCondition(getBackup(b).Status.Conditions, v1alpha1.ConditionSucceeded)
			Expect(cond.Reason).To(Equal("WaitingForUpgrade"))
		}
		succeed(running)
		expectWaiting(queued)
		reconcileBackup(own)
		Expect(phaseOf(own)).To(Equal(v1alpha1.PhaseRunning))
		succeed(own)

		By("the backup has succeeded, and the cluster was not looked at yet")
		expectWaiting(queued)
		By("the template has changed, and the upgrade has not started yet")
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(newVersion)))
		Expect(getCluster().Status.Upgrade).To(BeNil())
		expectWaiting(queued)
		kubernetes(true)
		reconcileCluster()
		Expect(getCluster().Status.Upgrade).NotTo(BeNil())
		expectWaiting(queued)
		settle()
		succeed(queued)
	})

	It("lets no run claim the cluster that read it before the backup was wanted", func() {
		startCluster(nil, "a")
		stale := getCluster()
		setVersion(newVersion)
		reconcileCluster()
		_, err := br.claimRun(bg, stale, v1alpha1.RunRef{Kind: kindBackup, Name: "x", UID: "x"})
		Expect(apierrors.IsConflict(err)).To(BeTrue())
		Expect(br.claimRun(bg, getCluster(), v1alpha1.RunRef{Kind: kindRestore, Name: "x", UID: "x"})).To(BeFalse())
	})

	DescribeTable("pauses the upgrade when the backup fails, and the resume annotation takes one new backup", func(pauseOnFailure bool) {
		startCluster(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PauseOnFailure = &pauseOnFailure }, "a")
		setVersion(newVersion)
		reconcileCluster()
		first := theBackup()
		fail(first)
		for range 3 {
			reconcileCluster()
			expectPaused(first, "DatabasesFailed", resumeKey)
		}
		Expect(theBackup()).To(Equal(first), "no new attempt by itself")
		Expect(strings.Count(events(), "Warning UpgradePaused")).To(Equal(1))

		resume()
		reconcileCluster()
		Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey))
		Expect(ownBackups()).To(HaveLen(2))
		second := getCluster().Status.PreUpgrade.BackupName
		Expect(second).NotTo(Equal(first))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
		Expect(events()).To(ContainSubstring("Normal UpgradeResumed"))

		By("the annotation is used up")
		fail(second)
		reconcileCluster()
		reconcileCluster()
		expectPaused(second)
		Expect(ownBackups()).To(HaveLen(2))

		resume()
		reconcileCluster()
		succeed(getCluster().Status.PreUpgrade.BackupName)
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		expectQuiet()
	},
		Entry("with pauseOnFailure", true),
		Entry("without pauseOnFailure", false),
	)

	It("lets other runs go while it is paused, and the new attempt waits for the one that is running", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		fail(theBackup())
		reconcileCluster()
		other, queued := userBackup("other"), userBackup("queued")
		reconcileBackup(other)
		Expect(phaseOf(other)).To(Equal(v1alpha1.PhaseRunning))
		resume()
		reconcileCluster()
		own := getCluster().Status.PreUpgrade.BackupName
		reconcileBackup(own)
		Expect(phaseOf(own)).To(Equal(v1alpha1.PhasePending))
		succeed(other)
		reconcileBackup(queued)
		Expect(phaseOf(queued)).To(Equal(v1alpha1.PhasePending))
		succeed(own)
	})

	DescribeTable("pauses when the backup object is deleted, and does not create it again", func(running bool) {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		if running {
			reconcileBackup(b)
			Expect(k8sClient.Delete(bg, getBackup(b))).To(Succeed())
			reconcileCluster()
			expectPaused(b, "deleted")
			Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseRunning), "it still stops")
			return
		}
		Expect(k8sClient.Delete(bg, getBackup(b))).To(Succeed())
		for range 3 {
			reconcileCluster()
			expectPaused(b, "deleted", resumeKey)
		}
		Expect(ownBackups()).To(BeEmpty())
		resume()
		reconcileCluster()
		succeed(theBackup())
		settle()
		expectQuiet()
	},
		Entry("before it starts", false),
		Entry("while it runs", true),
	)

	It("says that the option has to be turned off when the server is too old to be backed up", func() {
		startCluster(nil, "a")
		fake.Versions[member(0)] = testVersion
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		reconcileCluster()
		expectPaused(b, "ServerTooOld", testVersion, "preUpgradeBackup to false")
		option(false)
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		expectQuiet()
	})

	It("upgrades a cluster without databases: there is nothing to back up", func() {
		startCluster(nil)
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		Expect(stsImage()).To(Equal(image(oldVersion)))
		reconcileBackup(b)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseFailed))
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		Expect(theBackup()).To(Equal(b))
		expectQuiet()
	})

	It("keeps the backup when the image changes again before the first pod is replaced", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		By("while the backup runs")
		setVersion(badVersion)
		reconcileCluster()
		Expect(getCluster().Status.PreUpgrade.Image).To(Equal(image(badVersion)))
		Expect(stsImage()).To(Equal(image(oldVersion)))
		succeed(b)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(badVersion)))

		By("after it succeeded")
		setVersion("27.4.1")
		reconcileCluster()
		Expect(stsImage()).To(Equal(image("27.4.1")))
		Expect(getCluster().Status.PreUpgrade.Image).To(Equal(image("27.4.1")))
		Expect(theBackup()).To(Equal(b))
		settle()
		Expect(theBackup()).To(Equal(b))
		Expect(podImages()).To(Equal([]string{image("27.4.1")}))
	})

	It("wants nothing any more when the image is set back to the running one", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		first := theBackup()
		reconcileBackup(first)
		setVersion(oldVersion)
		reconcileCluster()
		expectQuiet()
		succeed(first)
		reconcileCluster()
		expectQuiet()

		By("that backup does not count for a later upgrade")
		setVersion(newVersion)
		reconcileCluster()
		Expect(ownBackups()).To(HaveLen(2))
		second := getCluster().Status.PreUpgrade.BackupName
		Expect(second).NotTo(Equal(first))

		By("set back after a failure, with the resume annotation: it must not skip a later pause")
		fail(second)
		reconcileCluster()
		expectPaused(second)
		resume()
		setVersion(oldVersion)
		reconcileCluster()
		expectQuiet()
		Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey))

		By("set back after the template changed")
		setVersion(newVersion)
		reconcileCluster()
		succeed(getCluster().Status.PreUpgrade.BackupName)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(newVersion)))
		setVersion(oldVersion)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(oldVersion)))
		kubernetes(true)
		reconcileCluster()
		expectQuiet()

		By("set back when the operator stopped between the success and the change of the template")
		setVersion(newVersion)
		reconcileCluster()
		used := getCluster().Status.PreUpgrade.BackupName
		succeed(used)
		writesLeft = 1
		_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(MatchError(errStopped))
		writesLeft = -1
		startOperator()
		Expect(getCluster().Status.PreUpgrade.Phase).To(Equal("Ready"))
		Expect(stsImage()).To(Equal(image(oldVersion)))
		setVersion(oldVersion)
		reconcileCluster()
		expectQuiet()
		setVersion(badVersion)
		reconcileCluster()
		Expect(getCluster().Status.PreUpgrade.BackupName).NotTo(Equal(used))
		Expect(stsImage()).To(Equal(image(oldVersion)))
	})

	It("goes back to the last completed image without a backup while the new version is broken", func() {
		startCluster(nil, "a")
		b := beginUpgrade(false)
		now = now.Add(time.Hour)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"), "the new version does not get Ready")
		setVersion(oldVersion)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(oldVersion)))
		settle()
		Expect(podImages()).To(Equal([]string{image(oldVersion)}))
		Expect(theBackup()).To(Equal(b))
		Expect(getCluster().Status.LastCompletedImage).To(Equal(image(oldVersion)))
		expectQuiet()

		By("the next upgrade takes a new one")
		setVersion(badVersion)
		reconcileCluster()
		Expect(ownBackups()).To(HaveLen(2))
		Expect(stsImage()).To(Equal(image(oldVersion)))
	})

	It("goes on to a third image without a backup while the new version is broken", func() {
		startCluster(nil, "a")
		b := beginUpgrade(false)
		setVersion(badVersion)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(badVersion)))
		Expect(getCluster().Status.PreUpgrade.Image).To(Equal(image(badVersion)))
		Expect(getCluster().Status.PreUpgrade.BackupName).To(Equal(b), "the only state no other version has touched")
		settle()
		Expect(theBackup()).To(Equal(b))
		expectQuiet()
	})

	DescribeTable("releases the upgrade when the option is turned off", func(failed bool) {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		if failed {
			fail(b)
			reconcileCluster()
			expectPaused(b)
			resume()
		} else {
			reconcileBackup(b)
		}
		option(false)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(newVersion)))
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
		Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey), "it must not skip a later pause")
		if !failed {
			kubernetes(true)
			reconcileCluster()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForRun"))
			succeed(b)
		}
		settle()
		Expect(theBackup()).To(Equal(b))
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		expectQuiet()
	},
		Entry("while it waits", false),
		Entry("while it is paused", true),
	)

	It("does not touch an upgrade that is under way when the option is turned on", func() {
		startCluster(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PreUpgradeBackup = false }, "a")
		setVersion(newVersion)
		for len(podImages()) < 2 {
			reconcileCluster()
			kubernetes(true)
		}
		option(true)
		setVersion(badVersion)
		settle()
		Expect(podImages()).To(Equal([]string{image(badVersion)}))
		Expect(ownBackups()).To(BeEmpty())
		By("the next one is another upgrade")
		setVersion(newVersion)
		reconcileCluster()
		Expect(ownBackups()).To(HaveLen(1))
	})

	It("finishes a restart for another change first, or takes the backup while that one is paused", func() {
		startCluster(nil, "a")
		change(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("900Gi")}
		})
		for range 10 {
			reconcileCluster()
			kubernetes(false)
			if u := getCluster().Status.Upgrade; u != nil && u.Step == stepWaitReady {
				break
			}
		}
		reconcileCluster()
		Expect(getCluster().Status.Upgrade.Step).To(Equal(stepWaitReady))
		held := templateOf()
		change(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Version = newVersion
			c.Spec.Resources.Requests = nil
		})
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhasePending))
		Expect(condition(v1alpha1.ConditionUpgrading).Message).To(ContainSubstring(b))
		Expect(templateOf()).To(Equal(held))

		By("the backup gets time of its own after the restart has paused")
		now = now.Add(6 * time.Minute)
		reconcileCluster()
		now = now.Add(5 * time.Minute)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
		Expect(condition(v1alpha1.ConditionUpgrading).Message).To(ContainSubstring(b))
		Expect(getCluster().Status.PreUpgrade.Phase).To(Equal(v1alpha1.PreUpgradeBackup))
		other := userBackup("other")
		reconcileBackup(other)
		Expect(phaseOf(other)).To(Equal(v1alpha1.PhasePending), "the paused restart lets runs go, the wanted backup does not")

		By("the annotation belongs to the backup when that one failed")
		fail(b)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionDegraded).Message).To(ContainSubstring(b))
		resume()
		reconcileCluster()
		Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"), "the restart itself stays paused")
		succeed(getCluster().Status.PreUpgrade.BackupName)
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		expectQuiet()
	})

	It("waits for the permission to upgrade two members before it takes the backup", func() {
		startCluster(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 }, "a")
		setVersion(newVersion)
		for range 3 {
			reconcileCluster()
		}
		Expect(ownBackups()).To(BeEmpty(), "it would be old when the upgrade starts, and keep other runs out until then")
		Expect(stsImage()).To(Equal(image(oldVersion)))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("NeedsThreeMembers"))
		other := userBackup("other")
		succeed(other)

		change(func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = map[string]string{allowKey: annotationOn} })
		reconcileCluster()
		succeed(theBackup())
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		Expect(getCluster().Annotations).NotTo(HaveKey(allowKey))
		expectQuiet()
	})

	It("looks after the cluster and says why when the backup cannot be created", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		createError = apierrors.NewForbidden(v1alpha1.SchemeGroupVersion.WithResource("arcadedbbackups").GroupResource(), "x", errors.New("exceeded quota"))
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
		_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(MatchError(ContainSubstring("exceeded quota")))
		Expect(stsImage()).To(Equal(image(oldVersion)))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		Expect(condition(v1alpha1.ConditionUpgrading).Message).To(ContainSubstring("exceeded quota"))
		stored := getCluster().Status.PreUpgrade.BackupName
		createError = nil
		reconcileCluster()
		Expect(theBackup()).To(Equal(stored))
	})

	It("does not take an object of somebody else for its backup", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		createError = errors.New("not now")
		_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(HaveOccurred())
		createError = nil
		taken := getCluster().Status.PreUpgrade.BackupName
		Expect(k8sClient.Create(bg, &v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: taken, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: name}})).To(Succeed())
		reconcileCluster()
		expectPaused(taken, "does not belong to this cluster")
		resume()
		reconcileCluster()
		Expect(theBackup()).NotTo(Equal(taken))
	})

	It("keeps the old image when somebody deletes the StatefulSet meanwhile", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		Expect(k8sClient.Delete(bg, getSts())).To(Succeed())
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(oldVersion)))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
	})

	// loseQuorum makes the two followers stop answering; the returned function brings them back.
	loseQuorum := func() func() {
		fake.Lock()
		defer fake.Unlock()
		for _, i := range []int{1, 2} {
			fake.Errors[member(i)] = errors.New("connection refused")
		}
		return func() {
			fake.Lock()
			defer fake.Unlock()
			clear(fake.Errors)
		}
	}
	expectNotStarted := func(b, why string) {
		GinkgoHelper()
		expectPaused(b+" did not start within 10m0s", why, resumeKey, "preUpgradeBackup to false")
		Expect(getCluster().Status.PreUpgrade.Phase).To(Equal(v1alpha1.PreUpgradePaused))
	}

	It("pauses when the worker of the backup does not start, and takes another backup on resume", func() {
		now = time.Now().Truncate(time.Second)
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseRunning))
		j := jobOf(b)
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: j.Name + "-pod", Namespace: testNamespace, Labels: j.Spec.Template.Labels}, Spec: j.Spec.Template.Spec}
		p.Spec.NodeName = testNode
		Expect(k8sClient.Create(bg, p)).To(Succeed())
		p.Status.Phase = corev1.PodPending
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: resources.WorkerContainerName, State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: containerCreating}}}}
		Expect(k8sClient.Status().Update(bg, p)).To(Succeed())

		By("upgradePolicy.stepTimeout is about a backup that waits for its turn: this one has the cluster")
		now = j.CreationTimestamp.Add(11 * time.Minute)
		reconcileBackup(b)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
		Expect(condition(v1alpha1.ConditionUpgrading).Message).To(ContainSubstring("s3-keys"))

		now = j.CreationTimestamp.Add(15*time.Minute + time.Second)
		reconcileBackup(b)
		startOperator()
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"), "the worker is not gone yet")
		Expect(k8sClient.Delete(bg, p, client.GracePeriodSeconds(0))).To(Succeed())
		j = jobOf(b)
		Expect(j.DeletionTimestamp).NotTo(BeNil())
		j.Finalizers = nil
		Expect(k8sClient.Update(bg, j)).To(Succeed())
		reconcileBackup(b)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseFailed))
		reconcileCluster()
		expectPaused(b+" ended Failed (WorkerNotStarted", "s3-keys", resumeKey+"=\"true\" to take another one")
		Expect(getCluster().Status.PreUpgrade.NotStarted).To(BeFalse(), "it is over: nothing is left to wait for")
		Expect(getCluster().Status.ActiveRun).To(BeNil())

		resume()
		reconcileCluster()
		second := getCluster().Status.PreUpgrade.BackupName
		Expect(second).NotTo(Equal(b))
		succeed(second)
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		expectQuiet()
	})

	It("pauses when the backup does not start because the cluster is not Available, and goes on when it starts after all", func() {
		startCluster(nil, "a")
		comeBack := loseQuorum()
		reconcileCluster()
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		now = start.Add(10 * time.Minute)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
		now = now.Add(time.Second)
		for range 3 {
			reconcileCluster()
			expectNotStarted(b, "to be Available")
		}

		By("resuming waits once more for the same backup")
		resume()
		reconcileCluster()
		Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
		Expect(theBackup()).To(Equal(b))
		now = now.Add(10*time.Minute + time.Second)
		reconcileCluster()
		expectNotStarted(b, "to be Available")

		By("the cluster recovers: the claim of the backup ends the pause and keeps other runs out")
		comeBack()
		reconcileCluster()
		expectNotStarted(b, "to be Available")
		reconcileBackup(b)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseRunning))
		Expect(getCluster().Status.PreUpgrade.Phase).To(Equal(v1alpha1.PreUpgradeBackup))
		succeed(b)
		other := userBackup("other")
		reconcileBackup(other)
		Expect(phaseOf(other)).To(Equal(v1alpha1.PhasePending))
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		Expect(ownBackups()).To(Equal([]string{b}))
		expectQuiet()
	})

	It("takes a new backup on resume when the one that did not start was deleted or failed since", func() {
		startCluster(nil, "a")
		comeBack := loseQuorum()
		reconcileCluster()
		setVersion(newVersion)
		reconcileCluster()
		first := theBackup()
		reconcileBackup(first)
		now = now.Add(11 * time.Minute)
		reconcileCluster()
		expectNotStarted(first, "to be Available")
		Expect(k8sClient.Delete(bg, getBackup(first))).To(Succeed())
		reconcileBackup(first)
		resume()
		reconcileCluster()
		second := theBackup()
		Expect(second).NotTo(Equal(first))

		reconcileBackup(second)
		now = now.Add(11 * time.Minute)
		reconcileCluster()
		expectNotStarted(second, "to be Available")
		comeBack()
		fake.Versions[member(0)] = testVersion
		reconcileCluster()
		reconcileBackup(second)
		reconcileCluster()
		expectPaused(second, "ServerTooOld")
	})

	It("pauses when the backup cannot be created, and resuming tries again under the same name", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		createError = apierrors.NewForbidden(v1alpha1.SchemeGroupVersion.WithResource("arcadedbbackups").GroupResource(), "x", errors.New("exceeded quota"))
		_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(MatchError(ContainSubstring("exceeded quota")))
		b := getCluster().Status.PreUpgrade.BackupName
		now = now.Add(10*time.Minute + time.Second)
		for range 3 {
			reconcileCluster()
			expectNotStarted(b, "exceeded quota")
		}
		createError = nil
		reconcileCluster()
		Expect(ownBackups()).To(BeEmpty(), "nothing is created while it is paused")
		resume()
		reconcileCluster()
		Expect(theBackup()).To(Equal(b))
		succeed(b)
		settle()
		expectQuiet()
	})

	It("says how a new cluster with a wrong image gets the right one", func() {
		Expect(k8sClient.Create(bg, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-root", Namespace: testNamespace},
			StringData: map[string]string{resources.RootPasswordKey: testPassword},
		})).To(Succeed())
		Expect(k8sClient.Create(bg, &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBClusterSpec{Version: oldVersion, Replicas: 3, CredentialsSecret: name + "-root",
				Backup:        &v1alpha1.BackupDefaults{Destination: v1alpha1.S3Destination{Bucket: "first-image", CredentialsSecretRef: "s3-keys"}},
				UpgradePolicy: v1alpha1.UpgradePolicy{PreUpgradeBackup: true}},
		})).To(Succeed())
		reconcileCluster()
		kubernetes(false)
		reconcileCluster()
		Expect(getCluster().Status.LastCompletedImage).To(BeEmpty())
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		now = now.Add(10*time.Minute + time.Second)
		reconcileCluster()
		expectNotStarted(b, "to be Available")
		option(false)
		reconcileCluster()
		Expect(stsImage()).To(Equal(image(newVersion)))
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
	})

	It("pauses when a stuck restart without pauseOnFailure keeps the backup from starting", func() {
		startCluster(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PauseOnFailure = new(false) }, "a")
		change(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("900Gi")}
		})
		for range 10 {
			reconcileCluster()
			kubernetes(false)
			if u := getCluster().Status.Upgrade; u != nil && u.Step == stepWaitReady {
				break
			}
		}
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		for range 10 {
			now = now.Add(4 * time.Minute)
			reconcileCluster()
		}
		deg := condition(v1alpha1.ConditionDegraded)
		Expect(deg.Reason).To(Equal("UpgradePaused"))
		Expect(deg.Message).To(And(ContainSubstring(b+" did not start within 10m0s"), ContainSubstring("preUpgradeBackup to false")))
		Expect(stsImage()).To(Equal(image(oldVersion)))
	})

	It("does not pause while another run or a scale-down is at work, and does not write each time it looks", func() {
		startCluster(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 }, "a")
		other := userBackup("long")
		reconcileBackup(other)
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		reconcileCluster()
		before := getCluster().ResourceVersion
		for range 4 {
			now = now.Add(time.Minute)
			reconcileCluster()
		}
		Expect(getCluster().ResourceVersion).To(Equal(before))
		for range 20 {
			now = now.Add(3 * time.Minute)
			reconcileCluster()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
		}

		By("a scale-down wanted together with the backup goes first")
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 4 })
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionProgressing).Reason).To(Equal("WaitingForRun"))
		succeed(other)
		reconcileBackup(b)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhasePending))
		reconcileCluster()
		Expect(getCluster().Status.ScaleDown).NotTo(BeNil())
		// No peer is listed as gone in this fixture, so the scale-down stays at work until the peers say so.
		for range 10 {
			now = now.Add(3 * time.Minute)
			reconcileCluster()
			Expect(getCluster().Status.ScaleDown).NotTo(BeNil())
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
			reconcileBackup(b)
			Expect(phaseOf(b)).To(Equal(v1alpha1.PhasePending))
		}
		Expect(stsImage()).To(Equal(image(oldVersion)))

		By("the scale-down ends, and the backup starts")
		fake.Lock()
		for i := range 4 {
			fake.Members[member(0)].Peers = append(fake.Members[member(0)].Peers, arcade.Peer{ID: member(i), Address: member(i) + ".headless:2434"})
		}
		delete(fake.Members, member(4))
		fake.Unlock()
		for range 10 {
			reconcileCluster()
			if getCluster().Status.ScaleDown == nil {
				break
			}
		}
		Expect(*getSts().Spec.Replicas).To(Equal(int32(4)))
		Expect(k8sClient.Delete(bg, getPod(4), client.GracePeriodSeconds(0))).To(Succeed())
		reconcileCluster()
		Expect(getCluster().Status.PreUpgrade.Phase).To(Equal(v1alpha1.PreUpgradeBackup))
		succeed(b)
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
	})

	DescribeTable("lets other runs go while the upgrade waits for the permission to restart two members", func(scaled bool) {
		startCluster(func(c *v1alpha1.ArcadeDBCluster) {
			if !scaled {
				c.Spec.Replicas = 2
				c.Annotations = map[string]string{allowKey: annotationOn}
			}
		}, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		succeed(b)
		if scaled {
			change(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
			fake.Lock()
			for i := range 2 {
				fake.Members[member(0)].Peers = append(fake.Members[member(0)].Peers, arcade.Peer{ID: member(i), Address: member(i) + ".headless:2434"})
			}
			fake.Unlock()
			for range 10 {
				reconcileCluster()
			}
			Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
			Expect(k8sClient.Delete(bg, getPod(2), client.GracePeriodSeconds(0))).To(Succeed())
			fake.Lock()
			delete(fake.Members, member(2))
			fake.Unlock()
		} else {
			change(func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = nil })
		}
		reconcileCluster()
		kubernetes(true)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("NeedsThreeMembers"))
		Expect(getCluster().Status.PreUpgrade.Phase).To(Equal(v1alpha1.PreUpgradeReady))
		first := userBackup("first")
		succeed(first)

		By("with the permission, a claim and the start still exclude each other")
		second := userBackup("second")
		reconcileBackup(second)
		Expect(phaseOf(second)).To(Equal(v1alpha1.PhaseRunning))
		change(func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = map[string]string{allowKey: annotationOn} })
		reconcileCluster()
		Expect(getCluster().Status.Upgrade).To(BeNil())
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForRun"))
		third := userBackup("third")
		succeed(second)
		reconcileBackup(third)
		Expect(phaseOf(third)).To(Equal(v1alpha1.PhasePending))
		stale := getCluster()
		reconcileCluster()
		Expect(getCluster().Status.Upgrade).NotTo(BeNil())
		stale.Status.Conditions = nil
		stale.Status.PreUpgrade = nil
		_, err := br.claimRun(bg, stale, v1alpha1.RunRef{Kind: kindBackup, Name: "x", UID: "x"})
		Expect(apierrors.IsConflict(err)).To(BeTrue())
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
		expectQuiet()
	},
		Entry("after the annotation was removed", false),
		Entry("after a scale-down to two", true),
	)

	It("holds the pause when the resume annotation was set while the backup was still at work", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		resume()
		reconcileCluster()
		Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey))
		fail(b)
		for range 3 {
			reconcileCluster()
			expectPaused(b)
		}
		Expect(theBackup()).To(Equal(b))
	})

	It("keeps the old image of a cluster that never recorded one when somebody deletes the StatefulSet", func() {
		startCluster(nil, "a")
		c := getCluster()
		c.Status.LastCompletedImage = ""
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		for _, paused := range []bool{false, true} {
			if paused {
				fail(b)
				reconcileCluster()
				expectPaused(b)
			}
			Expect(getCluster().Status.LastCompletedImage).To(BeEmpty())
			Expect(k8sClient.Delete(bg, getSts())).To(Succeed())
			reconcileCluster()
			Expect(stsImage()).To(Equal(image(oldVersion)))
			Expect(getCluster().Status.PreUpgrade.BackupName).To(Equal(b))
		}
	})

	It("makes one backup per attempt whichever of its status writes is stale", func() {
		startCluster(nil, "a")
		total := 0
		versions := []string{newVersion, badVersion}
		for n := 1; ; n++ {
			By(fmt.Sprintf("a conflict on write %d of each phase", n))
			staleHit = false
			stale := func() { staleAt = n }
			setVersion(versions[n%2])
			stale()
			reconcileCluster()
			total++
			Expect(ownBackups()).To(HaveLen(total))
			first := getCluster().Status.PreUpgrade.BackupName
			staleAt = 0
			fail(first)
			stale()
			reconcileCluster()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
			resume()
			stale()
			reconcileCluster()
			total++
			Expect(ownBackups()).To(HaveLen(total))
			Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey))
			second := getCluster().Status.PreUpgrade.BackupName
			Expect(second).NotTo(Equal(first))
			staleAt = 0
			succeed(second)
			stale()
			reconcileCluster()
			Expect(stsImage()).To(Equal(image(versions[n%2])))
			staleAt = 0
			settle()
			Expect(ownBackups()).To(HaveLen(total))
			expectQuiet()
			if !staleHit {
				Expect(n).To(BeNumerically(">", 2))
				return
			}
			Expect(n).To(BeNumerically("<", 20))
		}
	})

	// claim writes the claim of the backup without its start, as when the operator stops between the two.
	claim := func(b string) {
		GinkgoHelper()
		claimed, err := br.claimRun(bg, getCluster(), v1alpha1.RunRef{Kind: kindBackup, Name: b, UID: getBackup(b).UID})
		Expect(err).NotTo(HaveOccurred())
		Expect(claimed).To(BeTrue())
	}

	It("does not pause while the backup holds the claim and its start is not recorded yet", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		claim(b)
		for range 3 {
			now = now.Add(11 * time.Minute)
			reconcileCluster()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
			Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
		}
		succeed(b)
		other := userBackup("other")
		reconcileBackup(other)
		Expect(phaseOf(other)).To(Equal(v1alpha1.PhasePending))
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
	})

	It("gives the backup its time after the operator was away for long", func() {
		startCluster(nil, "a")
		comeBack := loseQuorum()
		reconcileCluster()
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		now = now.Add(time.Hour)
		startOperator()
		reconcileCluster()
		before := getCluster().ResourceVersion
		now = now.Add(10 * time.Minute)
		reconcileCluster()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForBackup"))
		Expect(getCluster().ResourceVersion).To(Equal(before), "no write on every look")
		reconcileBackup(b)
		now = now.Add(time.Second)
		reconcileCluster()
		expectNotStarted(b, "to be Available")
		startOperator()
		reconcileCluster()
		expectNotStarted(b, "to be Available")
		comeBack()
		reconcileCluster()
		succeed(b)
		settle()
		expectQuiet()
	})

	// The two ways in which the backup is not wanted any more.
	optionOff := func() { option(false) }
	setBack := func() { setVersion(oldVersion) }

	DescribeTable("deletes a backup that never started when it is not wanted any more", func(unwant func(), paused bool) {
		startCluster(nil, "a")
		comeBack := loseQuorum()
		reconcileCluster()
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		reconcileBackup(b)
		Expect(phaseOf(b)).To(Equal(v1alpha1.PhasePending))
		if paused {
			now = now.Add(11 * time.Minute)
			reconcileCluster()
			expectNotStarted(b, "to be Available")
		}
		events()
		unwant()
		reconcileCluster()
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
		Expect(events()).To(ContainSubstring("Deleted backup " + b))
		reconcileBackup(b)
		Expect(ownBackups()).To(BeEmpty())
		comeBack()
		settle()
		expectQuiet()
	},
		Entry("option off while it waits", optionOff, false),
		Entry("option off while it is paused", optionOff, true),
		Entry("image set back while it waits", setBack, false),
		Entry("image set back while it is paused", setBack, true),
	)

	DescribeTable("keeps a backup that starts at the moment it is not wanted any more", func(unwant func()) {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		tried := false
		beforeDelete = func() {
			tried = true
			reconcileBackup(b)
			Expect(phaseOf(b)).To(Equal(v1alpha1.PhaseRunning))
		}
		unwant()
		reconcileCluster()
		Expect(tried).To(BeTrue())
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
		Expect(getBackup(b).DeletionTimestamp).To(BeNil())
		succeed(b)
		settle()
		Expect(theBackup()).To(Equal(b))
		expectQuiet()
	},
		Entry("option off", optionOff),
		Entry("image set back", setBack),
	)

	It("leaves no claim behind when only the claim was written before the backup was deleted", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		Expect(br.patchFinalizer(bg, getBackup(b), controllerutil.AddFinalizer)).To(Succeed())
		beforeDelete = func() { claim(b) }
		option(false)
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())
		reconcileBackup(b)
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(ownBackups()).To(BeEmpty())
		settle()
		Expect(podImages()).To(Equal([]string{image(newVersion)}))
	})

	It("keeps a backup that holds the claim when it is not wanted any more", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		claim(b)
		option(false)
		reconcileCluster()
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
		succeed(b)
		settle()
		Expect(theBackup()).To(Equal(b))
	})

	It("does not delete a backup that does not belong to the cluster", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := getBackup(theBackup())
		owned := b.DeepCopy()
		b.OwnerReferences = nil
		Expect(k8sClient.Patch(bg, b, client.MergeFrom(owned))).To(Succeed())
		option(false)
		reconcileCluster()
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
		Expect(getBackup(b.Name).DeletionTimestamp).To(BeNil())
	})

	It("releases the upgrade also when the backup cannot be deleted", func() {
		startCluster(nil, "a")
		setVersion(newVersion)
		reconcileCluster()
		b := theBackup()
		deleteError = errors.New("no deletions today")
		option(false)
		_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(MatchError(And(ContainSubstring(b), ContainSubstring("no deletions today"))))
		Expect(stsImage()).To(Equal(image(newVersion)))
		Expect(getCluster().Status.PreUpgrade).To(BeNil())
	})

	// The operator stops after each of its writes in turn, and another one goes on.
	It("makes one backup per attempt wherever the operator is restarted", func() {
		startCluster(nil, "a")
		// untilStopped reconciles with a limited number of writes, then restarts, and reports whether the limit was hit.
		untilStopped := func(writes int) bool {
			writesLeft = writes
			stopped := false
			for range 6 {
				_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
				stopped = stopped || errors.Is(err, errStopped)
				if err != nil && !errors.Is(err, errStopped) {
					Fail(err.Error())
				}
			}
			writesLeft = -1
			startOperator()
			return stopped
		}
		versions := []string{newVersion, badVersion}
		total, previous := 0, ""
		for n := 0; ; n++ {
			By(fmt.Sprintf("a stop after %d writes", n))
			from := stsImage()
			setVersion(versions[n%2])
			stopped := untilStopped(n)
			reconcileCluster()
			total++
			Expect(ownBackups()).To(HaveLen(total), "the first attempt")
			first := getCluster().Status.PreUpgrade.BackupName
			Expect(first).NotTo(Equal(previous))
			fail(first)

			stopped = untilStopped(n) || stopped
			reconcileCluster()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
			Expect(ownBackups()).To(HaveLen(total))

			resume()
			stopped = untilStopped(n) || stopped
			reconcileCluster()
			total++
			Expect(ownBackups()).To(HaveLen(total), "the second attempt")
			Expect(getCluster().Annotations).NotTo(HaveKey(resumeKey))
			second := getCluster().Status.PreUpgrade.BackupName
			fail(second)
			reconcileCluster()
			reconcileCluster()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"), "the annotation does not skip this pause")
			Expect(ownBackups()).To(HaveLen(total))
			Expect(stsImage()).To(Equal(from))

			resume()
			reconcileCluster()
			total++
			previous = getCluster().Status.PreUpgrade.BackupName
			succeed(previous)
			stopped = untilStopped(n) || stopped
			settle()
			Expect(ownBackups()).To(HaveLen(total))
			Expect(podImages()).To(Equal([]string{image(versions[n%2])}))
			expectQuiet()
			if !stopped {
				Expect(n).To(BeNumerically(">", 3), "the limit was never hit: the test stops nothing")
				return
			}
			Expect(n).To(BeNumerically("<", 30))
		}
	})
})
