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
	"maps"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/security"
)

// deleteRecorder logs every pod the reconciler deletes, and notes a delete of
// the pod the fake cluster reports as leader at that moment.
type deleteRecorder struct {
	recordingClient
	leaderOf func() string
	violated *[]string
	// refusal, when it is set, is the answer to every delete.
	refusal *error
}

func (d deleteRecorder) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if *d.refusal != nil {
		return *d.refusal
	}
	if _, ok := obj.(*corev1.Pod); ok && d.leaderOf() == obj.GetName() {
		*d.violated = append(*d.violated, obj.GetName())
	}
	if err := d.recordingClient.Delete(ctx, obj, opts...); err != nil {
		return err
	}
	if _, ok := obj.(*corev1.Pod); ok {
		d.log.add("delete:" + obj.GetName())
	}
	return nil
}

var _ = Describe("ArcadeDBCluster upgrade", func() {
	var (
		name      string
		fake      *arcade.Fake
		rec       *record.FakeRecorder
		r         *ArcadeDBClusterReconciler
		key       types.NamespacedName
		log       *scaleLog
		conflicts int
		violated  []string
		refusal   error
		now       time.Time
	)
	bg := context.Background()
	start := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	pod := func(i int) string { return fmt.Sprintf("%s-%d", name, i) }
	// resumeKey spells the annotation out, so a renamed constant fails here.
	const resumeKey = "arcadedb.com/resume-upgrade"
	resumeAnnotation := func(v string) map[string]string { return map[string]string{resumeKey: v} }
	const revLabel = "controller-revision-hash"

	// fakeLeader is the pod the fake cluster says leads.
	fakeLeader := func() string {
		fake.Lock()
		defer fake.Unlock()
		for ep, m := range fake.Members {
			if m.IsLeader {
				return ep
			}
		}
		return ""
	}

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("t7-%d", seq)
		key = types.NamespacedName{Namespace: testNamespace, Name: name}
		fake = arcade.NewFake()
		rec = record.NewFakeRecorder(1000)
		log = &scaleLog{}
		conflicts = 0
		violated = nil
		refusal = nil
		now = start
		r = &ArcadeDBClusterReconciler{
			Client: deleteRecorder{recordingClient: recordingClient{Client: k8sClient, log: log, conflicts: &conflicts},
				leaderOf: fakeLeader, violated: &violated, refusal: &refusal},
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
			Recorder:  rec,
			Arcade:    func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return fake, nil },
			Endpoint:  testEndpoint,
			Now:       func() time.Time { return now },
		}
	})

	get := func() *v1alpha1.ArcadeDBCluster {
		c := &v1alpha1.ArcadeDBCluster{}
		Expect(k8sClient.Get(bg, key, c)).To(Succeed())
		return c
	}
	getSts := func() *appsv1.StatefulSet {
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(bg, key, sts)).To(Succeed())
		return sts
	}
	getPod := func(i int) *corev1.Pod {
		p := &corev1.Pod{}
		err := k8sClient.Get(bg, types.NamespacedName{Namespace: testNamespace, Name: pod(i)}, p)
		if apierrors.IsNotFound(err) {
			return nil
		}
		Expect(err).NotTo(HaveOccurred())
		return p
	}
	reconcileOnce := func() {
		_, err := r.Reconcile(bg, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
	}
	events := func() []string {
		var out []string
		for {
			select {
			case e := <-rec.Events:
				out = append(out, e)
			default:
				return out
			}
		}
	}
	condition := func(t string) *metav1.Condition {
		return meta.FindStatusCondition(get().Status.Conditions, t)
	}
	setPodReady := func(p *corev1.Pod, ready bool) {
		s := corev1.ConditionFalse
		if ready {
			s = corev1.ConditionTrue
		}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: s}}
		Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
	}
	// createPod creates the pod of ordinal i on revision rev, as the StatefulSet controller would.
	createPod := func(i int, rev string, ready bool) {
		c := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: name}}
		labels := maps.Clone(resources.Labels(c))
		labels[revLabel] = rev
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: pod(i), Namespace: testNamespace, Labels: labels},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: resources.ContainerName, Image: testImage}}},
		}
		Expect(k8sClient.Create(bg, p)).To(Succeed())
		setPodReady(p, ready)
	}
	deletePod := func(i int) {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod(i), Namespace: testNamespace}}
		Expect(client.IgnoreNotFound(k8sClient.Delete(bg, p, client.GracePeriodSeconds(0)))).To(Succeed())
		Eventually(func() *corev1.Pod { return getPod(i) }).Should(BeNil())
	}
	setMembers := func(leader int, ordinals ...int) {
		fake.Lock()
		defer fake.Unlock()
		fake.Members = map[string]*arcade.Member{}
		for _, i := range ordinals {
			fake.Members[pod(i)] = &arcade.Member{PeerID: pod(i), IsLeader: i == leader, LeaderID: pod(leader), Capabilities: []string{"raft"}}
		}
	}
	moveLeader := func(to string) {
		fake.Lock()
		defer fake.Unlock()
		for ep, m := range fake.Members {
			m.LeaderID = to
			m.IsLeader = ep == to
		}
	}
	setLag := func(i int, lag int64) {
		fake.Lock()
		defer fake.Unlock()
		m := fake.Members[pod(i)]
		m.AppliedIndex, m.LeaderCommitIndex = 100, 100+lag
	}
	// simulate plays the Raft group: a transfer moves the leader to its target.
	simulate := func() {
		fake.OnCall = func(call string) {
			log.add(call)
			if strings.HasPrefix(call, "transfer:") {
				moveLeader(call[strings.Index(call, "->")+2:])
			}
		}
	}
	// setStsStatus plays the StatefulSet controller: rev is the update revision,
	// observed whether the controller has seen the current generation.
	setStsStatus := func(rev string, observed bool) {
		sts := getSts()
		sts.Status.UpdateRevision = rev
		sts.Status.Replicas = *sts.Spec.Replicas
		sts.Status.ObservedGeneration = sts.Generation
		if !observed {
			sts.Status.ObservedGeneration = sts.Generation - 1
		}
		Expect(k8sClient.Status().Update(bg, sts)).To(Succeed())
	}
	setUpdateRevision := func(rev string) { setStsStatus(rev, true) }
	// stepSamples is the number of upgrade_step_seconds observations for step.
	stepSamples := func(step string) uint64 {
		m := &dto.Metric{}
		Expect(upgradeStepSeconds.WithLabelValues(step).(prometheus.Metric).Write(m)).To(Succeed())
		return m.GetHistogram().GetSampleCount()
	}
	// restartMissing recreates every missing pod below the replica count on the
	// StatefulSet's update revision, Ready, as the StatefulSet controller and kubelet would.
	restartMissing := func() {
		sts := getSts()
		for i := range int(*sts.Spec.Replicas) {
			if getPod(i) == nil {
				createPod(i, sts.Status.UpdateRevision, true)
			}
		}
	}
	startCluster := func(replicas int32, leader int, mutate func(c *v1alpha1.ArcadeDBCluster)) {
		Expect(k8sClient.Create(bg, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-root", Namespace: testNamespace},
			StringData: map[string]string{resources.RootPasswordKey: "pw"},
		})).To(Succeed())
		c := &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
			Spec:       v1alpha1.ArcadeDBClusterSpec{Version: testVersion, Replicas: replicas, CredentialsSecret: name + "-root"},
		}
		if mutate != nil {
			mutate(c)
		}
		Expect(k8sClient.Create(bg, c)).To(Succeed())
		reconcileOnce()
		setUpdateRevision("rev-1")
		ords := make([]int, 0, replicas)
		for i := range int(replicas) {
			createPod(i, "rev-1", true)
			ords = append(ords, i)
		}
		setMembers(leader, ords...)
		simulate()
		reconcileOnce()
		Expect(get().Status.Leader).To(Equal(pod(leader)))
		Expect(meta.IsStatusConditionTrue(get().Status.Conditions, v1alpha1.ConditionAvailable)).To(BeTrue())
		Expect(get().Status.Upgrade).To(BeNil())
		events()
	}
	deletes := func() []string {
		var out []string
		for _, e := range log.snapshot() {
			if strings.HasPrefix(e, "delete:") {
				out = append(out, e)
			}
		}
		return out
	}
	// allAt reports whether every pod below the replica count exists on rev.
	allAt := func(rev string) bool {
		for i := range int(*getSts().Spec.Replicas) {
			p := getPod(i)
			if p == nil || p.Labels[revLabel] != rev {
				return false
			}
		}
		return true
	}
	// drive reconciles until the upgrade to the current update revision is over, restarting deleted pods in between.
	drive := func(limit int) {
		for range limit {
			reconcileOnce()
			restartMissing()
			if get().Status.Upgrade == nil && allAt(getSts().Status.UpdateRevision) {
				return
			}
		}
		Fail(fmt.Sprintf("upgrade did not finish: %+v %v", get().Status.Upgrade, log.snapshot()))
	}

	It("upgrades the followers highest ordinal first and the leader last, with one leader change (TestUpgradeOneLeaderChange)", func() {
		startCluster(3, 1, nil)
		transfers := testutil.ToFloat64(actionsTotal.WithLabelValues("transfer_leader"))
		upgrades := testutil.ToFloat64(actionsTotal.WithLabelValues("upgrade_pod"))
		waitSamples, transferSamples := stepSamples(stepWaitReady), stepSamples(stepTransferLeader)

		setUpdateRevision("rev-2")
		drive(30)

		Expect(log.snapshot()).To(Equal([]string{
			"delete:" + pod(2),
			"delete:" + pod(0),
			"transfer:" + pod(1) + "->" + pod(0),
			"delete:" + pod(1),
		}))
		Expect(fake.CallsSnapshot()).To(HaveLen(1))
		Expect(violated).To(BeEmpty(), "never delete the pod that leads")
		c := get()
		Expect(c.Status.Upgrade).To(BeNil())
		Expect(c.Status.Leader).To(Equal(pod(0)))
		up := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
		Expect(up).NotTo(BeNil())
		Expect(up.Status).To(Equal(metav1.ConditionFalse))
		Expect(up.Reason).To(Equal("AsExpected"))
		ev := strings.Join(events(), "|")
		for _, reason := range []string{"Normal UpgradeStarted", "Normal UpgradePod", "Normal TransferLeader", "Normal UpgradeComplete"} {
			Expect(ev).To(ContainSubstring(reason))
		}
		Expect(strings.Count(ev, "Normal TransferLeader")).To(Equal(1))
		Expect(strings.Count(ev, "Normal UpgradePod")).To(Equal(3))
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("transfer_leader")) - transfers).To(Equal(1.0))
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("upgrade_pod")) - upgrades).To(Equal(3.0))
		Expect(stepSamples(stepWaitReady) - waitSamples).To(Equal(uint64(3)))
		Expect(stepSamples(stepTransferLeader) - transferSamples).To(Equal(uint64(1)))
	})

	It("never deletes a follower the election made leader (TestLeaderMovedByElectionIsNeverDeleted)", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce() // records the start
		Expect(get().Status.Upgrade).NotTo(BeNil())
		Expect(deletes()).To(BeEmpty())

		By("pod-2, next in line, wins an election before its deletion")
		moveLeader(pod(2))
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(1)}))
		Expect(getPod(2)).NotTo(BeNil())

		drive(30)
		Expect(violated).To(BeEmpty())
		Expect(deletes()).To(Equal([]string{"delete:" + pod(1), "delete:" + pod(0), "delete:" + pod(2)}))
		Expect(fake.CallsSnapshot()).To(HaveLen(1))
	})

	It("waits for the upgraded member to catch up before the next deletion (TestWaitsForCatchUp)", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		restartMissing()
		setLag(2, 50)

		for range 3 {
			reconcileOnce()
		}
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		u := get().Status.Upgrade
		Expect(u.Step).To(Equal(stepWaitReady))
		Expect(u.CurrentPod).To(Equal(pod(2)))

		By("a member without capabilities is not done either")
		setLag(2, 0)
		fake.Lock()
		fake.Members[pod(2)].Capabilities = nil
		fake.Unlock()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))

		fake.Lock()
		fake.Members[pod(2)].Capabilities = []string{"raft"}
		fake.Unlock()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0)}))
	})

	It("pauses a step past its timeout until the resume annotation (TestStepTimeoutPauses)", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		events()

		By("pod-2 does not come back within the step timeout")
		now = now.Add(10*time.Minute + time.Second)
		reconcileOnce()
		deg := condition(v1alpha1.ConditionDegraded)
		Expect(deg.Status).To(Equal(metav1.ConditionTrue))
		Expect(deg.Reason).To(Equal("UpgradePaused"))
		up := condition(v1alpha1.ConditionUpgrading)
		Expect(up.Status).To(Equal(metav1.ConditionTrue))
		Expect(up.Reason).To(Equal("Paused"))
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Warning"))

		By("no further deletes, even once the pod is back")
		restartMissing()
		for range 3 {
			reconcileOnce()
		}
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))

		By("the resume annotation lets it continue")
		c := get()
		c.Annotations = resumeAnnotation(annotationOn)
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		reconcileOnce()
		Expect(get().Annotations).NotTo(HaveKey(resumeKey))
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Normal UpgradeResumed"))
		drive(30)
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0), "delete:" + pod(1)}))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
	})

	It("moves on past a timed-out step without pauseOnFailure, still gated by the majority", func() {
		startCluster(3, 1, func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.UpgradePolicy.PauseOnFailure = new(false)
		})
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))

		now = now.Add(10*time.Minute + time.Second)
		reconcileOnce()
		reconcileOnce()
		// pod-2 is gone: deleting pod-0 would leave pod-1 alone of three.
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		deg := condition(v1alpha1.ConditionDegraded)
		Expect(deg.Status).To(Equal(metav1.ConditionTrue))
		Expect(deg.Reason).To(Equal("UpgradeStepTimedOut"))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForQuorum"))
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Warning UpgradeStepTimedOut"))
		Expect(get().Status.Upgrade.TimedOut).To(Equal([]string{pod(2)}))

		restartMissing()
		drive(30)
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0), "delete:" + pod(1)}))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
	})

	It("defers a replicas change until the upgrade completes (TestReplicasChangeDeferredDuringUpgrade)", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(HaveLen(1))

		c := get()
		c.Spec.Replicas = 5
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		reconcileOnce()
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
		prog := condition(v1alpha1.ConditionProgressing)
		Expect(prog.Status).To(Equal(metav1.ConditionTrue))
		Expect(prog.Reason).To(Equal("ScaleDeferred"))
		Expect(prog.Message).To(Equal("scale deferred until upgrade completes"))

		By("a scale-down is deferred too")
		c = get()
		c.Spec.Replicas = 2
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		reconcileOnce()
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(condition(v1alpha1.ConditionProgressing).Reason).To(Equal("ScaleDeferred"))

		c = get()
		c.Spec.Replicas = 5
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		restartMissing()
		drive(30)
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
		reconcileOnce()
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		Expect(condition(v1alpha1.ConditionProgressing).Reason).To(Equal("ScalingUp"))
	})

	It("resumes from status after a restart without repeating the deletion (TestUpgradeResumesAfterRestart)", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		// The previous operator deleted pod-2 and stopped; pod-2 came back on rev-2, not Ready yet.
		deletePod(2)
		createPod(2, "rev-2", false)
		c := get()
		c.Status.Upgrade = &v1alpha1.UpgradeState{TargetRevision: "rev-2", Step: stepWaitReady, CurrentPod: pod(2), StartedAt: metav1.NewTime(now)}
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())

		for range 3 {
			reconcileOnce()
		}
		Expect(deletes()).To(BeEmpty())
		Expect(get().Status.Upgrade.Step).To(Equal(stepWaitReady))

		setPodReady(getPod(2), true)
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(0)}))
	})

	It("does not delete while the cluster is not Available", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		fake.Lock()
		for _, m := range fake.Members {
			m.IsLeader, m.LeaderID = false, ""
		}
		fake.Unlock()
		for range 3 {
			reconcileOnce()
		}
		Expect(deletes()).To(BeEmpty())
		Expect(condition(v1alpha1.ConditionAvailable).Status).To(Equal(metav1.ConditionFalse))
		up := condition(v1alpha1.ConditionUpgrading)
		Expect(up.Status).To(Equal(metav1.ConditionTrue))
		Expect(up.Reason).To(Equal("WaitingForQuorum"))
	})

	It("does not delete when it would leave fewer than a majority Ready", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		// pod-0 stops answering: the cluster is Available with 2 of 3, but deleting pod-2 would leave 1.
		fake.Lock()
		fake.Errors[pod(0)] = fmt.Errorf("connection refused")
		fake.Unlock()
		for range 3 {
			reconcileOnce()
		}
		Expect(condition(v1alpha1.ConditionAvailable).Status).To(Equal(metav1.ConditionTrue))
		Expect(deletes()).To(BeEmpty())
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForQuorum"))

		fake.Lock()
		delete(fake.Errors, pod(0))
		fake.Unlock()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
	})

	It("never deletes a pod recreated since it was read (UID precondition)", func() {
		startCluster(3, 1, nil)
		read := getPod(2)
		deletePod(2)
		createPod(2, "rev-2", true)
		recreated := getPod(2)
		Expect(recreated.UID).NotTo(Equal(read.UID))

		deleted, err := r.deletePod(bg, read)
		Expect(err).NotTo(HaveOccurred())
		Expect(deleted).To(BeFalse())
		Expect(getPod(2)).NotTo(BeNil())
		Expect(getPod(2).UID).To(Equal(recreated.UID))

		deleted, err = r.deletePod(bg, recreated)
		Expect(err).NotTo(HaveOccurred())
		Expect(deleted).To(BeTrue())
		Expect(getPod(2)).To(BeNil())
	})

	It("does not start while a scale-down is in progress", func() {
		startCluster(3, 1, nil)
		c := get()
		c.Spec.Replicas = 2
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		setUpdateRevision("rev-2")
		reconcileOnce()
		Expect(get().Status.ScaleDown).NotTo(BeNil())
		Expect(get().Status.Upgrade).To(BeNil())
		Expect(deletes()).To(BeEmpty())
		up := condition(v1alpha1.ConditionUpgrading)
		Expect(up.Status).To(Equal(metav1.ConditionFalse))
		Expect(up.Reason).To(Equal("WaitingForScaleDown"))
	})

	It("follows a new revision that arrives mid-upgrade", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		restartMissing()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		Expect(getPod(2).Labels[revLabel]).To(Equal("rev-2"))

		setUpdateRevision("rev-3")
		drive(40)
		Expect(get().Status.Upgrade).To(BeNil())
		Expect(allAt("rev-3")).To(BeTrue())
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(2), "delete:" + pod(0), "delete:" + pod(1)}))
		Expect(fake.CallsSnapshot()).To(HaveLen(1))
		Expect(violated).To(BeEmpty())
	})

	It("clears its state and the Upgrading condition on completion", func() {
		startCluster(3, 0, nil)
		setUpdateRevision("rev-2")
		drive(30)
		c := get()
		Expect(c.Status.Upgrade).To(BeNil())
		Expect(meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionUpgrading)).To(BeTrue())
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))

		By("nothing more happens afterwards")
		reconcileOnce()
		reconcileOnce()
		Expect(get().Status.Upgrade).To(BeNil())
		Expect(deletes()).To(HaveLen(3))
	})
	It("waits until the restarted member reports the current leader", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		restartMissing()
		// pod-2 answers, caught up by its own count, but has not heard from the leader yet.
		fake.Lock()
		fake.Members[pod(2)].LeaderID = ""
		fake.Unlock()
		for range 3 {
			reconcileOnce()
		}
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		Expect(get().Status.Upgrade.Step).To(Equal(stepWaitReady))

		fake.Lock()
		fake.Members[pod(2)].LeaderID = pod(0)
		fake.Unlock()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}), "a leader other than the current one is not enough")

		fake.Lock()
		fake.Members[pod(2)].LeaderID = pod(1)
		fake.Unlock()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0)}))
	})

	It("pauses again at the next timeout when the step right after a resume failed", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		now = now.Add(10*time.Minute + time.Second)
		reconcileOnce()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
		restartMissing()

		By("the resume, and then a pod delete that fails")
		c := get()
		c.Annotations = resumeAnnotation(annotationOn)
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		refusal = apierrors.NewInternalError(fmt.Errorf("simulated"))
		for range 2 {
			_, err := r.Reconcile(bg, reconcile.Request{NamespacedName: key})
			if err != nil {
				Expect(err).To(MatchError(ContainSubstring("simulated")))
			}
		}
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).NotTo(Equal("Paused"))
		Expect(get().Annotations).NotTo(HaveKey(resumeKey), "the end of the pause is stored, so the resume is used up")

		By("the next step runs, and times out")
		refusal = nil
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0)}))
		now = now.Add(10*time.Minute + time.Second)
		reconcileOnce()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
	})

	It("does not lose a resume when the status write right after it conflicts", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		By("an annotation set while nothing is paused is left alone")
		c := get()
		c.Annotations = resumeAnnotation(annotationOn)
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		Expect(get().Annotations).To(HaveKeyWithValue(resumeKey, annotationOn))
		c = get()
		delete(c.Annotations, resumeKey)
		Expect(k8sClient.Update(bg, c)).To(Succeed())

		now = now.Add(10*time.Minute + time.Second)
		reconcileOnce()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))

		By("a value other than true does not resume")
		c = get()
		c.Annotations = resumeAnnotation("yes")
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		reconcileOnce()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
		Expect(get().Annotations).To(HaveKey(resumeKey))

		c = get()
		c.Annotations = resumeAnnotation(annotationOn)
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		conflicts = 1
		res, err := r.Reconcile(bg, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueConflict))
		Expect(get().Annotations).To(HaveKeyWithValue(resumeKey, annotationOn), "the resume is not consumed by a write that failed")
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))

		reconcileOnce()
		Expect(get().Annotations).NotTo(HaveKey(resumeKey))
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).NotTo(Equal("Paused"))
		restartMissing()
		drive(30)
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0), "delete:" + pod(1)}))
	})

	It("completes a step that settles in the reconcile crossing its timeout instead of pausing", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		now = now.Add(10*time.Minute + time.Second)
		restartMissing()
		reconcileOnce()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).NotTo(Equal("Paused"))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0)}))
	})

	It("waits while the StatefulSet controller has not observed the current generation", func() {
		startCluster(3, 1, nil)
		setStsStatus("rev-2", false)
		reconcileOnce()
		reconcileOnce()
		Expect(get().Status.Upgrade).To(BeNil())
		Expect(deletes()).To(BeEmpty())

		setStsStatus("rev-2", true)
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))

		By("mid-upgrade too")
		restartMissing()
		setStsStatus("rev-2", false)
		reconcileOnce()
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
		Expect(get().Status.Upgrade).NotTo(BeNil())

		setStsStatus("rev-2", true)
		reconcileOnce()
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0)}))
	})

	It("restarts the only member of a one-member cluster directly, without a transfer (R25)", func() {
		startCluster(1, 0, nil)
		upgrades := testutil.ToFloat64(actionsTotal.WithLabelValues("upgrade_pod"))
		setUpdateRevision("rev-2")
		drive(20)

		Expect(deletes()).To(Equal([]string{"delete:" + pod(0)}))
		Expect(fake.CallsSnapshot()).To(BeEmpty(), "no leadership transfer: there is nobody to transfer to")
		Expect(get().Status.Upgrade).To(BeNil())
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("AsExpected"))
		ev := strings.Join(events(), "|")
		Expect(ev).To(ContainSubstring("Normal UpgradePod"))
		Expect(ev).To(ContainSubstring("unavailable during the restart"))
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("upgrade_pod")) - upgrades).To(Equal(1.0))
	})

	// allowKey spells the annotation out, so a renamed constant fails here.
	const allowKey = "arcadedb.com/allow-disruptive-upgrade"

	It("waits on a two-member cluster until the disruptive upgrade is allowed, then restarts follower then leader (R25)", func() {
		startCluster(2, 1, nil)
		setUpdateRevision("rev-2")
		for range 4 {
			reconcileOnce()
			restartMissing()
		}
		Expect(deletes()).To(BeEmpty())
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		up := condition(v1alpha1.ConditionUpgrading)
		Expect(up.Reason).To(Equal("NeedsThreeMembers"))
		Expect(up.Message).To(ContainSubstring("at least 3 members"))
		Expect(up.Message).To(ContainSubstring(allowKey + `: "true"`))

		By("waiting is not a step: it never times out into a pause")
		now = now.Add(time.Hour)
		reconcileOnce()
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("NeedsThreeMembers"))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
		Expect(deletes()).To(BeEmpty())

		By("with the annotation: the follower, then the leader after a transfer, without the majority check")
		c := get()
		c.Annotations = map[string]string{allowKey: annotationOn}
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		drive(30)
		Expect(log.snapshot()).To(Equal([]string{
			"delete:" + pod(0),
			"transfer:" + pod(1) + "->" + pod(0),
			"delete:" + pod(1),
		}))
		Expect(violated).To(BeEmpty(), "never delete the pod that leads")
		Expect(get().Status.Upgrade).To(BeNil())
		Expect(get().Annotations).NotTo(HaveKey(allowKey), "the annotation is consumed once the upgrade completes")
	})

	It("keeps the majority check on three members even with the disruptive annotation", func() {
		startCluster(3, 1, func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = map[string]string{allowKey: annotationOn} })
		setUpdateRevision("rev-2")
		reconcileOnce()
		fake.Lock()
		fake.Errors[pod(0)] = fmt.Errorf("connection refused")
		fake.Unlock()
		for range 3 {
			reconcileOnce()
		}
		Expect(deletes()).To(BeEmpty())
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForQuorum"))
	})

	It("does not delete the old leader after the transfer when that would leave fewer than a majority Ready (I9)", func() {
		startCluster(3, 1, nil)
		setUpdateRevision("rev-2")
		for range 30 {
			reconcileOnce()
			restartMissing()
			if len(fake.CallsSnapshot()) > 0 {
				break
			}
		}
		Expect(fake.CallsSnapshot()).To(Equal([]string{"transfer:" + pod(1) + "->" + pod(0)}))
		Expect(fakeLeader()).To(Equal(pod(0)), "the leadership moved off the old leader")
		Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(0)}))

		By("pod-2 stops answering: deleting pod-1 would leave only pod-0 Ready")
		fake.Lock()
		fake.Errors[pod(2)] = fmt.Errorf("connection refused")
		fake.Unlock()
		for range 3 {
			reconcileOnce()
		}
		Expect(deletes()).NotTo(ContainElement("delete:"+pod(1)), "the old leader is not deleted without a majority besides it")
		Expect(condition(v1alpha1.ConditionAvailable).Status).To(Equal(metav1.ConditionTrue), "2 of 3 Ready is Available")
		Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForQuorum"))

		fake.Lock()
		delete(fake.Errors, pod(2))
		fake.Unlock()
		reconcileOnce()
		Expect(deletes()).To(ContainElement("delete:" + pod(1)))
		Expect(violated).To(BeEmpty())
	})

	It("keeps the transfer target while it stays settled", func() {
		startCluster(3, 1, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.MaxLag = 10 })
		// The leader never moves: every reconcile asks again.
		fake.OnCall = func(call string) { log.add(call) }
		setLag(2, 3)
		setUpdateRevision("rev-2")
		for range 10 {
			reconcileOnce()
			restartMissing()
			if len(fake.CallsSnapshot()) > 0 {
				break
			}
		}
		Expect(fake.CallsSnapshot()).To(Equal([]string{"transfer:" + pod(1) + "->" + pod(0)}))

		By("pod-0 falls behind within maxLag, pod-2 catches up: the target stays")
		setLag(0, 5)
		setLag(2, 0)
		reconcileOnce()
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{
			"transfer:" + pod(1) + "->" + pod(0), "transfer:" + pod(1) + "->" + pod(0), "transfer:" + pod(1) + "->" + pod(0),
		}))

		By("pod-0 is no longer settled: re-pick")
		setLag(0, 50)
		reconcileOnce()
		calls := fake.CallsSnapshot()
		Expect(calls[len(calls)-1]).To(Equal("transfer:" + pod(1) + "->" + pod(2)))
		Expect(get().Status.Upgrade.TransferTarget).To(Equal(pod(2)))
	})

	Context("with a change of TLS", func() {
		// rollRev is the revision of the template with the change.
		const rollRev = "rev-2"
		// setRoll records a roll as the operator does before it changes the template.
		setRoll := func(kind string) {
			c := get()
			c.Status.SecurityRoll = &v1alpha1.SecurityRoll{Kind: kind}
			Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		}
		allow := func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = map[string]string{allowKey: annotationOn} }
		annotate := func(key string) {
			c := get()
			c.Annotations = map[string]string{key: annotationOn}
			Expect(k8sClient.Update(bg, c)).To(Succeed())
		}
		// settle reconciles a few times, with deleted pods coming back in between.
		settle := func() {
			for range 5 {
				reconcileOnce()
				restartMissing()
			}
		}
		// expectWaiting expects that the upgrade waits for the annotation and times out on nothing.
		expectWaiting := func() {
			settle()
			for range 3 {
				now = now.Add(6 * time.Minute)
				settle()
			}
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("NeedsThreeMembers"))
			Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
		}

		// expectOneDown expects that at most one pod is missing or not Ready.
		expectOneDown := func() {
			down := []string{}
			for i := range int(*getSts().Spec.Replicas) {
				if p := getPod(i); p == nil || !podIsReady(p) {
					down = append(down, pod(i))
				}
			}
			ExpectWithOffset(2, len(down)).To(BeNumerically("<=", 1), "down: %v, log: %v", down, log.snapshot())
		}
		// safely reconciles once and checks the members after it.
		safely := func() {
			reconcileOnce()
			expectOneDown()
		}
		// comeBack takes every pod one step further: a missing one is created, one that was there becomes Ready.
		comeBack := func() {
			for i := range int(*getSts().Spec.Replicas) {
				if p := getPod(i); p == nil {
					createPod(i, getSts().Status.UpdateRevision, false)
				} else if !podIsReady(p) {
					setPodReady(p, true)
				}
			}
		}
		// driveSafely goes on until the upgrade is over. Each pod is missing in one reconcile and not Ready in the next.
		driveSafely := func() {
			for range 60 {
				safely()
				if get().Status.Upgrade == nil && allAt(getSts().Status.UpdateRevision) {
					return
				}
				safely()
				comeBack()
			}
			Fail(fmt.Sprintf("upgrade did not finish: %+v %v", get().Status.Upgrade, log.snapshot()))
		}
		// failEarlyTransfer starts a roll that turns HTTPS on, up to a transfer off leader that timed out, with
		// pauseOnFailure false.
		failEarlyTransfer := func(replicas int32, leader, first int) {
			startCluster(replicas, leader, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PauseOnFailure = new(false) })
			setRoll(security.KindHTTPSOn)
			setUpdateRevision(rollRev)
			fake.OnCall = func(call string) {
				if !strings.HasPrefix(call, "transfer:") {
					log.add(call)
				}
			}
			for range 6 {
				safely()
				comeBack()
			}
			Expect(deletes()).To(Equal([]string{"delete:" + pod(first)}))
			events()
			now = now.Add(10*time.Minute + time.Second)
			asked := len(fake.CallsSnapshot())
			for range 3 {
				safely()
			}
			Expect(len(fake.CallsSnapshot())).To(BeNumerically(">", asked), "the transfer is asked for again")
			deg := condition(v1alpha1.ConditionDegraded)
			Expect(deg.Status).To(Equal(metav1.ConditionTrue))
			Expect(deg.Reason).To(Equal("UpgradeStepTimedOut"))
			Expect(deletes()).To(Equal([]string{"delete:" + pod(first)}))
		}

		It("turns HTTPS on in five members", func() {
			startCluster(5, 4, nil)
			setRoll(security.KindHTTPSOn)
			setUpdateRevision(rollRev)
			driveSafely()
			Expect(log.snapshot()).To(Equal([]string{"delete:" + pod(3), "transfer:" + pod(4) + "->" + pod(3),
				"delete:" + pod(4), "delete:" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))
			Expect(violated).To(BeEmpty())
		})

		It("goes on without a pause once an early transfer that timed out succeeds", func() {
			failEarlyTransfer(3, 0, 2)
			ev := strings.Join(events(), "|")
			Expect(ev).To(ContainSubstring("asking for it again"))
			Expect(ev).NotTo(ContainSubstring("moving on"))
			Expect(strings.Count(ev, "Warning")).To(Equal(1))
			simulate()
			driveSafely()
			Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))
			Expect(violated).To(BeEmpty())
			Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
			Expect(get().Status.SecurityRoll).To(BeNil())
		})

		It("waits for the old leader after a late transfer, also when the write after its deletion is lost", func() {
			failEarlyTransfer(5, 4, 3)
			moveLeader(pod(3))
			simulate()
			conflicts = 1
			safely()
			Expect(conflicts).To(BeZero())
			Expect(deletes()).To(Equal([]string{"delete:" + pod(3), "delete:" + pod(4)}))
			for range 3 {
				safely()
			}
			Expect(deletes()).To(HaveLen(2))
			driveSafely()
			Expect(deletes()).To(Equal([]string{"delete:" + pod(3), "delete:" + pod(4), "delete:" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))
			Expect(violated).To(BeEmpty())
		})

		It("waits for the old leader when its pod goes by itself after the transfer timed out", func() {
			failEarlyTransfer(5, 4, 3)
			deletePod(4)
			moveLeader(pod(3))
			for range 3 {
				safely()
			}
			Expect(deletes()).To(Equal([]string{"delete:" + pod(3)}))
			simulate()
			driveSafely()
			Expect(deletes()).To(Equal([]string{"delete:" + pod(3), "delete:" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))
		})

		It("goes past a restarted member that never settles instead of asking for a transfer to nobody", func() {
			failEarlyTransfer(5, 4, 3)
			setLag(3, 50)
			safely()
			Expect(get().Status.Upgrade.Step).To(Equal(stepWaitReady))
			Expect(get().Status.Upgrade.CurrentPod).To(Equal(pod(3)))
			now = now.Add(10*time.Minute + time.Second)
			reconcileOnce()
			Expect(get().Status.Upgrade.TimedOut).To(Equal([]string{pod(3)}))
			Expect(deletes()).To(Equal([]string{"delete:" + pod(3), "delete:" + pod(2)}))
		})

		DescribeTable("records the revision while something else holds back the start", func(hold, release func(*v1alpha1.ArcadeDBClusterStatus), reason string) {
			startCluster(2, 1, nil)
			setRoll(security.KindRenewal)
			setUpdateRevision(rollRev)
			// Held in memory only: a whole reconcile would end a scale-down or a run that is not there.
			c := get()
			hold(&c.Status)
			_, _, err := r.reconcileUpgrade(bg, c, getSts(), fake)
			Expect(err).NotTo(HaveOccurred())
			Expect(meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading).Reason).To(Equal(reason))
			Expect(c.Status.Upgrade).To(BeNil())
			Expect(c.Status.SecurityRoll.Revision).To(Equal(rollRev))
			release(&c.Status)
			Expect(k8sClient.Status().Update(bg, c)).To(Succeed())

			By("a template that changed meanwhile is not exempt")
			setUpdateRevision("rev-3")
			expectWaiting()
			Expect(deletes()).To(BeEmpty())
		},
			Entry("a scale-down", func(s *v1alpha1.ArcadeDBClusterStatus) { s.ScaleDown = &v1alpha1.ScaleDownState{} },
				func(s *v1alpha1.ArcadeDBClusterStatus) { s.ScaleDown = nil }, "WaitingForScaleDown"),
			Entry("a backup", func(s *v1alpha1.ArcadeDBClusterStatus) {
				s.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: "b", UID: "u"}
			}, func(s *v1alpha1.ArcadeDBClusterStatus) { s.ActiveRun = nil }, "WaitingForRun"),
		)

		DescribeTable("rolls three members in the order of its kind", func(kind string, leader int, want func() []string) {
			startCluster(3, leader, nil)
			setRoll(kind)
			setUpdateRevision(rollRev)
			reconcileOnce()
			Expect(get().Status.Upgrade).NotTo(BeNil())
			Expect(get().Status.SecurityRoll).To(Equal(&v1alpha1.SecurityRoll{Kind: kind, Revision: rollRev}),
				"recorded in the write that starts the upgrade")
			driveSafely()
			Expect(log.snapshot()).To(Equal(want()))
			Expect(violated).To(BeEmpty(), "never delete the pod that leads")
			Expect(get().Status.SecurityRoll).To(BeNil())
		},
			Entry("HTTPS on, pod-0 leads", security.KindHTTPSOn, 0, func() []string {
				return []string{"delete:" + pod(2), "transfer:" + pod(0) + "->" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}
			}),
			Entry("HTTPS on, pod-1 leads", security.KindHTTPSOn, 1, func() []string {
				return []string{"delete:" + pod(2), "transfer:" + pod(1) + "->" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}
			}),
			Entry("HTTPS on, pod-2 leads", security.KindHTTPSOn, 2, func() []string {
				return []string{"delete:" + pod(1), "transfer:" + pod(2) + "->" + pod(1), "delete:" + pod(2), "delete:" + pod(0)}
			}),
			Entry("HTTPS off", security.KindHTTPSOff, 0, func() []string {
				return []string{"delete:" + pod(2), "delete:" + pod(1), "transfer:" + pod(0) + "->" + pod(1), "delete:" + pod(0)}
			}),
			Entry("a renewal", security.KindRenewal, 0, func() []string {
				return []string{"delete:" + pod(2), "delete:" + pod(1), "transfer:" + pod(0) + "->" + pod(1), "delete:" + pod(0)}
			}),
			Entry("a new CA", security.KindNewCA, 0, func() []string {
				return []string{"delete:" + pod(2), "delete:" + pod(1), "transfer:" + pod(0) + "->" + pod(1), "delete:" + pod(0)}
			}),
		)

		It("moves the leadership early only to a settled member, and goes on after an election in between", func() {
			startCluster(3, 0, nil)
			setRoll(security.KindHTTPSOn)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			restartMissing()
			setLag(2, 50)
			settle()
			Expect(log.snapshot()).To(Equal([]string{"delete:" + pod(2)}))

			By("the transfer is accepted but pod-1, not restarted yet, wins the election")
			fake.OnCall = func(call string) { log.add(call) }
			setLag(2, 0)
			reconcileOnce()
			Expect(get().Status.Upgrade.Step).To(Equal(stepTransferLeader))
			moveLeader(pod(1))
			simulate()
			drive(40)
			Expect(log.snapshot()).To(Equal([]string{
				"delete:" + pod(2), "transfer:" + pod(0) + "->" + pod(2), "transfer:" + pod(1) + "->" + pod(2),
				"delete:" + pod(1), "delete:" + pod(0),
			}))
			Expect(violated).To(BeEmpty())
		})

		It("pauses on an early transfer that fails, and goes on with it after the resume", func() {
			startCluster(3, 0, nil)
			setRoll(security.KindHTTPSOn)
			setUpdateRevision(rollRev)
			fake.OnCall = func(call string) { log.add(call) }
			settle()
			Expect(deletes()).To(Equal([]string{"delete:" + pod(2)}))
			now = now.Add(10*time.Minute + time.Second)
			reconcileOnce()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
			Expect(get().Status.SecurityRoll).NotTo(BeNil())

			simulate()
			annotate(resumeKey)
			drive(40)
			Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))
			Expect(get().Status.SecurityRoll).To(BeNil())
		})

		It("goes on from a recorded early transfer after a restart of the operator", func() {
			startCluster(3, 0, nil)
			setUpdateRevision(rollRev)
			deletePod(2)
			createPod(2, rollRev, true)
			// The previous operator asked for the transfer and stopped; the leadership has moved since.
			moveLeader(pod(2))
			c := get()
			c.Status.SecurityRoll = &v1alpha1.SecurityRoll{Kind: security.KindHTTPSOn, Revision: rollRev}
			c.Status.Upgrade = &v1alpha1.UpgradeState{TargetRevision: rollRev, Step: stepTransferLeader, CurrentPod: pod(0),
				TransferTarget: pod(2), StartedAt: metav1.NewTime(now)}
			Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
			drive(40)
			Expect(log.snapshot()).To(Equal([]string{"delete:" + pod(1), "delete:" + pod(0)}))
		})

		DescribeTable("restarts two members without the annotation", func(kind string, mutate func(*v1alpha1.ArcadeDBCluster)) {
			startCluster(2, 1, mutate)
			setRoll(kind)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			Expect(deletes()).To(Equal([]string{"delete:" + pod(0)}))

			By("the second waits until the first has caught up")
			restartMissing()
			setLag(0, 50)
			for range 3 {
				reconcileOnce()
			}
			Expect(log.snapshot()).To(Equal([]string{"delete:" + pod(0)}))
			setLag(0, 0)
			drive(30)
			Expect(log.snapshot()).To(Equal([]string{
				"delete:" + pod(0), "transfer:" + pod(1) + "->" + pod(0), "delete:" + pod(1),
			}))
			Expect(violated).To(BeEmpty())
			c := get()
			Expect(c.Status.SecurityRoll).To(BeNil())
			if mutate != nil {
				Expect(c.Annotations).To(HaveKeyWithValue(allowKey, annotationOn), "not needed, so not used up")
			}
			Expect(strings.Join(events(), "|")).NotTo(ContainSubstring(allowKey))

			if mutate == nil {
				By("a later upgrade is not exempt")
				setUpdateRevision("rev-3")
				expectWaiting()
				Expect(deletes()).To(HaveLen(2))
			}
		},
			Entry("for a renewal", security.KindRenewal, nil),
			Entry("for a new CA", security.KindNewCA, nil),
			Entry("for a renewal, with one that is there", security.KindRenewal, allow),
		)

		DescribeTable("waits on two members for the annotation", func(kind string) {
			startCluster(2, 1, nil)
			setRoll(kind)
			setUpdateRevision(rollRev)
			expectWaiting()
			Expect(deletes()).To(BeEmpty())
			Expect(get().Status.SecurityRoll).To(Equal(&v1alpha1.SecurityRoll{Kind: kind, Revision: rollRev}))

			annotate(allowKey)
			drive(30)
			Expect(log.snapshot()).To(Equal([]string{
				"delete:" + pod(0), "transfer:" + pod(1) + "->" + pod(0), "delete:" + pod(1),
			}))
			Expect(get().Status.SecurityRoll).To(BeNil())
			Expect(get().Annotations).NotTo(HaveKey(allowKey))
		},
			Entry("to turn HTTPS on", security.KindHTTPSOn),
			Entry("to turn HTTPS off", security.KindHTTPSOff),
		)

		It("ends the exemption of two members when the template changes again during the renewal", func() {
			startCluster(2, 1, nil)
			setRoll(security.KindRenewal)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			restartMissing()
			setUpdateRevision("rev-3")
			expectWaiting()
			Expect(deletes()).To(Equal([]string{"delete:" + pod(0)}))
			Expect(get().Status.SecurityRoll.Revision).To(Equal(rollRev))

			By("the annotation allows the rest, and is used up by it")
			annotate(allowKey)
			drive(30)
			Expect(deletes()).To(Equal([]string{"delete:" + pod(0), "delete:" + pod(0), "delete:" + pod(1)}))
			Expect(get().Status.SecurityRoll).To(BeNil())
			Expect(get().Annotations).NotTo(HaveKey(allowKey))
		})

		It("goes on with the renewal of two members when the other change is taken back", func() {
			startCluster(2, 1, nil)
			setRoll(security.KindRenewal)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			restartMissing()
			setUpdateRevision("rev-3")
			expectWaiting()
			setUpdateRevision(rollRev)
			drive(30)
			Expect(deletes()).To(Equal([]string{"delete:" + pod(0), "delete:" + pod(1)}))
			Expect(get().Status.SecurityRoll).To(BeNil())
		})

		It("goes on to a new revision on three members and clears the roll at its end", func() {
			startCluster(3, 0, nil)
			setRoll(security.KindRenewal)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			restartMissing()
			setUpdateRevision("rev-3")
			drive(40)
			Expect(deletes()).To(Equal([]string{"delete:" + pod(2), "delete:" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))
			Expect(get().Status.SecurityRoll).To(BeNil())
		})

		It("starts a renewal from a paused upgrade of two members", func() {
			startCluster(2, 1, allow)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			now = now.Add(10*time.Minute + time.Second)
			reconcileOnce()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
			c := get()
			c.Annotations = nil
			Expect(k8sClient.Update(bg, c)).To(Succeed())

			setRoll(security.KindRenewal)
			setUpdateRevision("rev-3")
			reconcileOnce()
			Expect(get().Status.SecurityRoll.Revision).To(Equal("rev-3"))
			restartMissing()
			drive(30)
			Expect(get().Status.SecurityRoll).To(BeNil())
		})

		It("does not exempt a template that changes after a renewal that came during a pause and waited for a backup", func() {
			startCluster(2, 1, allow)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			now = now.Add(10*time.Minute + time.Second)
			reconcileOnce()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
			Expect(deletes()).To(Equal([]string{"delete:" + pod(0)}))
			restartMissing()
			c := get()
			c.Annotations = nil
			Expect(k8sClient.Update(bg, c)).To(Succeed())

			// Held in memory only: a whole reconcile would end a run that is not there.
			withBackup := func() *v1alpha1.ArcadeDBCluster {
				c := get()
				c.Status.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: "b", UID: "u"}
				_, _, err := r.reconcileUpgrade(bg, c, getSts(), fake)
				Expect(err).NotTo(HaveOccurred())
				c.Status.ActiveRun = nil
				return c
			}
			By("the template does not have the renewal yet")
			setRoll(security.KindRenewal)
			Expect(withBackup().Status.SecurityRoll.Revision).To(BeEmpty())

			By("the template has it")
			setUpdateRevision("rev-3")
			c = withBackup()
			Expect(meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForRun"))
			Expect(k8sClient.Status().Update(bg, c)).To(Succeed())

			By("the backup is over, and the template changed again")
			setUpdateRevision("rev-4")
			expectWaiting()
			Expect(deletes()).To(HaveLen(1))
			Expect(get().Status.SecurityRoll.Revision).To(Equal("rev-3"))
		})

		It("does not claim to move on when the leader is unknown as an early transfer times out", func() {
			startCluster(3, 0, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PauseOnFailure = new(false) })
			setRoll(security.KindHTTPSOn)
			setUpdateRevision(rollRev)
			fake.OnCall = nil
			for range 6 {
				safely()
				comeBack()
			}
			Expect(get().Status.Upgrade.Step).To(Equal(stepTransferLeader))
			moveLeader("")
			events()
			now = now.Add(10*time.Minute + time.Second)
			safely()
			ev := strings.Join(events(), "|")
			Expect(ev).To(ContainSubstring("choosing again"))
			Expect(ev).NotTo(ContainSubstring("moving on"))

			moveLeader(pod(0))
			simulate()
			driveSafely()
			Expect(log.snapshot()).To(Equal([]string{"delete:" + pod(2), "transfer:" + pod(0) + "->" + pod(2), "delete:" + pod(1), "delete:" + pod(0)}))
		})

		It("pauses a roll that times out and clears it once it has completed after the resume", func() {
			startCluster(2, 1, nil)
			setRoll(security.KindRenewal)
			setUpdateRevision(rollRev)
			reconcileOnce()
			reconcileOnce()
			now = now.Add(10*time.Minute + time.Second)
			reconcileOnce()
			restartMissing()
			reconcileOnce()
			Expect(condition(v1alpha1.ConditionUpgrading).Reason).To(Equal("Paused"))
			Expect(get().Status.SecurityRoll.Revision).To(Equal(rollRev))
			Expect(deletes()).To(Equal([]string{"delete:" + pod(0)}))

			annotate(resumeKey)
			drive(30)
			Expect(deletes()).To(Equal([]string{"delete:" + pod(0), "delete:" + pod(1)}))
			Expect(get().Status.SecurityRoll).To(BeNil())
		})

		It("does not keep a roll that reached every pod without an upgrade", func() {
			startCluster(2, 1, nil)
			setRoll(security.KindRenewal)
			By("both pods restarted by themselves; one is not Ready yet")
			for i := range 2 {
				deletePod(i)
				createPod(i, rollRev, i == 1)
			}
			setUpdateRevision(rollRev)
			reconcileOnce()
			Expect(get().Status.SecurityRoll).To(Equal(&v1alpha1.SecurityRoll{Kind: security.KindRenewal, Revision: rollRev}))

			By("another change is not part of it")
			setUpdateRevision("rev-3")
			expectWaiting()
			Expect(deletes()).To(BeEmpty())

			setUpdateRevision(rollRev)
			setPodReady(getPod(0), true)
			reconcileOnce()
			Expect(get().Status.SecurityRoll).To(BeNil())
		})
	})
})
