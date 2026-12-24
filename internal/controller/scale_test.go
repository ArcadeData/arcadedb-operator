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
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

// scaleLog is the ordered record of membership calls and StatefulSet replica changes.
type scaleLog struct {
	sync.Mutex
	entries []string
}

func (l *scaleLog) add(e string) {
	l.Lock()
	l.entries = append(l.entries, e)
	l.Unlock()
}

func (l *scaleLog) snapshot() []string {
	l.Lock()
	defer l.Unlock()
	return append([]string(nil), l.entries...)
}

// recordingClient logs every change of StatefulSet replicas written through it,
// and can fail the next status writes with a conflict.
type recordingClient struct {
	client.Client
	log       *scaleLog
	conflicts *int
}

func (rc recordingClient) logReplicas(ctx context.Context, obj client.Object, write func() error) error {
	sts, ok := obj.(*appsv1.StatefulSet)
	if !ok {
		return write()
	}
	before := &appsv1.StatefulSet{}
	var had *int32
	if err := rc.Get(ctx, client.ObjectKeyFromObject(sts), before); err == nil {
		had = before.Spec.Replicas
	}
	if err := write(); err != nil {
		return err
	}
	if sts.Spec.Replicas != nil && (had == nil || *had != *sts.Spec.Replicas) {
		rc.log.add(fmt.Sprintf("replicas:%d", *sts.Spec.Replicas))
	}
	return nil
}

func (rc recordingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return rc.logReplicas(ctx, obj, func() error { return rc.Client.Update(ctx, obj, opts...) })
}

func (rc recordingClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return rc.logReplicas(ctx, obj, func() error { return rc.Client.Patch(ctx, obj, patch, opts...) })
}

func (rc recordingClient) Status() client.SubResourceWriter {
	return conflictStatusWriter{SubResourceWriter: rc.Client.Status(), conflicts: rc.conflicts}
}

type conflictStatusWriter struct {
	client.SubResourceWriter
	conflicts *int
}

func (w conflictStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if *w.conflicts > 0 {
		*w.conflicts--
		return apierrors.NewConflict(schema.GroupResource{Group: "arcadedb.com", Resource: "arcadedbclusters"}, obj.GetName(), fmt.Errorf("simulated"))
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// lookupFailer fails every Status call to endpoint after the first one in a
// reconcile: the observation still sees the leader, the peer lookup does not.
type lookupFailer struct {
	*arcade.Fake
	endpoint string
	mu       sync.Mutex
	calls    int
}

func (l *lookupFailer) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	if endpoint == l.endpoint {
		l.mu.Lock()
		l.calls++
		n := l.calls
		l.mu.Unlock()
		if n > 1 {
			return nil, fmt.Errorf("leader %s: connection refused", endpoint)
		}
	}
	return l.Fake.Status(ctx, endpoint)
}

func (l *lookupFailer) reset() {
	l.mu.Lock()
	l.calls = 0
	l.mu.Unlock()
}

// deposedLeader answers as a server does whose Raft restarts in place, from the given Status call of a reconcile on: it does
// not lead, and lists the peers it was started with. It refuses to remove a peer when refuses is set.
type deposedLeader struct {
	*arcade.Fake
	endpoint string
	declared []arcade.Peer
	from     int
	refuses  bool
	calls    int
}

func (d *deposedLeader) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	m, err := d.Fake.Status(ctx, endpoint)
	if err != nil || endpoint != d.endpoint {
		return m, err
	}
	if d.calls++; d.calls >= d.from {
		m.IsLeader, m.LeaderID, m.Peers = false, "", d.declared
	}
	return m, nil
}

func (d *deposedLeader) RemovePeer(ctx context.Context, endpoint, peerID string) error {
	if err := d.Fake.RemovePeer(ctx, endpoint, peerID); err != nil || !d.refuses {
		return err
	}
	return fmt.Errorf("%s is not the leader", endpoint)
}

var _ = Describe("ArcadeDBCluster scaling", func() {
	var (
		name      string
		fake      *arcade.Fake
		rec       *record.FakeRecorder
		r         *ArcadeDBClusterReconciler
		key       types.NamespacedName
		log       *scaleLog
		conflicts int
	)
	var now time.Time
	bg := context.Background()

	pod := func(i int) string { return fmt.Sprintf("%s-%d", name, i) }
	// forceScaleDown spells the annotation out, so a renamed constant fails here.
	forceScaleDown := func() map[string]string { return map[string]string{"arcadedb.com/force-scale-down": annotationOn} }

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("t6-%d", seq)
		key = types.NamespacedName{Namespace: testNamespace, Name: name}
		fake = arcade.NewFake()
		rec = record.NewFakeRecorder(1000)
		log = &scaleLog{}
		conflicts = 0
		now = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
		fake.OnCall = func(call string) { log.add(call) }
		r = &ArcadeDBClusterReconciler{
			Client:    recordingClient{Client: k8sClient, log: log, conflicts: &conflicts},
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
	podExists := func(i int) bool {
		err := k8sClient.Get(bg, types.NamespacedName{Namespace: testNamespace, Name: pod(i)}, &corev1.Pod{})
		if apierrors.IsNotFound(err) {
			return false
		}
		Expect(err).NotTo(HaveOccurred())
		return true
	}
	createPod := func(i int) {
		c := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: name}}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: pod(i), Namespace: testNamespace, Labels: resources.Labels(c)},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: resources.ContainerName, Image: testImage}}},
		}
		Expect(k8sClient.Create(bg, p)).To(Succeed())
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
	}
	deletePod := func(i int) {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod(i), Namespace: testNamespace}}
		Expect(client.IgnoreNotFound(k8sClient.Delete(bg, p, client.GracePeriodSeconds(0)))).To(Succeed())
		Eventually(func() bool { return podExists(i) }).Should(BeFalse())
	}
	// setMembers makes every listed ordinal a member whose peer ID is its pod
	// name, led by leader; every member lists every other one as a peer.
	setMembers := func(leader int, ordinals ...int) {
		fake.Lock()
		defer fake.Unlock()
		peers := make([]arcade.Peer, 0, len(ordinals))
		for _, i := range ordinals {
			peers = append(peers, arcade.Peer{ID: pod(i), Address: pod(i) + ".headless:2434"})
		}
		fake.Members = map[string]*arcade.Member{}
		for _, i := range ordinals {
			fake.Members[pod(i)] = &arcade.Member{PeerID: pod(i), IsLeader: i == leader, LeaderID: pod(leader), Peers: slices.Clone(peers)}
		}
	}
	// moveLeader makes the fake cluster elect a new leader, as a transfer does.
	moveLeader := func(to string) {
		fake.Lock()
		defer fake.Unlock()
		for ep, m := range fake.Members {
			m.LeaderID = to
			m.IsLeader = ep == to
		}
	}
	// dropPeer removes a peer from every member's peer list, as a RemovePeer does.
	dropPeer := func(id string) {
		fake.Lock()
		defer fake.Unlock()
		delete(fake.Members, id)
		for _, m := range fake.Members {
			m.Peers = slices.DeleteFunc(m.Peers, func(p arcade.Peer) bool { return p.ID == id })
		}
	}
	// simulate plays the StatefulSet controller and the Raft group: transfers
	// move the leader, removes drop the peer, pods above the replica count go away
	// and missing pods below it are created and join.
	simulate := func() {
		fake.OnCall = func(call string) {
			log.add(call)
			switch {
			case strings.HasPrefix(call, "transfer:"):
				moveLeader(call[strings.Index(call, "->")+2:])
			case strings.HasPrefix(call, "remove:"):
				parts := strings.Split(call, ":")
				dropPeer(parts[2])
			}
		}
	}
	syncPods := func(maxOrdinal int) {
		replicas := int(*getSts().Spec.Replicas)
		for i := 0; i <= maxOrdinal; i++ {
			if i >= replicas && podExists(i) {
				deletePod(i)
			}
		}
	}

	// startCluster creates a cluster with the given replicas, its pods and Ready members led by leader.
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
		ords := make([]int, 0, replicas)
		for i := range int(replicas) {
			createPod(i)
			ords = append(ords, i)
		}
		setMembers(leader, ords...)
		reconcileOnce()
		Expect(get().Status.Leader).To(Equal(pod(leader)))
		Expect(meta.IsStatusConditionTrue(get().Status.Conditions, v1alpha1.ConditionAvailable)).To(BeTrue())
		events()
	}
	setReplicas := func(n int32) {
		c := get()
		c.Spec.Replicas = n
		Expect(k8sClient.Update(bg, c)).To(Succeed())
	}
	condition := func(t string) *metav1.Condition {
		return meta.FindStatusCondition(get().Status.Conditions, t)
	}
	removes := func(entries []string) int {
		n := 0
		for _, e := range entries {
			if strings.HasPrefix(e, "remove:") {
				n++
			}
		}
		return n
	}
	// drive reconciles until the scale-down is over, playing the cluster in between.
	drive := func(from, limit int) {
		simulate()
		for range limit {
			reconcileOnce()
			// Every shrink must have been preceded by the remove of the pod it drops.
			entries := log.snapshot()
			Expect(int(*getSts().Spec.Replicas)).To(BeNumerically(">=", from-removes(entries)), "%v", entries)
			syncPods(from - 1)
			if get().Status.ScaleDown == nil && int(*getSts().Spec.Replicas) == int(get().Spec.Replicas) {
				return
			}
		}
		Fail(fmt.Sprintf("scale-down did not finish: %+v %v", get().Status.ScaleDown, log.snapshot()))
	}

	It("scales up without touching existing pods (TestScaleUpDoesNotTouchExistingPods)", func() {
		startCluster(3, 0, nil)
		before := getSts()
		uids := map[string]types.UID{}
		for i := range 3 {
			p := &corev1.Pod{}
			Expect(k8sClient.Get(bg, types.NamespacedName{Namespace: testNamespace, Name: pod(i)}, p)).To(Succeed())
			uids[p.Name] = p.UID
		}
		upBefore := testutil.ToFloat64(actionsTotal.WithLabelValues("scale_up"))

		setReplicas(5)
		reconcileOnce()

		after := getSts()
		Expect(*after.Spec.Replicas).To(Equal(int32(5)))
		Expect(after.Spec.Template).To(Equal(before.Spec.Template), "the pod template must not change")
		for i := range 3 {
			p := &corev1.Pod{}
			Expect(k8sClient.Get(bg, types.NamespacedName{Namespace: testNamespace, Name: pod(i)}, p)).To(Succeed())
			Expect(p.UID).To(Equal(uids[p.Name]))
		}
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(events()).To(ContainElement(ContainSubstring("Normal ScaleUp")))
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("scale_up")) - upBefore).To(Equal(1.0))
		prog := condition(v1alpha1.ConditionProgressing)
		Expect(prog).NotTo(BeNil())
		Expect(prog.Status).To(Equal(metav1.ConditionTrue))
		Expect(prog.Reason).To(Equal("ScalingUp"))

		By("Progressing stays True until the new members are Ready")
		reconcileOnce()
		Expect(condition(v1alpha1.ConditionProgressing).Status).To(Equal(metav1.ConditionTrue))
		createPod(3)
		createPod(4)
		setMembers(0, 0, 1, 2, 3, 4)
		reconcileOnce()
		prog = condition(v1alpha1.ConditionProgressing)
		Expect(prog.Status).To(Equal(metav1.ConditionFalse))
		Expect(prog.Reason).To(Equal("AsExpected"))
		Expect(fake.CallsSnapshot()).To(BeEmpty())
	})

	It("removes the highest ordinal first, moving the leader off it (TestScaleDownOrder)", func() {
		startCluster(5, 4, nil)
		counters := map[string]float64{}
		for _, a := range []string{"transfer_leader", "remove_peer", "shrink_statefulset"} {
			counters[a] = testutil.ToFloat64(actionsTotal.WithLabelValues(a))
		}

		setReplicas(3)
		drive(5, 20)

		Expect(fake.CallsSnapshot()).To(Equal([]string{
			"transfer:" + pod(4) + "->" + pod(0),
			"remove:" + pod(0) + ":" + pod(4),
			"remove:" + pod(0) + ":" + pod(3),
		}))
		Expect(log.snapshot()).To(Equal([]string{
			"transfer:" + pod(4) + "->" + pod(0),
			"remove:" + pod(0) + ":" + pod(4),
			"replicas:4",
			"remove:" + pod(0) + ":" + pod(3),
			"replicas:3",
		}))
		c := get()
		Expect(c.Status.ScaleDown).To(BeNil())
		prog := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionProgressing)
		Expect(prog.Status).To(Equal(metav1.ConditionFalse))
		Expect(prog.Reason).To(Equal("AsExpected"))
		ev := strings.Join(events(), "|")
		for _, reason := range []string{"Normal TransferLeader", "Normal RemovePeer", "Normal ShrinkStatefulSet"} {
			Expect(ev).To(ContainSubstring(reason))
		}
		Expect(ev).NotTo(ContainSubstring("DeletePVC"), "Retain keeps the volumes")
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("transfer_leader")) - counters["transfer_leader"]).To(Equal(1.0))
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("remove_peer")) - counters["remove_peer"]).To(Equal(2.0))
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("shrink_statefulset")) - counters["shrink_statefulset"]).To(Equal(2.0))
	})

	It("refuses to go below a majority unless forced (TestScaleDownBelowMajorityRefused)", func() {
		startCluster(5, 0, nil)
		setReplicas(2)
		reconcileOnce()
		reconcileOnce()

		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		c := get()
		Expect(c.Status.ScaleDown).To(BeNil())
		deg := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded)
		Expect(deg.Status).To(Equal(metav1.ConditionTrue))
		Expect(deg.Reason).To(Equal("BelowMajority"))
		Expect(deg.Message).To(Equal("refusing to scale from 5 to 2: below a majority of 5 voters"))
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Warning BelowMajority"))

		By("the annotation lets it proceed")
		c = get()
		c.Annotations = forceScaleDown()
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		drive(5, 30)
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
		Expect(fake.CallsSnapshot()).To(Equal([]string{
			"remove:" + pod(0) + ":" + pod(4),
			"remove:" + pod(0) + ":" + pod(3),
			"remove:" + pod(0) + ":" + pod(2),
		}))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
	})

	It("resumes a scale-down from status after a restart (TestScaleDownResumesAfterRestart)", func() {
		startCluster(5, 0, nil)
		setReplicas(3)
		// The previous operator removed pod-4 from the group and stopped before shrinking.
		dropPeer(pod(4))
		c := get()
		c.Status.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: 3, Removing: pod(4), Step: stepShrinkStatefulSet}
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())

		reconcileOnce()
		Expect(*getSts().Spec.Replicas).To(Equal(int32(4)))
		Expect(fake.CallsSnapshot()).NotTo(ContainElement(ContainSubstring(":" + pod(4))))
		syncPods(4)

		drive(4, 20)
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(3)}))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
	})

	It("never raises replicas when a stale status repeats ShrinkStatefulSet", func() {
		startCluster(5, 0, nil)
		setReplicas(3)
		sts := getSts()
		three := int32(3)
		sts.Spec.Replicas = &three
		Expect(k8sClient.Update(bg, sts)).To(Succeed())
		deletePod(4)
		deletePod(3)
		setMembers(0, 0, 1, 2)
		c := get()
		c.Status.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: 3, Removing: pod(4), Step: stepShrinkStatefulSet}
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())

		reconcileOnce()
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(fake.CallsSnapshot()).To(BeEmpty())
	})

	createPVC := func(claim string) {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: claim, Namespace: testNamespace},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}
		Expect(k8sClient.Create(bg, pvc)).To(Succeed())
	}
	pvcExists := func(claim string) bool {
		got := &corev1.PersistentVolumeClaim{}
		err := k8sClient.Get(bg, types.NamespacedName{Namespace: testNamespace, Name: claim}, got)
		if apierrors.IsNotFound(err) {
			return false
		}
		Expect(err).NotTo(HaveOccurred())
		// envtest has no PVC protection controller to remove the finalizer, so a deleted claim lingers.
		return got.DeletionTimestamp.IsZero()
	}

	It("deletes the volumes only with pvcRetention Delete (TestPVCDeletedOnlyWithDeletePolicy)", func() {
		size := resource.MustParse("1Gi")
		startCluster(3, 0, func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.PVCRetention = v1alpha1.PVCDelete
			c.Spec.Storage.BackupsSize = &size
		})
		for _, claim := range []string{"data-" + pod(2), "backups-" + pod(2), "data-" + pod(1)} {
			createPVC(claim)
		}
		before := testutil.ToFloat64(actionsTotal.WithLabelValues("delete_pvc"))
		setReplicas(2)
		simulate()

		By("the volumes stay while the pod still exists")
		for range 3 {
			reconcileOnce()
		}
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
		Expect(podExists(2)).To(BeTrue())
		Expect(pvcExists("data-" + pod(2))).To(BeTrue())
		Expect(get().Status.ScaleDown).NotTo(BeNil())
		Expect(get().Status.ScaleDown.Step).To(Equal(stepHandlePVC))

		deletePod(2)
		reconcileOnce()
		Expect(pvcExists("data-" + pod(2))).To(BeFalse())
		Expect(pvcExists("backups-" + pod(2))).To(BeFalse())
		Expect(pvcExists("data-" + pod(1))).To(BeTrue())
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Normal DeletePVC"))
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("delete_pvc")) - before).To(BeNumerically(">=", 1.0))

		By("Retain keeps them")
		c := get()
		c.Spec.PVCRetention = v1alpha1.PVCRetain
		c.Spec.Replicas = 1
		c.Annotations = forceScaleDown()
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		drive(2, 20)
		Expect(*getSts().Spec.Replicas).To(Equal(int32(1)))
		Expect(pvcExists("data-" + pod(1))).To(BeTrue())
	})

	It("does not remove a peer while the cluster is not Available", func() {
		startCluster(5, 0, nil)
		simulate()
		fake.Lock()
		for i := 1; i <= 3; i++ {
			fake.Errors[pod(i)] = fmt.Errorf("refused")
		}
		fake.Unlock()
		setReplicas(4)
		for range 4 {
			reconcileOnce()
		}
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		prog := condition(v1alpha1.ConditionProgressing)
		Expect(prog.Status).To(Equal(metav1.ConditionTrue))
		Expect(prog.Reason).To(Equal("WaitingForQuorum"))

		By("it proceeds once the majority is back")
		fake.Lock()
		fake.Errors = map[string]error{}
		fake.Unlock()
		drive(5, 20)
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(4)}))
	})

	// failLeaderLookup makes the reconciler's peer lookup on the leader fail; call reset before each reconcile.
	failLeaderLookup := func(leader int) *lookupFailer {
		lf := &lookupFailer{Fake: fake, endpoint: pod(leader)}
		r.Arcade = func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return lf, nil }
		return lf
	}

	It("is Degraded PeerUnresolved when the peer id cannot be found", func() {
		startCluster(3, 0, nil)
		simulate()
		fake.Lock()
		fake.Members[pod(2)].PeerID = ""
		fake.Unlock()
		lf := failLeaderLookup(0)
		setReplicas(2)
		for range 3 {
			lf.reset()
			reconcileOnce()
		}
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
		deg := condition(v1alpha1.ConditionDegraded)
		Expect(deg.Status).To(Equal(metav1.ConditionTrue))
		Expect(deg.Reason).To(Equal("PeerUnresolved"))
		Expect(deg.Message).To(ContainSubstring(pod(2)))
		Expect(get().Status.ScaleDown.Removing).To(Equal(pod(2)))

		By("a peer found on the leader by hostname is removed")
		r.Arcade = func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return fake, nil }
		fake.Lock()
		for _, m := range fake.Members {
			m.Peers = []arcade.Peer{{ID: "raft-0", Address: pod(0) + ".headless:2434"}, {ID: "b", Address: pod(1) + ".headless:2434"}, {ID: "raft-2", HTTPAddress: pod(2) + ".headless.default.svc:2480"}}
		}
		fake.Unlock()
		reconcileOnce() // records that the removal is about to be asked for
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":raft-2"}))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
	})

	// shrunkBeforeRemove records pod-2 as the one being removed, then shrinks the
	// StatefulSet below it by hand, so status.members no longer carries its peer id.
	shrunkBeforeRemove := func() {
		startCluster(3, 0, nil)
		setReplicas(2)
		reconcileOnce()
		Expect(get().Status.ScaleDown.Removing).To(Equal(pod(2)))
		sts := getSts()
		two := int32(2)
		sts.Spec.Replicas = &two
		Expect(k8sClient.Update(bg, sts)).To(Succeed())
		deletePod(2)
	}

	It("removes a peer the leader still lists even when the StatefulSet is already below it", func() {
		shrunkBeforeRemove()
		simulate()
		reconcileOnce() // records that the removal is about to be asked for
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(2)}))
		Expect(get().Status.ScaleDown).To(BeNil())
	})

	It("moves on without a call when the leader no longer lists the peer", func() {
		shrunkBeforeRemove()
		dropPeer(pod(2))
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
	})

	It("is PeerUnresolved, not removed, when the leader cannot be asked, whatever the replica count", func() {
		shrunkBeforeRemove()
		lf := failLeaderLookup(0)
		for range 2 {
			lf.reset()
			reconcileOnce()
		}
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		c := get()
		Expect(c.Status.ScaleDown).NotTo(BeNil())
		Expect(c.Status.ScaleDown.Removing).To(Equal(pod(2)))
		Expect(c.Status.ScaleDown.Step).To(Equal(stepRemovePeer))
		Expect(meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded).Reason).To(Equal("PeerUnresolved"))
	})

	It("asks for the leadership transfer again while the leader has not moved", func() {
		startCluster(5, 4, nil)
		transfers := 0
		fake.OnCall = func(call string) {
			log.add(call)
			if strings.HasPrefix(call, "transfer:") {
				transfers++
				if transfers > 1 { // the first request is lost
					moveLeader(call[strings.Index(call, "->")+2:])
				}
			}
			if strings.HasPrefix(call, "remove:") {
				dropPeer(strings.Split(call, ":")[2])
			}
		}
		setReplicas(4)
		transfersBefore := testutil.ToFloat64(actionsTotal.WithLabelValues("transfer_leader"))
		reconcileOnce() // records pod-4
		reconcileOnce() // first transfer, ignored
		Expect(fake.CallsSnapshot()).To(Equal([]string{"transfer:" + pod(4) + "->" + pod(0)}))
		prog := condition(v1alpha1.ConditionProgressing)
		Expect(prog.Reason).To(Equal("WaitingForLeader"))
		Expect(get().Status.ScaleDown.Step).To(Equal(stepTransferLeader))

		reconcileOnce() // leader still pod-4: asked again, and this time it moves
		Expect(fake.CallsSnapshot()).To(Equal([]string{"transfer:" + pod(4) + "->" + pod(0), "transfer:" + pod(4) + "->" + pod(0)}))
		Expect(condition(v1alpha1.ConditionProgressing).Reason).To(Equal("WaitingForLeader"))

		reconcileOnce() // pod-0 leads: the step advances, and records that the removal is about to be asked for
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{
			"transfer:" + pod(4) + "->" + pod(0), "transfer:" + pod(4) + "->" + pod(0), "remove:" + pod(0) + ":" + pod(4),
		}))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(4)))
		var transferEvents []string
		for _, e := range events() {
			if strings.Contains(e, "Normal TransferLeader") {
				transferEvents = append(transferEvents, e)
			}
		}
		Expect(transferEvents).To(Equal([]string{"Normal TransferLeader Requested leadership transfer to " + pod(0)}), "one event per target, not per re-ask")
		Expect(testutil.ToFloat64(actionsTotal.WithLabelValues("transfer_leader")) - transfersBefore).To(Equal(1.0))
	})

	It("does not remove a peer when the remaining Ready members are not a majority of the new configuration", func() {
		startCluster(5, 2, nil)
		simulate()
		fake.Lock()
		fake.Errors[pod(0)] = fmt.Errorf("refused")
		fake.Errors[pod(1)] = fmt.Errorf("refused")
		fake.Unlock()
		setReplicas(4)
		for range 3 {
			reconcileOnce()
		}
		Expect(meta.IsStatusConditionTrue(get().Status.Conditions, v1alpha1.ConditionAvailable)).To(BeTrue(), "3 of 5 Ready is Available")
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		Expect(condition(v1alpha1.ConditionProgressing).Reason).To(Equal("WaitingForQuorum"))
	})

	It("removes a dead member when the others are a majority of the new configuration", func() {
		startCluster(3, 0, nil)
		simulate()
		fake.Lock()
		fake.Errors[pod(2)] = fmt.Errorf("refused")
		fake.Unlock()
		setReplicas(2)
		reconcileOnce()
		reconcileOnce() // records that the removal is about to be asked for
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(2)}))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
	})

	It("transfers to a member that stays after the whole scale-down, else to one below the removed pod", func() {
		startCluster(3, 2, func(c *v1alpha1.ArcadeDBCluster) {
			c.Annotations = forceScaleDown()
		})
		simulate()
		fake.Lock()
		fake.Errors[pod(0)] = fmt.Errorf("refused")
		fake.Unlock()
		setReplicas(1)
		reconcileOnce() // records pod-2
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{"transfer:" + pod(2) + "->" + pod(1)}), "pod-0 is not Ready, pod-1 is the fallback")
	})

	It("ignores a stale cached status and reads the cluster from the API server", func() {
		startCluster(5, 0, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = v1alpha1.PVCDelete })
		createPVC("data-" + pod(4))
		simulate()
		// The cache still holds an old scale-down of pod-4; the server has none and wants 5.
		stale := get()
		stale.Spec.Replicas = 3
		stale.Status.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: 3, Removing: pod(4), Step: stepRemovePeer}
		r.Client = staleClient{Client: recordingClient{Client: k8sClient, log: log, conflicts: &conflicts}, stale: stale}

		for range 3 {
			reconcileOnce()
		}
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(log.snapshot()).To(BeEmpty(), "no replica change")
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		Expect(pvcExists("data-" + pod(4))).To(BeTrue())
		Expect(get().Status.ScaleDown).To(BeNil())
	})

	It("does not trust a peer list that does not name the leader", func() {
		shrunkBeforeRemove()
		fake.Lock()
		for _, m := range fake.Members {
			m.Peers = []arcade.Peer{{ID: pod(1)}}
		}
		fake.Unlock()
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(get().Status.ScaleDown).NotTo(BeNil())
		Expect(condition(v1alpha1.ConditionDegraded).Reason).To(Equal("PeerUnresolved"))
	})

	It("keeps a credentials Degraded reason over a scale one", func() {
		startCluster(5, 0, nil)
		fake.Lock()
		fake.Errors[pod(4)] = fmt.Errorf("login: %w", arcade.ErrUnauthorized)
		fake.Unlock()
		setReplicas(2)
		reconcileOnce()
		reconcileOnce()
		deg := condition(v1alpha1.ConditionDegraded)
		Expect(deg.Reason).To(Equal("Unauthorized"))
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(fake.CallsSnapshot()).To(BeEmpty())
	})

	It("repeats a step after a status conflict without harm", func() {
		startCluster(5, 0, nil)
		setReplicas(3)
		simulate()
		reconcileOnce() // records pod-4 as the one being removed
		Expect(get().Status.ScaleDown.Removing).To(Equal(pod(4)))

		reconcileOnce() // records that the removal is about to be asked for
		conflicts = 1
		reconcileOnce() // removes pod-4 and shrinks, but the status write conflicts
		Expect(get().Status.ScaleDown.Removing).To(Equal(pod(4)))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(4)))
		syncPods(4)

		conflicts = 1
		reconcileOnce() // repeats from the recorded step, conflicts again
		syncPods(4)
		drive(5, 20)
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
		calls := fake.CallsSnapshot()
		Expect(calls[len(calls)-1]).To(Equal("remove:" + pod(0) + ":" + pod(3)))
		for _, e := range log.snapshot() {
			if strings.HasPrefix(e, "replicas:") {
				Expect(e).To(BeElementOf("replicas:4", "replicas:3"))
			}
		}
		Expect(slices.Index(log.snapshot(), "replicas:4")).To(BeNumerically(">", slices.Index(log.snapshot(), "remove:"+pod(0)+":"+pod(4))))
	})

	It("does not shrink until the leader confirms the peer is gone (TestRemovePeerUnconfirmedNoShrink)", func() {
		startCluster(3, 0, nil)
		// RemovePeer "succeeds" (or answers 404), but the leader keeps listing pod-2.
		setReplicas(2)
		for range 4 {
			reconcileOnce()
		}
		Expect(removes(fake.CallsSnapshot())).To(BeNumerically(">=", 2), "the removal is asked again while unconfirmed")
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)), "no shrink before the leader confirms")
		sd := get().Status.ScaleDown
		Expect(sd).NotTo(BeNil())
		Expect(sd.Removing).To(Equal(pod(2)))
		Expect(sd.Step).To(Equal(stepRemovePeer))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse), "not Degraded before the step timeout")
		Expect(strings.Join(events(), "|")).NotTo(ContainSubstring("Normal RemovePeer"), "no removal is reported before it is confirmed")

		By("still listed after the step timeout: Degraded PeerStillPresent, and still no shrink")
		now = now.Add(11 * time.Minute)
		reconcileOnce()
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
		deg := condition(v1alpha1.ConditionDegraded)
		Expect(deg.Status).To(Equal(metav1.ConditionTrue))
		Expect(deg.Reason).To(Equal("PeerStillPresent"))
		Expect(deg.Message).To(ContainSubstring(pod(2)))

		By("once the leader no longer lists it, the StatefulSet shrinks")
		dropPeer(pod(2))
		reconcileOnce()
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Normal RemovePeer"))
		Expect(condition(v1alpha1.ConditionDegraded).Status).To(Equal(metav1.ConditionFalse))
	})

	It("confirms the removal from the leader in the reconcile that asked for it", func() {
		startCluster(3, 0, nil)
		simulate()
		setReplicas(2)
		reconcileOnce() // records pod-2
		reconcileOnce() // records that the removal is about to be asked for
		reconcileOnce() // removes, confirms, shrinks
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(2)}))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
	})

	It("consumes the force annotation once the forced scale-down finishes (TestForceScaleDownConsumed)", func() {
		startCluster(3, 0, nil)
		c := get()
		c.Annotations = forceScaleDown()
		c.Spec.Replicas = 1
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		simulate()
		reconcileOnce() // records pod-2
		Expect(get().Status.ScaleDown).NotTo(BeNil())
		Expect(get().Annotations).To(HaveKeyWithValue("arcadedb.com/force-scale-down", annotationOn), "kept while the scale-down runs")

		By("a status conflict on the reconcile that finishes keeps it for the retry")
		for range 10 {
			if get().Status.ScaleDown != nil && *getSts().Spec.Replicas == 2 && get().Status.ScaleDown.Removing == pod(1) {
				break
			}
			reconcileOnce()
			syncPods(2)
		}
		conflicts = 1
		reconcileOnce() // removes pod-1 and shrinks to 1, but the status write conflicts
		Expect(get().Status.ScaleDown).NotTo(BeNil())
		Expect(get().Annotations).To(HaveKey("arcadedb.com/force-scale-down"))

		drive(3, 20)
		Expect(*getSts().Spec.Replicas).To(Equal(int32(1)))
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(get().Annotations).NotTo(HaveKey("arcadedb.com/force-scale-down"), "a finished forced scale-down consumes the annotation")
	})

	It("leaves a pre-set force annotation alone while no scale-down runs", func() {
		startCluster(3, 0, func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = forceScaleDown() })
		reconcileOnce()
		reconcileOnce()
		Expect(get().Annotations).To(HaveKey("arcadedb.com/force-scale-down"))
	})

	It("ends the scale-down after the current pod when spec.replicas is raised", func() {
		startCluster(5, 0, nil)
		setReplicas(3)
		simulate()
		reconcileOnce() // records pod-4
		Expect(get().Status.ScaleDown.Removing).To(Equal(pod(4)))
		setReplicas(5)
		reconcileOnce() // records that the removal is about to be asked for
		reconcileOnce()
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(4)}))
		Expect(slices.Index(log.snapshot(), "replicas:4")).To(BeNumerically(">", 0))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)), "scale-up takes over")
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(condition(v1alpha1.ConditionProgressing).Reason).To(Equal("ScalingUp"))
	})

	It("stores startedAt before it asks for the removal", func() {
		startCluster(3, 0, nil)
		simulate()
		drop := fake.OnCall
		stored := false
		fake.OnCall = func(call string) {
			if strings.HasPrefix(call, "remove:") {
				stored = !get().Status.ScaleDown.StartedAt.IsZero()
			}
			drop(call)
		}
		setReplicas(2)
		reconcileOnce() // records pod-2
		reconcileOnce() // records that its removal is about to be asked for
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		sd := get().Status.ScaleDown
		Expect(sd.Step).To(Equal(stepRemovePeer))
		Expect(sd.StartedAt.Time).To(BeTemporally("==", now))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))

		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(2)}))
		Expect(stored).To(BeTrue(), "startedAt is in the API server when the leader is asked")
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
	})

	It("asks again after a lost status write, and removes the peer once", func() {
		startCluster(3, 0, nil)
		asked := 0
		fake.OnCall = func(call string) {
			log.add(call)
			if asked++; asked == 1 {
				return // the first request is lost
			}
			// pod-2 still runs and reports its peer id, as it does until the StatefulSet shrinks.
			fake.Lock()
			defer fake.Unlock()
			for _, m := range fake.Members {
				m.Peers = slices.DeleteFunc(m.Peers, func(p arcade.Peer) bool { return p.ID == pod(2) })
			}
		}
		setReplicas(2)
		reconcileOnce() // records pod-2

		By("the write of startedAt is lost: nothing was asked for")
		conflicts = 1
		reconcileOnce()
		Expect(conflicts).To(BeZero())
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(get().Status.ScaleDown.StartedAt.IsZero()).To(BeTrue())
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(get().Status.ScaleDown.StartedAt.IsZero()).To(BeFalse())

		By("the request and the write after it are lost: asked again")
		conflicts = 1
		reconcileOnce()
		Expect(conflicts).To(BeZero())
		Expect(removes(fake.CallsSnapshot())).To(Equal(1))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))

		By("the peer is removed and the write after it is lost: not asked again")
		conflicts = 1
		reconcileOnce()
		Expect(conflicts).To(BeZero())
		Expect(removes(fake.CallsSnapshot())).To(Equal(2))
		Expect(get().Status.ScaleDown.Step).To(Equal(stepRemovePeer))
		reconcileOnce()
		Expect(removes(fake.CallsSnapshot())).To(Equal(2))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
		Expect(get().Status.ScaleDown).To(BeNil())
	})

	It("does not count a Ready member that the leader does not list", func() {
		startCluster(5, 0, nil)
		simulate()
		all := []arcade.Peer{{ID: pod(0)}, {ID: pod(1)}, {ID: pod(2)}, {ID: pod(3)}, {ID: pod(4)}}
		leaderLists := func(peers ...arcade.Peer) {
			fake.Lock()
			defer fake.Unlock()
			fake.Members[pod(0)].Peers = peers
		}
		// pod-2 is missing, and pod-3 is only in the initial peer list.
		leaderLists(all[0], all[1], arcade.Peer{ID: pod(3), Removed: true}, all[4])
		setReplicas(4)
		for range 4 {
			reconcileOnce()
		}
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
		prog := condition(v1alpha1.ConditionProgressing)
		Expect(prog.Reason).To(Equal("WaitingForQuorum"))
		Expect(prog.Message).To(Equal(fmt.Sprintf("waiting for 3 Ready members besides %s before removing it, 2 are", pod(4))))

		By("it goes on once the leader lists enough of them")
		leaderLists(all...)
		drive(5, 20)
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":" + pod(4)}))
	})

	It("does not ask for a removal while the leader's peers cannot be read", func() {
		startCluster(3, 0, nil)
		lf := failLeaderLookup(0)
		setReplicas(2)
		for range 4 {
			lf.reset()
			reconcileOnce()
		}
		Expect(fake.CallsSnapshot()).To(BeEmpty())
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)))
		Expect(get().Status.ScaleDown.StartedAt.IsZero()).To(BeTrue())
		Expect(condition(v1alpha1.ConditionProgressing).Message).To(ContainSubstring("the peers of leader " + pod(0) + " cannot be read"))
	})

	It("ends the removal when the leader lists the peer only as `Removed`", func() {
		startCluster(3, 0, nil)
		fake.OnCall = func(call string) {
			log.add(call)
			// pod-2 is in the initial peer list, so the server goes on listing it.
			fake.Lock()
			defer fake.Unlock()
			for _, m := range fake.Members {
				for i := range m.Peers {
					if m.Peers[i].ID == pod(2) {
						m.Peers[i].Removed = true
					}
				}
			}
		}
		setReplicas(2)
		for range 4 {
			reconcileOnce()
		}
		now = now.Add(11 * time.Minute)
		reconcileOnce()
		deg := condition(v1alpha1.ConditionDegraded)
		Expect(deg.Status).To(Equal(metav1.ConditionFalse), "%s: %s", deg.Reason, deg.Message)
		Expect(removes(fake.CallsSnapshot())).To(Equal(1))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
		Expect(get().Status.ScaleDown).To(BeNil())
		Expect(strings.Join(events(), "|")).To(ContainSubstring(fmt.Sprintf("Normal RemovePeer Removed peer %s (%s) from the Raft group", pod(2), pod(2))))
	})
	// The Status calls to the leader in a reconcile: the observation, the count of the listed members, and one lookup before
	// and one after the request.
	DescribeTable("does not take the list of a server that leads no more for that of the leader",
		func(from int, refuses bool, asked int) {
			startCluster(5, 0, nil)
			d := &deposedLeader{Fake: fake, endpoint: pod(0), from: from, refuses: refuses,
				declared: []arcade.Peer{{ID: pod(0)}, {ID: pod(1)}, {ID: pod(2)}}}
			setReplicas(4)
			reconcileOnce() // records pod-4
			if asked > 0 {
				reconcileOnce() // records that the removal is about to be asked for
			}
			r.Arcade = func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return d, nil }
			for range 2 {
				d.calls = 0
				reconcileOnce()
				Expect(*getSts().Spec.Replicas).To(Equal(int32(5)))
				sd := get().Status.ScaleDown
				Expect(sd).NotTo(BeNil())
				Expect(sd.Removing).To(Equal(pod(4)))
				Expect(sd.Step).To(Equal(stepRemovePeer))
				Expect(sd.StartedAt.IsZero()).To(Equal(asked == 0))
			}
			Expect(removes(fake.CallsSnapshot())).To(Equal(asked))
			Expect(condition(v1alpha1.ConditionProgressing).Message).To(ContainSubstring(pod(0) + " does not lead any more"))

			By("it leads again and lists all five")
			r.Arcade = func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return fake, nil }
			drive(5, 20)
			Expect(removes(fake.CallsSnapshot())).To(Equal(asked + 1))
			Expect(*getSts().Spec.Replicas).To(Equal(int32(4)))
		},
		Entry("when the members are counted", 2, true, 0),
		Entry("before the request", 3, true, 0),
		Entry("after the request", 4, false, 2),
	)

	It("goes on until the leader lists no peer of the member under any id", func() {
		const reported = "raft-own"
		startCluster(3, 0, nil)
		simulate()
		fake.Lock()
		fake.Members[pod(2)].PeerID = reported
		for _, m := range fake.Members {
			m.Peers = []arcade.Peer{{ID: pod(0)}, {ID: pod(1)}, {ID: "x", Address: pod(2) + ".headless:2434"}, {ID: reported}}
		}
		fake.Unlock()
		setReplicas(2)
		reconcileOnce() // records pod-2
		reconcileOnce() // records that the removal is about to be asked for
		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":x"}))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(3)), "the reported id is still in the group")

		reconcileOnce()
		Expect(fake.CallsSnapshot()).To(Equal([]string{"remove:" + pod(0) + ":x", "remove:" + pod(0) + ":" + reported}))
		Expect(*getSts().Spec.Replicas).To(Equal(int32(2)))
	})
})
