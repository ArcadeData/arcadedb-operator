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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

const (
	nodeKind  = "Node"
	claimKind = "PersistentVolumeClaim"

	// wrote starts a note of a step that was stored, in done.
	wrote = "status "

	// Steps of a replacement; the second is also an Event.
	atVolumes, atPod = "DeleteVolumes", "DeletePod"
)

// replaceEnv is a tlsEnv whose members have volumes on nodes: every pod has a claim, bound to a volume of the node that
// has the ordinal of the pod.
type replaceEnv struct {
	*tlsEnv
	// inZone makes volumes that are bound to a zone and not to a node. Each node is the only one of its zone.
	inZone bool
	// silent are the members that do not answer, although their pod runs.
	silent map[int]bool
	// volumeOn is the node of the volumes of a claim template, when it is not that of the member.
	volumeOn map[string]int
	// unreadable is the kind whose reads fail, such as "Node".
	unreadable string
	// podUnreadable lets the read of a single pod fail. The list of the pods goes on working.
	podUnreadable bool
	// reads are the kinds of the nodes, volumes and claims that the operator read.
	reads []string
	// done is what the operator did for a replacement, in order: the removals of a peer, the deletions, and the step in each
	// write of the status that changes it.
	done []string
	// loseWrites lets the write of the status after each removal and deletion fail once, and acted is that one did.
	loseWrites, acted bool
	// before runs before a deletion or a write of the status reaches the API server.
	before func(what string)
	// refused is a deletion that the API server does not allow.
	refused string
	// keepsPeers is a leader that answers a removal and goes on listing the peer.
	keepsPeers bool
}

func newReplaceEnv() *replaceEnv {
	GinkgoHelper()
	e := &replaceEnv{tlsEnv: newTLSEnv(), silent: map[int]bool{}, volumeOn: map[string]int{}}
	e.play, e.built = e.kube, e.watchReads
	e.watchReads()
	remove := e.fake.OnCall
	e.fake.OnCall = func(call string) {
		if strings.HasPrefix(call, "remove:") {
			e.act(strings.ReplaceAll(call, e.name, "X"))
			if e.keepsPeers {
				return
			}
		}
		remove(call)
	}
	DeferCleanup(func() {
		for name := range e.nodes() {
			Expect(k8sClient.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
		}
	})
	return e
}

func (e *replaceEnv) act(what string) {
	e.done = append(e.done, what)
	e.acted = true
}

// noteStep notes the step that was stored, "" without a replacement, when it is another one than before.
func (e *replaceEnv) noteStep(c *v1alpha1.ArcadeDBCluster) {
	step, last := wrote, wrote
	if n := c.Status.NodeReplacement; n != nil {
		step += n.Step
	}
	for _, d := range e.done {
		if strings.HasPrefix(d, wrote) {
			last = d
		}
	}
	if step != last {
		e.done = append(e.done, step)
	}
}

// watchReads notes what both clients of the operator read of nodes, volumes and claims, and lets the unreadable fail. It also
// notes what the operator does for a replacement.
func (e *replaceEnv) watchReads() {
	GinkgoHelper()
	note := func(obj runtime.Object) error {
		gvk, err := k8sClient.GroupVersionKindFor(obj)
		if err != nil {
			return err
		}
		kind := strings.TrimSuffix(gvk.Kind, "List")
		if !slices.Contains([]string{nodeKind, "PersistentVolume", claimKind}, kind) {
			return nil
		}
		if _, ok := obj.(*metav1.PartialObjectMetadataList); kind == nodeKind && !ok {
			return errors.New("nodes are read with more than their metadata")
		}
		e.reads = append(e.reads, kind)
		if kind == e.unreadable {
			return apierrors.NewForbidden(corev1.Resource(strings.ToLower(kind)+"s"), "", errors.New("no permission"))
		}
		return nil
	}
	watch := func(cl client.WithWatch) client.WithWatch {
		return interceptor.NewClient(cl, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := note(obj); err != nil {
					return err
				}
				if _, ok := obj.(*corev1.Pod); ok && e.podUnreadable {
					return apierrors.NewForbidden(corev1.Resource("pods"), k.Name, errors.New("no permission"))
				}
				return cl.Get(ctx, k, obj, opts...)
			},
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := note(list); err != nil {
					return err
				}
				return cl.List(ctx, list, opts...)
			},
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				gvk, err := k8sClient.GroupVersionKindFor(obj)
				if err != nil {
					return err
				}
				what := "delete " + gvk.Kind + " " + strings.ReplaceAll(obj.GetName(), e.name, "X")
				if e.before != nil {
					e.before(what)
				}
				if what == e.refused {
					return apierrors.NewForbidden(corev1.Resource("persistentvolumeclaims"), obj.GetName(), errors.New("not now"))
				}
				if err := cl.Delete(ctx, obj, opts...); err != nil {
					return err
				}
				e.act(what)
				return nil
			},
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if e.before != nil {
					e.before("status")
				}
				if e.loseWrites && e.acted {
					e.acted = false
					return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("arcadedbclusters").GroupResource(), obj.GetName(), errors.New("lost"))
				}
				if err := cl.SubResource(sub).Update(ctx, obj, opts...); err != nil {
					return err
				}
				if c, ok := obj.(*v1alpha1.ArcadeDBCluster); ok {
					e.noteStep(c)
				}
				return nil
			},
		})
	}
	e.r.Client, e.r.APIReader = watch(e.r.Client.(client.WithWatch)), watch(e.r.APIReader.(client.WithWatch))
}

func (e *replaceEnv) node(i int) string { return fmt.Sprintf("%s-node-%d", e.name, i) }

func (e *replaceEnv) nodes() map[string]bool {
	GinkgoHelper()
	list := &corev1.NodeList{}
	Expect(k8sClient.List(ctx, list)).To(Succeed())
	names := map[string]bool{}
	for _, n := range list.Items {
		if strings.HasPrefix(n.Name, e.name+"-") {
			names[n.Name] = true
		}
	}
	return names
}

// loseNode deletes the Node. The pod goes with the next kube.
func (e *replaceEnv) loseNode(i int) {
	GinkgoHelper()
	Expect(k8sClient.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: e.node(i)}})).To(Succeed())
}

func (e *replaceEnv) returnNode(i int) {
	GinkgoHelper()
	Expect(k8sClient.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: e.node(i),
		Labels: map[string]string{corev1.LabelHostname: e.node(i), corev1.LabelTopologyZone: "zone-of-" + e.node(i)}}})).To(Succeed())
}

// claim is the data claim of the member, nil when there is none.
func (e *replaceEnv) claim(i int) *corev1.PersistentVolumeClaim {
	GinkgoHelper()
	pvc := &corev1.PersistentVolumeClaim{}
	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: "data-" + e.pod(i)}, pvc)
	if apierrors.IsNotFound(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())
	return pvc
}

// bindClaim makes the claim with its volume, on the node of the member or, when that is gone, on another one. Nothing here
// removes the finalizers that the API server adds, so they go at once.
func (e *replaceEnv) bindClaim(template corev1.PersistentVolumeClaim, i int) {
	GinkgoHelper()
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: template.Name + "-" + e.pod(i), Namespace: testNamespace}, Spec: template.Spec}
	Expect(k8sClient.Create(ctx, pvc)).To(Succeed())
	on, nodes := e.node(i), e.nodes()
	if n, ok := e.volumeOn[template.Name]; ok {
		on = e.node(n)
	}
	if !nodes[on] {
		for name := range nodes {
			on = name
		}
	}
	asks := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{on}}
	if e.inZone {
		asks.Key, asks.Values = corev1.LabelTopologyZone, []string{"zone-of-" + on}
	}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-" + string(pvc.UID)}, Spec: corev1.PersistentVolumeSpec{
		Capacity:               corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
		AccessModes:            []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		PersistentVolumeSource: corev1.PersistentVolumeSource{Local: &corev1.LocalVolumeSource{Path: "/data"}},
		ClaimRef:               &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: testNamespace, Name: pvc.Name, UID: pvc.UID},
		NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{asks}}}}},
	}}
	Expect(k8sClient.Create(ctx, pv)).To(Succeed())
	pv.Finalizers = nil
	Expect(k8sClient.Update(ctx, pv)).To(Succeed())
	pvc.Finalizers, pvc.Spec.VolumeName = nil, pv.Name
	Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
	pvc.Status.Phase = corev1.ClaimBound
	Expect(k8sClient.Status().Update(ctx, pvc)).To(Succeed())
}

// volumeNode is the node that the volume of the member can be used on, "" when it is gone.
func (e *replaceEnv) volumeNode(i int) string {
	GinkgoHelper()
	pv := &corev1.PersistentVolume{}
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: e.claim(i).Spec.VolumeName}, pv)).To(Succeed())
	asks := pv.Spec.NodeAffinity.Required.NodeSelectorTerms[0].MatchExpressions[0].Values[0]
	if on := strings.TrimPrefix(asks, "zone-of-"); e.nodes()[on] {
		return on
	}
	return ""
}

// kube plays the StatefulSet controller, the scheduler, the kubelet and the garbage collector of pods: a claim first, then the
// pod, which gets a node and is Ready only when its volume can be used. A pod of a node that is gone goes too.
func (e *replaceEnv) kube() {
	GinkgoHelper()
	sts := e.observeTemplate()
	if sts == nil {
		return
	}
	nodes, ready := e.nodes(), map[int]bool{}
	for name, p := range e.pods() {
		if ordinalOf(name) >= *sts.Spec.Replicas || !p.DeletionTimestamp.IsZero() || p.Spec.NodeName != "" && !nodes[p.Spec.NodeName] {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0)))).To(Succeed())
		}
	}
	pods := e.pods()
	for i := range int(*sts.Spec.Replicas) {
		for _, template := range sts.Spec.VolumeClaimTemplates {
			key := types.NamespacedName{Namespace: testNamespace, Name: template.Name + "-" + e.pod(i)}
			if apierrors.IsNotFound(k8sClient.Get(ctx, key, &corev1.PersistentVolumeClaim{})) {
				e.bindClaim(template, i)
			}
		}
		p := pods[e.pod(i)]
		if p == nil && !e.down[i] {
			p = e.createPod(sts, i)
		}
		if p == nil {
			continue
		}
		if on := e.volumeNode(i); p.Spec.NodeName == "" && on != "" {
			Expect(k8sClient.SubResource("binding").Create(ctx, p, &corev1.Binding{Target: corev1.ObjectReference{Kind: nodeKind, Name: on}})).To(Succeed())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(p), p)).To(Succeed())
			e.setReady(p)
		}
		ready[i] = p.Spec.NodeName != ""
	}
	e.joinGroup(sts, func(i int) bool { return ready[i] })
	e.answer(ready)
}

// answer lets the members that run answer, and moves the leadership to one of them when the leader is not among them.
func (e *replaceEnv) answer(ready map[int]bool) {
	e.fake.Lock()
	leads, next := false, -1
	for name, m := range e.fake.Members {
		i := int(ordinalOf(name))
		if !ready[i] || e.silent[i] {
			e.fake.Errors[name] = errors.New("no answer")
			continue
		}
		delete(e.fake.Errors, name)
		leads = leads || m.IsLeader
		if next < 0 || i < next {
			next = i
		}
	}
	e.fake.Unlock()
	if !leads && next >= 0 {
		e.lead(e.pod(next))
	}
}

// patient has a grace period that no spec about the time before a replacement gets to the end of.
func patient(c *v1alpha1.ArcadeDBCluster) {
	replacing(c)
	c.Spec.NodeReplacement.GracePeriod.Duration = 9999 * time.Hour
}

func replacing(c *v1alpha1.ArcadeDBCluster) {
	c.Spec.NodeReplacement = &v1alpha1.NodeReplacementSpec{Enabled: true, GracePeriod: metav1.Duration{Duration: 10 * time.Minute}}
}

// running is that of the tlsEnv, with a node for every member.
func (e *replaceEnv) running(replicas int32, change ...func(c *v1alpha1.ArcadeDBCluster)) {
	GinkgoHelper()
	for i := range int(replicas) {
		e.returnNode(i)
	}
	e.tlsEnv.running(replicas, change...)
	e.reads = nil
}

// lose takes the nodes of the members away, with their pods, and lets the operator look until it has nothing more to say.
func (e *replaceEnv) lose(members ...int) {
	GinkgoHelper()
	for _, i := range members {
		e.loseNode(i)
	}
	e.kube()
	e.settle()
}

// begin loses member 0, and stops once the start of its replacement is stored.
func (e *replaceEnv) begin() {
	GinkgoHelper()
	e.beginWith(0)
}

func (e *replaceEnv) beginWith(member int) {
	GinkgoHelper()
	e.lose(member)
	e.now = e.now.Add(10 * time.Minute)
	e.until("RemovePeer", e.reconcile)
}

// step is that of the replacement, "" without one.
func (e *replaceEnv) step() string {
	GinkgoHelper()
	if n := e.get().Status.NodeReplacement; n != nil {
		return n.Step
	}
	return ""
}

func (e *replaceEnv) until(step string, do func()) {
	GinkgoHelper()
	e.while(func() bool { return e.step() != step }, do)
}

func withArchives(c *v1alpha1.ArcadeDBCluster) {
	c.Spec.Storage.BackupsSize = new(resource.MustParse("1Gi"))
}

func (e *replaceEnv) backup(name, phase string) *v1alpha1.ArcadeDBBackup {
	GinkgoHelper()
	b := &v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: e.name + "-" + name, Namespace: testNamespace},
		Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: e.name}}
	Expect(k8sClient.Create(ctx, b)).To(Succeed())
	b.Status.Phase = phase
	Expect(k8sClient.Status().Update(ctx, b)).To(Succeed())
	return b
}

func (e *replaceEnv) runs() *RunReconciler {
	return &RunReconciler{Client: k8sClient, APIReader: k8sClient, Recorder: e.rec, Endpoint: testEndpoint,
		Arcade: func(_, _ string, _ []byte) (arcade.BackupClient, error) { return e.fake, nil }, Now: func() time.Time { return e.now }, WorkerImage: testWorker}
}

// lookAtBackup is a reconcile of the backup.
func (e *replaceEnv) lookAtBackup(name string) *v1alpha1.ArcadeDBBackup {
	GinkgoHelper()
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	_, err := (&ArcadeDBBackupReconciler{*e.runs()}).Reconcile(ctx, reconcile.Request{NamespacedName: key})
	Expect(err).NotTo(HaveOccurred())
	b := &v1alpha1.ArcadeDBBackup{}
	Expect(k8sClient.Get(ctx, key, b)).To(Succeed())
	return b
}

func (e *replaceEnv) lost() []v1alpha1.LostMember {
	GinkgoHelper()
	return e.get().Status.LostMembers
}

func (e *replaceEnv) template() string {
	GinkgoHelper()
	out, err := json.Marshal(e.sts().Spec.Template)
	Expect(err).NotTo(HaveOccurred())
	return string(out)
}

// pass lets the time pass, with a look of the operator every minute.
func (e *replaceEnv) pass(minutes int) {
	GinkgoHelper()
	for range minutes {
		e.now = e.now.Add(time.Minute)
		e.tick()
	}
}

func (e *replaceEnv) expectDegraded(reason string, messages ...string) {
	GinkgoHelper()
	cond := e.condition("Degraded")
	Expect(cond.Reason).To(Equal(reason), cond.Message)
	for _, m := range messages {
		Expect(cond.Message).To(ContainSubstring(m))
	}
}

var _ = Describe("Node replacement", func() {
	var e *replaceEnv
	BeforeEach(func() { e = newReplaceEnv() })

	at := func(t time.Time) string { return t.UTC().Format(time.RFC3339) }

	// refuseStatus lets the writes of the status fail, until the function that it returns is called.
	refuseStatus := func(err error) (end func()) {
		cl := e.r.Client
		e.r.Client = interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return err
			},
		})
		return func() { e.r.Client = cl }
	}

	removed, volumes, gone, started := "remove:X-1:X-0", "delete PersistentVolumeClaim data-X-0", "delete Pod X-0", "status RemovePeer"
	deleting := wrote + atVolumes
	archives := "delete PersistentVolumeClaim backups-X-0"
	// others are the pods of the members that are not replaced, which nobody may touch.
	others := func() map[string]types.UID {
		uids := map[string]types.UID{}
		for name, p := range e.pods() {
			if name != e.pod(0) {
				uids[name] = p.UID
			}
		}
		return uids
	}

	Context("detection", func() {
		It("reports a member whose node is gone, once, with the time of its replacement", func() {
			e.running(3, replacing)
			start := e.now
			e.lose(0)
			Expect(e.lost()).To(HaveLen(1))
			m := e.lost()[0]
			Expect(m.Pod).To(Equal(e.pod(0)))
			Expect(m.Node).To(Equal(e.node(0)))
			Expect(m.Since.Time).To(BeTemporally("==", start))
			Expect(m.OthersUpdated).To(HaveValue(BeTrue()))
			Expect(m.BlockedSince.IsZero()).To(BeTrue())
			e.expectDegraded("NodeLost", e.pod(0), e.node(0), at(start.Add(10*time.Minute)))
			e.pass(3)
			Expect(e.lost()[0].Since.Time).To(BeTemporally("==", start))
			Expect(strings.Count(e.events(), "NodeLost")).To(Equal(1), e.events())

			By("with a new operator")
			e.restartOperator()
			e.pass(6)
			Expect(e.lost()[0].Since.Time).To(BeTemporally("==", start))
			e.expectDegraded("NodeLost", at(start.Add(10*time.Minute)))
			Expect(e.step()).To(BeEmpty())
			e.pass(1)
			Expect(e.step()).To(Equal("RemovePeer"))
			e.tick()
			e.expectDegraded("NodeLost", "is being replaced")
			Expect(strings.Count(e.events(), "NodeLost")).To(Equal(1), e.events())
			Expect(e.deletes()).To(BeEmpty())
			Expect(e.claim(0)).NotTo(BeNil())
		})

		It("stores the loss before anything else", func() {
			e.running(3, replacing)
			e.loseNode(0)
			e.kube()
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.HA.ExtraArgs = []string{"-Darcadedb.x=1"} })
			e.stopAfterWrite = true
			e.reconcile()
			Expect(e.writes).To(Equal([]string{"status X"}))
			Expect(e.lost()).To(HaveLen(1))
		})

		It("does not report a member that is not lost", func() {
			e.running(3, replacing)

			By("a pod that still has its node, which is gone")
			e.loseNode(1)
			e.reconcile()
			Expect(e.lost()).To(BeEmpty())
			e.expectDegraded("AsExpected")
			e.returnNode(1)

			By("a node that is NotReady, with a pod that cannot be scheduled")
			n := &corev1.Node{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: e.node(2)}, n)).To(Succeed())
			n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown}}
			Expect(k8sClient.Status().Update(ctx, n)).To(Succeed())
			e.down[2] = true
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(2)], client.GracePeriodSeconds(0))).To(Succeed())
			e.settle()
			Expect(e.reads).To(ContainElement(nodeKind))
			Expect(e.lost()).To(BeEmpty())
			e.expectDegraded("AsExpected")
		})

		It("does not take the volume of a zone without nodes for lost", func() {
			e.inZone = true
			e.running(3, replacing)
			e.lose(0)
			Expect(e.pods()[e.pod(0)].Spec.NodeName).To(BeEmpty())
			Expect(e.reads).To(ContainElement(nodeKind))
			Expect(e.lost()).To(BeEmpty())
			e.expectDegraded("AsExpected")
		})

		It("uses the node keys of the operator", func() {
			e.inZone = true
			e.running(3, replacing)
			// Any label that has one value per node will do.
			e.r.NodeKeys = []string{corev1.LabelTopologyZone}
			e.lose(0)
			Expect(e.lost()).To(HaveLen(1))
			Expect(e.lost()[0].Node).To(Equal("zone-of-" + e.node(0)))
		})

		It("forgets a member whose claim somebody deleted, and one whose node is back, and starts at zero after that", func() {
			e.running(3, replacing)
			e.lose(0, 1)
			Expect(e.lost()).To(HaveLen(2))
			e.expectDegraded("NodeLost", e.pod(0), e.pod(1))
			Expect(strings.Count(e.events(), "NodeLost")).To(Equal(2), e.events())

			By("the claim")
			e.pass(3)
			Expect(k8sClient.Delete(ctx, e.claim(0))).To(Succeed())
			e.reconcile()
			Expect(e.lost()).To(HaveLen(1))
			Expect(e.lost()[0].Pod).To(Equal(e.pod(1)))

			By("the node")
			e.returnNode(1)
			e.settle()
			Expect(e.lost()).To(BeEmpty())
			e.expectDegraded("AsExpected")
			e.pass(3)
			e.lose(1)
			Expect(e.lost()[0].Since.Time).To(BeTemporally("==", e.now))
		})

		It("starts at zero after it was turned off and on, and reads nothing while it is off", func() {
			e.running(3, replacing)
			e.lose(0)
			e.pass(3)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.Enabled = false })
			e.reads = nil
			e.pass(3)
			Expect(e.lost()).To(BeEmpty())
			Expect(e.reads).To(BeEmpty())
			e.expectDegraded("AsExpected")
			e.edit(replacing)
			e.tick()
			Expect(e.lost()[0].Since.Time).To(BeTemporally("==", e.now))
		})

		It("reads nothing and changes nothing for a cluster without it", func() {
			e.running(3)
			template := e.template()
			e.lose(0)
			e.pass(11)
			Expect(e.reads).To(BeEmpty())
			Expect(e.lost()).To(BeEmpty())
			Expect(e.template()).To(Equal(template))
			e.expectDegraded("AsExpected")
			Expect(e.events()).NotTo(ContainSubstring("NodeLost"))
		})

		It("counts a new grace period from the same start", func() {
			e.running(3, replacing)
			start := e.now
			e.lose(0)
			e.pass(3)
			e.expectDegraded("NodeLost", at(start.Add(10*time.Minute)))
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = 2 * time.Minute })
			e.tick()
			Expect(e.lost()[0].Since.Time).To(BeTemporally("==", start))
			Expect(e.step()).To(Equal("RemovePeer"))
		})

		DescribeTable("says that it does not know, and changes nothing, while it cannot read", func(kind string) {
			e.running(3, replacing)
			e.lose(0)
			before := e.lost()
			e.unreadable = kind
			e.loseNode(1)
			e.kube()
			e.pass(1)
			e.expectDegraded("NodeLossUnknown", "forbidden", e.pod(0))
			now := e.lost()
			Expect(now).To(HaveLen(1))
			Expect(now[0].Since).To(Equal(before[0].Since))
			Expect(now[0].BlockedSince.Time).To(BeTemporally("==", e.now))
			e.pass(3)
			Expect(strings.Count(e.events(), "NodeLossUnknown")).To(Equal(1), e.events())

			e.unreadable = ""
			e.pass(1)
			Expect(e.lost()).To(HaveLen(2))
			Expect(e.lost()[0].Since).To(Equal(before[0].Since))
			e.expectDegraded("NodeLost")
		},
			Entry("nodes", nodeKind),
			Entry("volumes", "PersistentVolume"),
			Entry("claims", claimKind),
		)

		It("replaces the lowest ordinal of two first, and holds the template for it", func() {
			e.running(5, patient)
			template := e.template()
			e.lose(3, 1)
			Expect(e.lost()).To(HaveLen(2))
			Expect(e.lost()[0].Pod).To(Equal(e.pod(1)))
			for _, m := range e.lost() {
				Expect(m.OthersUpdated).To(HaveValue(BeTrue()))
			}
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
			e.pass(12)
			e.expectDegraded("NodeLost", e.pod(1)+" is replaced after the grace period", e.pod(3))
			Expect(e.template()).To(Equal(template))
		})

		It("never replaces one of two members, and says so", func() {
			e.running(2, replacing)
			template := e.template()
			e.lose(1)
			Expect(e.events()).To(And(ContainSubstring("NodeLost"), ContainSubstring("never"), Not(ContainSubstring("grace period"))))
			Expect(e.condition("Degraded").Message).NotTo(ContainSubstring("grace period"))
			e.expectDegraded("NodeLost", "10m0s")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.HA.ExtraArgs = []string{"-Darcadedb.x=1"} })
			e.pass(5)
			e.expectDegraded("NodeLost", "never")
			Expect(e.template()).To(Equal(template))
			e.pass(8)
			Expect(e.template()).NotTo(Equal(template))
			Expect(e.claim(1)).NotTo(BeNil())
			e.expectDegraded("NodeLost", "never", "go on")
		})

		It("says why no replacement comes, and since when", func() {
			e.running(3, replacing)
			e.lose(0)
			e.silent[2] = true
			e.kube()
			e.pass(2)
			Expect(e.lost()[0].BlockedSince.Time).To(BeTemporally("==", e.now.Add(-time.Minute)))
			e.expectDegraded("NodeLost", "1 of 3 members are Ready")
			e.silent[2] = false
			e.kube()
			e.pass(2)
			Expect(e.lost()[0].BlockedSince.IsZero()).To(BeTrue())
		})
	})

	Context("hold", func() {
		image := func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage }
		change := map[string]func(){
			"image": func() { e.edit(image) },
			"resources": func() {
				e.edit(func(c *v1alpha1.ArcadeDBCluster) {
					c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("123m")}
				})
			},
			"token": func() {
				e.setSecret(e.name+"-token", map[string][]byte{tokenKey: []byte(strings.Repeat("n", 40))})
				e.edit(func(c *v1alpha1.ArcadeDBCluster) {
					c.Spec.HA.ClusterToken = &v1alpha1.ClusterTokenSpec{SecretName: e.name + "-token"}
					c.Annotations[allowFullRestart] = annotationOn
				})
			},
			"certificate": func() { e.setSource(e.issue(e.ca, 3)) },
		}

		DescribeTable("keeps the pod template until a replacement could not start for too long", func(what string) {
			e.running(3, patient, e.withTLS)
			template := e.template()
			e.lose(1)
			change[what]()
			e.pass(4)
			Expect(e.template()).To(Equal(template))
			Expect(e.get().Status.SecurityRoll).To(BeNil())
			Expect(e.get().Status.FullRestart).To(BeNil())
			e.expectDegraded("NodeLost", "pod template")

			By("a minute without a majority")
			e.silent[2] = true
			e.kube()
			e.pass(1)
			e.silent[2] = false
			e.kube()
			e.pass(12)
			Expect(e.template()).To(Equal(template))

			By("one failed read")
			e.unreadable = nodeKind
			e.pass(1)
			e.unreadable = ""
			e.pass(12)
			Expect(e.template()).To(Equal(template))
			Expect(e.deletes()).To(BeEmpty())
			if what == "token" {
				Expect(e.get().Annotations).To(HaveKey(allowFullRestart), "the change still waits for it")
			}

			By("reads that keep failing")
			e.unreadable = nodeKind
			e.pass(9)
			Expect(e.template()).To(Equal(template))
			e.pass(4)
			Expect(e.template()).NotTo(Equal(template))
		},
			Entry("a new image", "image"),
			Entry("new resources", "resources"),
			Entry("a new token", "token"),
			Entry("a renewed certificate", "certificate"),
		)

		It("lets a change through that may repair a cluster without a majority", func() {
			e.running(3, replacing)
			template := e.template()
			e.lose(1)
			e.silent[2] = true
			e.kube()
			change["resources"]()
			e.pass(10)
			Expect(e.template()).To(Equal(template))
			e.pass(3)
			Expect(e.template()).NotTo(Equal(template))
		})

		It("keeps the template from an image that is in the spec before the loss is seen", func() {
			e.running(3, replacing)
			template := e.template()
			e.loseNode(0)
			e.kube()
			e.edit(image)
			e.settle()
			Expect(e.template()).To(Equal(template))
			Expect(e.lost()[0].OthersUpdated).To(HaveValue(BeTrue()))

			By("until the node is back")
			e.returnNode(0)
			e.settle()
			Expect(templateImage(e.sts())).To(Equal(otherImage))
			Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
		})

		It("writes a fixed image at once when the others do not run the template", func() {
			e.running(3, replacing)
			// The image changed while a backup ran: the template has it, and no upgrade has started.
			c, b := e.get(), e.backup("run", v1alpha1.PhaseRunning)
			c.Status.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = "arcadedata/arcadedb:broken" })
			e.settle()
			Expect(e.get().Status.Upgrade).To(BeNil())
			e.lose(1)
			Expect(e.lost()[0].OthersUpdated).To(HaveValue(BeFalse()))
			e.expectDegraded("NodeLost", b.Name)
			e.edit(image)
			e.tick()
			Expect(templateImage(e.sts())).To(Equal(otherImage))
		})

		It("keeps the last answer about the others while the StatefulSet has not observed its generation", func() {
			e.running(3, replacing)
			template := e.template()
			e.lose(1)
			sts := e.sts()
			sts.Spec.MinReadySeconds = 1
			Expect(k8sClient.Update(ctx, sts)).To(Succeed())
			Expect(sts.Status.ObservedGeneration).To(BeNumerically("<", sts.Generation))
			e.edit(image)
			for range 3 {
				e.reconcile()
			}
			Expect(e.lost()[0].OthersUpdated).To(HaveValue(BeTrue()))
			Expect(e.template()).To(Equal(template))
		})

		It("holds without an answer about the others", func() {
			e.running(3, replacing)
			template := e.template()
			sts := e.sts()
			sts.Spec.MinReadySeconds = 1
			e.loseNode(1)
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(1)], client.GracePeriodSeconds(0))).To(Succeed())
			Expect(k8sClient.Update(ctx, sts)).To(Succeed())
			e.edit(image)
			e.reconcile()
			Expect(e.lost()).To(HaveLen(1))
			Expect(e.lost()[0].OthersUpdated).To(BeNil())
			Expect(e.template()).To(Equal(template))
		})

		It("creates a deleted StatefulSet with the image that the members run", func() {
			e.running(3, replacing)
			e.lose(1)
			e.edit(image)
			Expect(k8sClient.Delete(ctx, e.sts())).To(Succeed())
			before := e.lost()
			e.reconcile()
			Expect(templateImage(e.sts())).To(Equal(testImage))
			Expect(e.lost()).To(Equal(before))
			e.expectDegraded("NodeLost", "StatefulSet")
			Expect(e.condition("Degraded").Message).NotTo(ContainSubstring("is due"))
		})

		It("writes the settings of a rolling restart that had started, and nothing else", func() {
			e.running(3, replacing, e.withTLS)
			e.setSource(e.issue(e.ca, 3))
			e.stopAfterWrite = true
			e.while(func() bool { return e.get().Status.SecurityRoll == nil }, e.reconcile)
			e.stopAfterWrite = false
			copyInUse := e.get().Status.TLS.SecretName
			Expect(mounted(e.sts().Spec.Template.Spec)).NotTo(Equal(copyInUse))
			e.restartOperator()
			e.loseNode(1)
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(1)], client.GracePeriodSeconds(0))).To(Succeed())
			change["resources"]()
			e.reconcile()
			Expect(e.lost()).To(HaveLen(1))
			Expect(mounted(e.sts().Spec.Template.Spec)).To(Equal(copyInUse))
			Expect(e.sts().Spec.Template.Spec.Containers[0].Resources.Requests).NotTo(HaveKeyWithValue(corev1.ResourceCPU, resource.MustParse("123m")))
		})

		It("does not hold back the full restart after an expired certificate", func() {
			e.running(3, replacing, e.withTLS)
			e.lose(1)
			expiry := e.get().Status.TLS.NotAfter.Time
			e.now = expiry.Add(time.Hour)
			e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) }))
			e.silent[0], e.silent[2] = true, true
			e.kube()
			e.tick()
			e.annotate(allowFullRestart)
			template := e.template()
			e.tick()
			Expect(e.get().Status.FullRestart).NotTo(BeNil())
			Expect(e.get().Status.FullRestart.Kind).To(Equal("Expired"))
			Expect(e.template()).NotTo(Equal(template))
		})

		DescribeTable("counts from the first look after a gap, as nobody knows what was in between", func(ended, back bool) {
			e.running(3, replacing)
			template := e.template()
			e.lose(1)
			e.silent[2] = true
			e.kube()
			if ended {
				e.pass(13)
			} else {
				e.pass(2)
			}
			Expect(e.lost()[0].BlockedSince.IsZero()).To(BeFalse())
			Expect(e.lost()[0].HoldEnded).To(Equal(ended))
			e.edit(image)
			e.silent[2] = !back
			e.kube()
			e.now = e.now.Add(30 * time.Minute)
			e.restartOperator()
			e.reconcile()
			Expect(e.template()).To(Equal(template), "nobody has looked yet")
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
			if back {
				e.pass(3)
				Expect(e.template()).To(Equal(template))
				return
			}
			Expect(e.lost()[0].BlockedSince.Time).To(BeTemporally("==", e.now))
			e.pass(9)
			Expect(e.template()).To(Equal(template))
			e.pass(4)
			Expect(templateImage(e.sts())).To(Equal(otherImage))
			e.expectDegraded("NodeLost", "go on")
		},
			Entry("the majority is back", false, true),
			Entry("the majority is still away", false, false),
			Entry("the hold had ended, and the majority is back", true, true),
			Entry("the hold had ended, and the majority is still away", true, false),
		)

		It("goes on counting from a status without the time of the last look", func() {
			e.running(3, replacing)
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(2)
			since := e.lost()[0].BlockedSince
			e.restartOperator()
			c := e.get()
			c.Status.LostMembers[0].BlockedSeen = metav1.Time{}
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			e.now = e.now.Add(3 * time.Minute)
			e.reconcile()
			Expect(e.lost()[0].BlockedSince).To(Equal(since))
			Expect(e.lost()[0].BlockedSeen.Time).To(BeTemporally("==", e.now))
		})

		It("does not count from a reconcile that failed before it looked at the members", func() {
			e.running(3, replacing, func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.UpgradePolicy.StepTimeout = metav1.Duration{Duration: time.Minute}
			})
			template := e.template()
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(1)
			Expect(e.lost()[0].BlockedSince.IsZero()).To(BeFalse())
			e.edit(image)
			e.now = e.now.Add(30 * time.Minute)
			e.restartOperator()
			reader := e.r.APIReader
			e.r.APIReader = interceptor.NewClient(reader.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Secret); ok {
						return errors.New("no connection")
					}
					return cl.Get(ctx, k, obj, opts...)
				},
			})
			_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
			Expect(err).To(MatchError(ContainSubstring("no connection")))
			Expect(e.lost()[0].BlockedSince.IsZero()).To(BeTrue())
			e.r.APIReader = reader
			e.now = e.now.Add(90 * time.Second)
			e.reconcile()
			Expect(e.lost()[0].BlockedSince.Time).To(BeTemporally("==", e.now))
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
			e.reconcile()
			Expect(e.template()).To(Equal(template))
		})

		It("counts anew when no reconcile got to the members for long, in the same process", func() {
			e.running(3, replacing)
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(13)
			Expect(e.lost()[0].HoldEnded).To(BeTrue())
			reader := e.r.APIReader
			e.r.APIReader = interceptor.NewClient(reader.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					return errors.New("no connection")
				},
			})
			_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
			Expect(err).To(HaveOccurred())
			e.r.APIReader = reader
			e.now = e.now.Add(30 * time.Minute)
			e.reconcile()
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
			Expect(e.lost()[0].BlockedSince.Time).To(BeTemporally("==", e.now))
		})

		It("does not count looks that could not be stored", func() {
			e.running(3, replacing)
			template := e.template()
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(1)
			since := e.lost()[0].BlockedSince
			Expect(since.IsZero()).To(BeFalse())
			e.edit(image)
			end := refuseStatus(errors.New("no space left"))
			for i := range 30 {
				e.silent[2] = i < 5 || i > 25
				e.kube()
				e.now = e.now.Add(time.Minute)
				_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
				Expect(err).To(MatchError(ContainSubstring("no space left")))
			}
			Expect(e.lost()[0].BlockedSince).To(Equal(since), "nothing was stored")
			end()
			e.reconcile()
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
			Expect(e.lost()[0].BlockedSince.Time).To(BeTemporally("==", e.now))
			e.reconcile()
			Expect(e.template()).To(Equal(template))
		})

		It("takes the end of the hold back before a deleted StatefulSet is created", func() {
			e.running(3, replacing)
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(13)
			Expect(e.lost()[0].HoldEnded).To(BeTrue())
			before := templateImage(e.sts())
			e.edit(image)
			Expect(k8sClient.Delete(ctx, e.sts())).To(Succeed())
			e.silent[2] = false
			e.now = e.now.Add(30 * time.Minute)
			e.restartOperator()
			e.reconcile()
			Expect(templateImage(e.sts())).To(Equal(before))
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
		})

		It("goes on counting after a conflict between two rare looks", func() {
			e.running(3, replacing)
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(1)
			since := e.lost()[0].BlockedSince
			e.now = e.now.Add(4 * time.Minute)
			end := refuseStatus(apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("arcadedbclusters").GroupResource(), e.name, errors.New("changed")))
			res, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeueConflict))
			end()
			e.reconcile()
			Expect(e.lost()[0].BlockedSince).To(Equal(since))
			Expect(e.lost()[0].BlockedSeen.Time).To(BeTemporally("==", e.now))
		})

		It("goes on counting when many clusters make the looks rare", func() {
			e.running(3, replacing)
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(1)
			since := e.lost()[0].BlockedSince
			for range 3 {
				e.now = e.now.Add(4 * time.Minute)
				e.reconcile()
				Expect(e.lost()[0].BlockedSince).To(Equal(since))
			}
			Expect(e.lost()[0].HoldEnded).To(BeTrue())
		})

		It("does not write the time of the last look at every look", func() {
			e.running(3, replacing)
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(1)
			seen := e.lost()[0].BlockedSeen
			Expect(seen.Time).To(BeTemporally("==", e.now))
			e.now = e.now.Add(29 * time.Second)
			e.reconcile()
			Expect(e.lost()[0].BlockedSeen).To(Equal(seen))
			e.now = e.now.Add(time.Second)
			e.reconcile()
			Expect(e.lost()[0].BlockedSeen.Time).To(BeTemporally("==", e.now))
		})

		It("goes on counting after a short restart of the operator", func() {
			e.running(3, replacing)
			e.lose(1)
			e.silent[2] = true
			e.kube()
			e.pass(6)
			since := e.lost()[0].BlockedSince
			e.now = e.now.Add(time.Minute)
			e.restartOperator()
			e.pass(1)
			Expect(e.lost()[0].BlockedSince).To(Equal(since))
			e.pass(5)
			Expect(e.lost()[0].HoldEnded).To(BeTrue())
			e.now = e.now.Add(time.Minute)
			e.restartOperator()
			e.pass(1)
			Expect(e.lost()[0].HoldEnded).To(BeTrue())
		})

		It("holds on when the clock jumps", func() {
			e.running(3, replacing)
			template := e.template()
			e.lose(1)
			e.edit(image)
			e.pass(1)
			e.now = e.now.Add(time.Hour)
			e.pass(3)
			Expect(e.template()).To(Equal(template))
		})

		It("goes on counting when a lower ordinal is lost too", func() {
			e.running(5, replacing)
			template := e.template()
			e.lose(3)
			e.edit(image)
			e.silent[1], e.silent[2] = true, true
			e.kube()
			e.pass(8)
			since := e.lost()[0].BlockedSince
			Expect(since.IsZero()).To(BeFalse())
			e.lose(0)
			Expect(e.lost()[0].Pod).To(Equal(e.pod(0)))
			Expect(e.lost()[0].BlockedSince).To(Equal(since))
			Expect(e.lost()[1].BlockedSince.IsZero()).To(BeTrue())
			Expect(e.template()).To(Equal(template))
			e.pass(5)
			Expect(templateImage(e.sts())).To(Equal(otherImage))
		})

		It("does not hold again when a lower ordinal is lost after the end of the hold", func() {
			e.running(5, replacing)
			e.lose(3)
			e.silent[1], e.silent[2] = true, true
			e.kube()
			e.pass(13)
			Expect(e.lost()[0].HoldEnded).To(BeTrue())
			e.lose(0)
			Expect(e.lost()[0].Pod).To(Equal(e.pod(0)))
			Expect(e.lost()[0].HoldEnded).To(BeTrue())
			Expect(e.lost()[1].HoldEnded).To(BeFalse())
			e.silent[1], e.silent[2] = false, false
			e.kube()
			e.pass(1)
			Expect(e.lost()[0].HoldEnded).To(BeFalse())
			Expect(e.lost()[0].BlockedSince.IsZero()).To(BeTrue())
		})

		It("lets the full restart after an expired certificate change the settings only", func() {
			e.running(3, patient, e.withTLS)
			e.lose(1)
			e.edit(image)
			change["resources"]()
			e.pass(1)
			expiry := e.get().Status.TLS.NotAfter.Time
			e.now = expiry.Add(time.Hour)
			e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) }))
			e.silent[0], e.silent[2] = true, true
			e.kube()
			e.tick()
			before := mounted(e.sts().Spec.Template.Spec)
			e.annotate(allowFullRestart)
			e.tick()
			Expect(e.get().Status.FullRestart).NotTo(BeNil())
			held := func(when string) {
				GinkgoHelper()
				spec := e.sts().Spec.Template.Spec
				Expect(mounted(spec)).NotTo(Equal(before), when)
				Expect(mounted(spec)).To(Equal(e.get().Status.TLS.SecretName), when)
				Expect(templateImage(e.sts())).To(Equal(testImage), when)
				Expect(spec.Containers[0].Resources.Requests).NotTo(HaveKeyWithValue(corev1.ResourceCPU, resource.MustParse("123m")), when)
			}
			held("when the restart starts")
			e.tick()
			held("once the StatefulSet controller has seen the template")
			for range 3 {
				e.tick()
				held("until the revision is recorded")
			}
			revision := e.get().Status.FullRestart.Revision
			Expect(revision).To(Equal(e.sts().Status.UpdateRevision))

			By("failing, as the lost member does not come back")
			e.silent[0], e.silent[2] = false, false
			for range 25 {
				e.pass(1)
				held("while the restart goes on without the lost member")
			}
			f := e.get().Status.FullRestart
			Expect(f).NotTo(BeNil())
			Expect(f.Failed).To(BeTrue())
			Expect(f.Step).To(Equal(v1alpha1.FullRestartStarting))
			Expect(f.Revision).To(Equal(revision))
			Expect(e.lost()).To(HaveLen(1))

			By("a replacement, which ends the restart and then the hold")
			e.edit(replacing)
			e.until("RemovePeer", e.tick)
			e.until("", func() {
				held("while the member is replaced")
				e.tick()
			})
			e.settle()
			Expect(e.get().Status.FullRestart).To(BeNil())
			Expect(e.lost()).To(BeEmpty())
			Expect(templateImage(e.sts())).To(Equal(otherImage))
			Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
		})

		It("writes the whole template for a full restart that was started before the member was lost", func() {
			e.running(3, replacing)
			e.edit(image)
			c := e.get()
			c.Status.FullRestart = &v1alpha1.FullRestartState{Kind: kindTemplate, Step: v1alpha1.FullRestartStopping, StartedAt: metav1.NewTime(e.now)}
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			e.loseNode(1)
			e.kube()
			e.restartOperator()
			e.reconcile()
			Expect(e.lost()).To(HaveLen(1))
			Expect(templateImage(e.sts())).To(Equal(otherImage))
		})

		It("does not take the last completed image for a deleted StatefulSet after a full restart", func() {
			e.running(3, replacing)
			e.lose(1)
			c := e.get()
			c.Status.FullRestart = &v1alpha1.FullRestartState{Kind: kindTemplate, Step: v1alpha1.FullRestartStarting, Revision: "rev-of-before", Failed: true}
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			e.edit(image)
			Expect(k8sClient.Delete(ctx, e.sts())).To(Succeed())
			e.reconcile()
			Expect(templateImage(e.sts())).To(Equal(otherImage))
		})

		It("lets the backup before an upgrade wait, without an end to its time", func() {
			e.running(3, patient)
			e.lose(1)
			e.edit(withGate)
			e.settle()
			p := e.get().Status.PreUpgrade
			Expect(p).NotTo(BeNil())
			look := func() *v1alpha1.ArcadeDBBackup { return e.lookAtBackup(p.BackupName) }
			for range 5 {
				e.pass(5)
				b := look()
				Expect(b.Status.Phase).To(Equal("Pending"))
				Expect(b.Status.Conditions[0].Reason).To(Equal("WaitingForNodeReplacement"))
			}
			Expect(e.get().Status.PreUpgrade.Phase).To(Equal("Backup"))
			Expect(e.get().Status.ActiveRun).To(BeNil())

			By("and start once the node is back")
			e.returnNode(1)
			e.kube()
			e.settle()
			b := look()
			Expect(b.Status.Conditions[0].Reason).NotTo(Equal("WaitingForNodeReplacement"))
		})
	})

	Context("steps", func() {
		It("takes them in order, and leaves the other members and the pod template alone", func() {
			e.running(3, replacing)
			before, template, old := others(), e.template(), e.claim(0)
			counted := func() (counts []float64) {
				for _, action := range []string{"replace_member", "remove_peer", "delete_pvc", "delete_pod"} {
					counts = append(counts, testutil.ToFloat64(actionsTotal.WithLabelValues(action)))
				}
				return counts
			}
			counters := counted()
			e.begin()
			Expect(e.done).To(Equal([]string{started}))
			n := e.get().Status.NodeReplacement
			Expect(n.Pod).To(Equal(e.pod(0)))
			Expect(n.Node).To(Equal(e.node(0)))
			Expect(n.Claims).To(Equal([]v1alpha1.LostClaim{{Name: "data-" + e.pod(0), UID: old.UID, Volume: old.Spec.VolumeName}}))
			Expect(n.PodUID).To(Equal(e.pods()[e.pod(0)].UID))
			Expect(n.OthersUpdated).To(HaveValue(BeTrue()))

			e.until("WaitForMember", func() {
				e.reconcile()
				Expect(e.condition("Progressing").Reason).To(Equal("ReplacingMember"))
				Expect(e.condition("Progressing").Message).To(And(ContainSubstring(e.pod(0)), ContainSubstring(e.step())))
			})
			e.until("", e.tick)
			Expect(e.done).To(Equal([]string{started, removed, deleting, volumes, "status DeletePod", gone, "status WaitForMember", wrote}))
			for i, now := range counted() {
				Expect(now-counters[i]).To(Equal(1.0), "%d", i)
			}
			Expect(others()).To(Equal(before))
			Expect(e.template()).To(Equal(template))
			Expect(e.claim(0).UID).NotTo(Equal(old.UID))
			Expect(podIsReady(e.pods()[e.pod(0)])).To(BeTrue())
			Expect(e.lost()).To(BeEmpty())
			for _, reason := range []string{"NodeLost", "NodeReplacementStarted", stepRemovePeer, "DeletePVC", atPod, "MemberReplaced"} {
				Expect(strings.Count(e.events(), " "+reason+" ")).To(Equal(1), reason+": "+e.events())
			}
			Expect(e.events()).To(MatchRegexp("DeletePVC [^|]*" + old.Spec.VolumeName))
			pv := &corev1.PersistentVolume{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: old.Spec.VolumeName}, pv)).To(Succeed())
			Expect(pv.DeletionTimestamp.IsZero()).To(BeTrue())
			e.settle()
			Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
			e.expectDegraded("AsExpected")
		})

		DescribeTable("repeats a step that may have been taken", func(prepare func(), kubeInBetween bool) {
			e.running(3, replacing, withArchives)
			before, template, old := others(), e.template(), e.claim(0)
			e.lose(0)
			e.now = e.now.Add(10 * time.Minute)
			prepare()
			step := e.reconcile
			if kubeInBetween {
				step = e.tick
			}
			e.until("RemovePeer", step)
			e.until("WaitForMember", step)
			e.until("", e.tick)
			e.stopAfterWrite, e.loseWrites = false, false
			e.settle()
			count := func(what string) int {
				return len(slices.DeleteFunc(slices.Clone(e.done), func(d string) bool { return d != what }))
			}
			Expect(count(volumes)).To(Equal(1), "%v", e.done)
			Expect(count(archives)).To(Equal(1), "%v", e.done)
			if kubeInBetween {
				// The old pod may have got the new volume, and a node with it.
				Expect(count(gone)).To(BeNumerically("<=", 1), "%v", e.done)
			} else {
				Expect(count(gone)).To(Equal(1), "%v", e.done)
			}
			Expect(others()).To(Equal(before))
			Expect(e.template()).To(Equal(template))
			Expect(e.claim(0).UID).NotTo(Equal(old.UID))
			Expect(podIsReady(e.pods()[e.pod(0)])).To(BeTrue())
			Expect(e.lost()).To(BeEmpty())
			e.expectDegraded("AsExpected")
		},
			Entry("after a stop at every write", func() { e.stopAfterWrite = true }, false),
			Entry("after a stop at every write, with Kubernetes at work in between", func() { e.stopAfterWrite = true }, true),
			Entry("after a lost write of the status", func() { e.loseWrites = true }, false),
			Entry("after a lost write of the status, with Kubernetes at work in between", func() { e.loseWrites = true }, true),
		)

		It("deletes the second claim after a stop between the two, whatever became of the node", func() {
			e.running(3, replacing, withArchives)
			e.begin()
			e.until(atVolumes, e.reconcile)
			e.stopAfterWrite = true
			e.reconcile()
			e.stopAfterWrite = false
			Expect(e.claim(0)).To(BeNil())
			Expect(e.done[len(e.done)-1]).To(Equal(volumes))
			e.returnNode(0)
			e.reconcile()
			Expect(e.done[len(e.done)-2:]).To(Equal([]string{archives, "status DeletePod"}))
		})

		It("deletes only the claim whose node is gone", func() {
			e.volumeOn["backups"] = 1
			e.running(3, replacing, withArchives)
			e.begin()
			e.until("", e.tick)
			Expect(e.done).To(ContainElement(volumes))
			Expect(e.done).NotTo(ContainElement(archives))
		})

		It("leaves a claim with another uid alone", func() {
			e.running(3, replacing)
			e.begin()
			e.until(atVolumes, e.reconcile)
			var other types.UID
			e.before = func(what string) {
				if what == volumes && other == "" {
					Expect(k8sClient.Delete(ctx, e.claim(0))).To(Succeed())
					e.kube()
					other = e.claim(0).UID
				}
			}
			e.until("", e.tick)
			Expect(other).NotTo(BeEmpty())
			Expect(e.claim(0).UID).To(Equal(other))
			Expect(e.done).NotTo(ContainElement(volumes))
		})

		It("leaves a pod with another uid alone", func() {
			e.running(3, replacing)
			e.begin()
			e.until(atPod, e.reconcile)
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(0)], client.GracePeriodSeconds(0))).To(Succeed())
			uid := e.createPod(e.sts(), 0).UID
			e.until("WaitForMember", e.reconcile)
			Expect(e.pods()[e.pod(0)].UID).To(Equal(uid))
			e.until("", e.tick)
			Expect(e.done).NotTo(ContainElement(gone))
		})

		It("leaves the pod alone when it gets a node between the read and the delete", func() {
			e.running(3, replacing)
			e.begin()
			uid := e.pods()[e.pod(0)].UID
			e.until(atPod, e.reconcile)
			tried := 0
			e.before = func(what string) {
				if what == gone {
					tried++
					e.kube()
					Expect(e.pods()[e.pod(0)].Spec.NodeName).NotTo(BeEmpty())
				}
			}
			e.until("", e.tick)
			Expect(tried).To(Equal(1))
			Expect(e.pods()[e.pod(0)].UID).To(Equal(uid))
			Expect(e.done).NotTo(ContainElement(gone))
		})

		It("removes the peer again when it is back in the group before the first deletion", func() {
			e.running(3, replacing)
			e.begin()
			e.until(atVolumes, e.reconcile)
			e.fake.Lock()
			e.fake.Members[e.pod(0)] = &arcade.Member{PeerID: e.pod(0), LeaderID: e.pod(1)}
			e.listPeers()
			e.fake.Unlock()
			e.reconcile()
			Expect(e.step()).To(Equal("RemovePeer"))
			Expect(e.claim(0)).NotTo(BeNil())
			e.until("", e.tick)
			Expect(e.done[:6]).To(Equal([]string{started, removed, deleting, started, removed, deleting}))
		})

		It("asks for no removal of a member that never joined", func() {
			e.running(3, replacing)
			e.lose(0)
			e.fake.Lock()
			delete(e.fake.Members, e.pod(0))
			e.listPeers()
			e.fake.Unlock()
			e.now = e.now.Add(10 * time.Minute)
			e.until("RemovePeer", e.reconcile)
			e.until("", e.tick)
			Expect(e.done[:3]).To(Equal([]string{started, deleting, volumes}))
		})

		// Each of these keeps a step from being taken. The function that comes back takes it away again.
		obstacles := map[string]func() func(){
			"the majority is lost": func() func() {
				e.silent[2] = true
				e.kube()
				return func() { e.silent[2] = false; e.kube() }
			},
			"the leader does not list a Ready member": func() func() {
				e.fake.Lock()
				defer e.fake.Unlock()
				m := e.fake.Members[e.pod(1)]
				m.Peers = slices.DeleteFunc(slices.Clone(m.Peers), func(p arcade.Peer) bool { return p.ID == e.pod(2) })
				return e.kube
			},
			"the list of the leader proves nothing": func() func() {
				e.fake.Lock()
				defer e.fake.Unlock()
				e.fake.Members[e.pod(1)].Peers = nil
				return e.kube
			},
			"the nodes cannot be read": func() func() {
				e.unreadable = nodeKind
				return func() { e.unreadable = "" }
			},
			"the claims cannot be read": func() func() {
				e.unreadable = claimKind
				return func() { e.unreadable = "" }
			},
			"a run holds the cluster": func() func() {
				b := e.backup("run", v1alpha1.PhaseRunning)
				c := e.get()
				c.Status.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
				Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
				return func() { Expect(k8sClient.Delete(ctx, b)).To(Succeed()) }
			},
		}
		blocked := append(make([]any, 0, 1+2*len(obstacles)), func(step, what string) {
			e.running(3, replacing, withArchives)
			e.begin()
			e.until(step, e.reconcile)
			clear := obstacles[what]()
			taken := slices.Clone(e.done)
			for range 3 {
				e.reconcile()
			}
			Expect(e.done).To(Equal(taken))
			Expect(e.claim(0)).To(HaveValue(HaveField("DeletionTimestamp", BeNil())))
			Expect(e.pods()).To(HaveKey(e.pod(0)))
			Expect(e.step()).To(Equal(step))
			if clear != nil {
				clear()
				e.until("", e.tick)
				Expect(e.done).To(ContainElements(removed, volumes, archives))
			}
		})
		for _, step := range []string{stepRemovePeer, atVolumes} {
			for _, what := range slices.Sorted(maps.Keys(obstacles)) {
				blocked = append(blocked, Entry("at "+step+", while "+what, step, what))
			}
		}
		DescribeTable("does not go on", blocked...)

		It("does nothing in the reconcile that creates a missing StatefulSet", func() {
			e.running(3, replacing)
			e.begin()
			Expect(k8sClient.Delete(ctx, e.sts())).To(Succeed())
			e.reconcile()
			Expect(e.sts()).NotTo(BeNil())
			Expect(e.done).To(Equal([]string{started}))
		})

		It("forgets the second claim when its node is back before the first deletion, and stores that first", func() {
			e.volumeOn["backups"] = 3
			e.returnNode(3)
			e.running(3, replacing, withArchives)
			e.loseNode(3)
			e.begin()
			Expect(e.get().Status.NodeReplacement.Claims).To(HaveLen(2))
			e.until(atVolumes, e.reconcile)
			e.returnNode(3)
			e.reconcile()
			Expect(e.claim(0)).NotTo(BeNil())
			Expect(e.get().Status.NodeReplacement.Claims).To(HaveLen(1))
			e.until("", e.tick)
			Expect(e.done).NotTo(ContainElement(archives))
		})

		It("does not take a deletion of the second claim by somebody else for its own", func() {
			e.running(3, replacing, withArchives)
			e.begin()
			e.until(atVolumes, e.reconcile)
			key := metav1.ObjectMeta{Name: "backups-" + e.pod(0), Namespace: testNamespace}
			Expect(k8sClient.Delete(ctx, &corev1.PersistentVolumeClaim{ObjectMeta: key})).To(Succeed())
			e.returnNode(0)
			for range 3 {
				e.reconcile()
			}
			Expect(e.claim(0)).To(HaveValue(HaveField("DeletionTimestamp", BeNil())))
		})

		It("deletes nothing else while the deletion of the first claim is refused", func() {
			e.running(3, replacing, withArchives)
			e.begin()
			e.refused = volumes
			e.until(atVolumes, e.reconcile)
			taken := slices.Clone(e.done)
			for range 3 {
				e.reconcile()
			}
			Expect(e.done).To(Equal(taken))
			Expect(e.condition("Progressing").Message).To(ContainSubstring("not now"))
			e.refused = ""
			e.until("", e.tick)
			Expect(e.done).To(ContainElements(volumes, archives))
		})

		It("waits for a claim that a finalizer keeps, with the pod", func() {
			e.running(3, replacing)
			e.begin()
			pvc := e.claim(0)
			pvc.Finalizers = []string{"example.com/keep"}
			Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
			e.until(atVolumes, e.reconcile)
			for range 3 {
				e.reconcile()
			}
			Expect(e.step()).To(Equal(atVolumes))
			Expect(e.condition("Progressing").Message).To(ContainSubstring("data-" + e.pod(0)))
			Expect(e.pods()).To(HaveKey(e.pod(0)))
			pvc = e.claim(0)
			pvc.Finalizers = nil
			Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
			e.until("", e.tick)
			Expect(strings.Count(e.events(), " DeletePVC ")).To(Equal(1), e.events())
		})

		// member changes what the new member and the leader say.
		member := func(change func(m, leader *arcade.Member)) {
			e.fake.Lock()
			defer e.fake.Unlock()
			change(e.fake.Members[e.pod(0)], e.fake.Members[e.pod(1)])
		}
		DescribeTable("ends only when the new member", func(without, with func(m, leader *arcade.Member)) {
			e.running(3, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.MaxLag = 5 })
			e.begin()
			e.until("WaitForMember", e.reconcile)
			e.kube()
			ready := func(status corev1.ConditionStatus) {
				p := e.pods()[e.pod(0)]
				p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}
				Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
			}
			if without == nil {
				ready(corev1.ConditionFalse)
			} else {
				member(without)
			}
			for range 3 {
				e.reconcile()
			}
			Expect(e.step()).To(Equal("WaitForMember"))
			Expect(e.events()).NotTo(ContainSubstring("MemberReplaced"))
			if with == nil {
				ready(corev1.ConditionTrue)
			} else {
				member(with)
			}
			e.until("", e.reconcile)
			Expect(e.events()).To(ContainSubstring("MemberReplaced"))
		},
			Entry("is Ready", nil, nil),
			Entry("is listed by the leader",
				func(_, l *arcade.Member) { l.Peers = []arcade.Peer{{ID: l.PeerID}} },
				func(m, l *arcade.Member) { l.Peers = []arcade.Peer{{ID: l.PeerID}, {ID: m.PeerID}} }),
			Entry("follows that leader",
				func(m, _ *arcade.Member) { m.LeaderID = "" },
				func(m, l *arcade.Member) { m.LeaderID = l.PeerID }),
			Entry("has caught up",
				func(m, _ *arcade.Member) { m.LeaderCommitIndex = 6 },
				func(m, _ *arcade.Member) { m.AppliedIndex = 1 }),
		)

		waiting := func(reason string) func(p *corev1.Pod) {
			return func(p *corev1.Pod) {
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: p.Spec.Containers[0].Name,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}}}
			}
		}
		DescribeTable("lets a fixed template reach a new pod that cannot start", func(state func(p *corev1.Pod), old, deleted bool) {
			e.running(3, replacing)
			e.begin()
			e.until("WaitForMember", e.reconcile)
			before := others()
			p := e.createPod(e.sts(), 0)
			if old {
				p.Labels["controller-revision-hash"] = "rev-of-before"
				Expect(k8sClient.Update(ctx, p)).To(Succeed())
			}
			state(p)
			Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
			taken := len(e.done)
			for range 2 {
				e.reconcile()
			}
			if deleted {
				Expect(e.done[taken:]).To(Equal([]string{gone}))
			} else {
				Expect(e.done[taken:]).To(BeEmpty())
				Expect(e.pods()[e.pod(0)].UID).To(Equal(p.UID))
			}
			Expect(e.step()).To(Equal("WaitForMember"))
			Expect(others()).To(Equal(before))
		},
			Entry("ImagePullBackOff", waiting("ImagePullBackOff"), true, true),
			Entry("CrashLoopBackOff", waiting("CrashLoopBackOff"), true, true),
			Entry("Unschedulable", func(p *corev1.Pod) {
				p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
			}, true, true),
			Entry("but not one that runs", func(p *corev1.Pod) {
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: p.Spec.Containers[0].Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
			}, true, false),
			Entry("nor one that has that template", waiting("ImagePullBackOff"), false, false),
		)

		It("replaces the second of two lost members once the first is over", func() {
			e.running(5, replacing)
			e.lose(1, 0)
			e.now = e.now.Add(10 * time.Minute)
			e.until("RemovePeer", e.reconcile)
			Expect(e.get().Status.NodeReplacement.Pod).To(Equal(e.pod(0)))
			e.until("WaitForMember", e.reconcile)
			for range 3 {
				// Not caught up yet: its pod is not there.
				e.reconcile()
			}
			Expect(e.get().Status.NodeReplacement.Pod).To(Equal(e.pod(0)))
			e.until("", e.tick)
			e.until("RemovePeer", e.tick)
			Expect(e.get().Status.NodeReplacement.Pod).To(Equal(e.pod(1)))
			e.until("", e.tick)
			e.settle()
			at := func(what string) int { return slices.Index(e.done, what) }
			Expect(at(wrote)).To(BeNumerically("<", at("delete PersistentVolumeClaim data-X-1")), "%v", e.done)
			Expect(at(wrote)).To(BeNumerically("<", slices.IndexFunc(e.done, func(d string) bool { return strings.HasPrefix(d, "remove:") && strings.HasSuffix(d, "X-1") })))
			Expect(e.lost()).To(BeEmpty())
			e.expectDegraded("AsExpected")
		})

		It("starts at the same time as a run only once", func() {
			e.running(3, replacing)
			e.lose(0)
			b := e.backup("run", v1alpha1.PhasePending)
			ref := v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
			runs := e.runs()

			By("the run is first")
			e.now = e.now.Add(10 * time.Minute)
			e.before = func(what string) {
				if what == "status" {
					e.before = nil
					Expect(runs.claimRun(ctx, e.get(), ref)).To(BeTrue())
				}
			}
			e.reconcile()
			Expect(e.step()).To(BeEmpty())
			Expect(e.get().Status.ActiveRun).To(HaveValue(Equal(ref)))
			Expect(runs.releaseRun(ctx, e.get(), ref)).To(Succeed())

			By("the replacement is first")
			stale := e.get()
			e.until("RemovePeer", e.reconcile)
			_, err := runs.claimRun(ctx, stale, ref)
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
			Expect(e.get().Status.ActiveRun).To(BeNil())
		})

		It("waits for a run that is under way, and goes ahead of one that is pending", func() {
			e.running(3, replacing, func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.Backup = &v1alpha1.BackupDefaults{Destination: v1alpha1.S3Destination{Bucket: "b", CredentialsSecretRef: "keys"}}
			})
			first := e.backup("first", v1alpha1.PhaseRunning)
			ref := v1alpha1.RunRef{Kind: kindBackup, Name: first.Name, UID: first.UID}
			c := e.get()
			c.Status.ActiveRun = &ref
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			second := e.backup("second", v1alpha1.PhasePending)
			look := func() string {
				GinkgoHelper()
				b := e.lookAtBackup(second.Name)
				Expect(b.Status.Phase).To(Equal(v1alpha1.PhasePending))
				return b.Status.Conditions[0].Reason
			}
			e.lose(0)
			e.pass(12)
			Expect(e.step()).To(BeEmpty())
			Expect(e.done).To(BeEmpty())
			e.expectDegraded("NodeLost", first.Name)
			Expect(look()).To(Equal("WaitingForRun"))

			By("the end of the first")
			Expect(e.runs().releaseRun(ctx, e.get(), ref)).To(Succeed())
			first.Status.Phase = v1alpha1.PhaseSucceeded
			Expect(k8sClient.Status().Update(ctx, first)).To(Succeed())
			Expect(look()).To(Equal("WaitingForNodeReplacement"))
			e.until("RemovePeer", e.reconcile)
			for _, step := range []string{atVolumes, atPod, "WaitForMember"} {
				Expect(look()).To(Equal("WaitingForNodeReplacement"))
				e.until(step, e.reconcile)
			}
			Expect(look()).To(Equal("WaitingForNodeReplacement"))
			e.until("", e.tick)
			e.settle()
			reason, msg := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: second.Name, UID: second.UID})
			Expect(reason).To(BeEmpty(), msg)
		})

		It("lets pending runs go on when the member that waited for a run is not lost any more", func() {
			e.running(3, replacing)
			first := e.backup("first", v1alpha1.PhaseRunning)
			c := e.get()
			c.Status.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: first.Name, UID: first.UID}
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			e.lose(0)
			e.pass(12)
			Expect(e.condition("Progressing").Reason).To(Equal("ReplacingMember"))
			e.returnNode(0)
			e.settle()
			Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
		})
	})

	Context("overtaken", func() {
		image := func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage }
		turnOff := func() { e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.Enabled = false }) }
		// anyRun is a run that no status knows.
		anyRun := v1alpha1.RunRef{Kind: kindBackup, Name: "unknown-run", UID: "1"}
		mayRun := func() string {
			GinkgoHelper()
			reason, _ := runBlocked(e.get(), anyRun)
			return reason
		}
		// keepClaim lets a finalizer of somebody else keep the data claim of member 0. The function takes it away.
		keepClaim := func() func() {
			GinkgoHelper()
			set := func(finalizers ...string) {
				pvc := e.claim(0)
				pvc.Finalizers = finalizers
				Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
			}
			set("example.com/keep")
			return func() { set() }
		}
		// silence lets a member run without an answer.
		silence := func(member int, silent bool) {
			e.silent[member] = silent
			e.kube()
		}
		// late lets the time of a step pass.
		late := func() { e.now = e.now.Add(11 * time.Minute) }

		reasons := map[string]func(){
			"the node is back": func() { e.returnNode(0) },
			"it is turned off": func() { turnOff() },
			"the pod has a node": func() {
				p := e.pods()[e.pod(0)]
				Expect(k8sClient.SubResource("binding").Create(ctx, p, &corev1.Binding{Target: corev1.ObjectReference{Kind: nodeKind, Name: e.node(1)}})).To(Succeed())
			},
			"a full restart is under way": func() {
				c := e.get()
				c.Status.FullRestart = &v1alpha1.FullRestartState{Kind: kindTemplate, Step: v1alpha1.FullRestartStarting,
					Revision: e.sts().Status.UpdateRevision, StartedAt: metav1.NewTime(e.now)}
				Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			},
		}
		dropped := make([]any, 0, 1+2*len(reasons))
		dropped = append(dropped, func(step, what string) {
			e.running(3, replacing, withArchives)
			e.begin()
			e.until(step, e.reconcile)
			uid, taken := e.claim(0).UID, slices.Clone(e.done)
			reasons[what]()
			e.until("", e.reconcile)
			for range 3 {
				e.reconcile()
			}
			Expect(e.done).To(Equal(append(taken, wrote)))
			Expect(e.claim(0)).To(HaveValue(And(HaveField("UID", uid), HaveField("DeletionTimestamp", BeNil()))))
			Expect(strings.Count(e.events(), " NodeReplacementCancelled ")).To(Equal(1), e.events())
			Expect(e.events()).NotTo(ContainSubstring("MemberReplaced"))
			Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
			if what == "a full restart is under way" {
				Expect(e.lost()).To(HaveLen(1))
				Expect(e.lost()[0].DroppedAt.IsZero()).To(BeFalse())
				e.expectDegraded("NodeLost", "a full restart is under way")
				return
			}
			Expect(e.lost()).To(BeEmpty())
			Expect(mayRun()).To(BeEmpty())
		})
		for _, step := range []string{"RemovePeer", atVolumes} {
			for _, what := range slices.Sorted(maps.Keys(reasons)) {
				dropped = append(dropped, Entry("at "+step+", as "+what, step, what))
			}
		}
		DescribeTable("is dropped before the first deletion", dropped...)

		It("lets the member go on with its old volume when the node is back, and what was held", func() {
			e.running(3, replacing)
			uid := e.claim(0).UID
			e.begin()
			e.edit(image)
			e.until(atVolumes, e.reconcile)
			Expect(e.done).To(ContainElement(removed))
			e.returnNode(0)
			e.until("", e.tick)
			e.settle()
			Expect(e.claim(0).UID).To(Equal(uid))
			Expect(e.lost()).To(BeEmpty())
			Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
			e.expectDegraded("AsExpected")
		})

		DescribeTable("says after it was turned off whether the member is out of the Raft group", func(prepare func(), out bool) {
			e.running(3, replacing)
			e.begin()
			prepare()
			turnOff()
			e.until("", e.reconcile)
			matches := ContainSubstring("is out of the Raft group")
			if !out {
				matches = Not(matches)
			}
			Expect(e.events()).To(And(ContainSubstring("NodeReplacementCancelled"), matches))
			Expect(e.condition("Progressing").Message).To(matches)
			e.expectDegraded("AsExpected")
		},
			Entry("before the removal", func() {}, false),
			Entry("after the removal", func() { e.until(atVolumes, e.reconcile) }, true),
			Entry("after a removal that the status does not know", func() {
				e.loseWrites = true
				e.while(func() bool { return !slices.Contains(e.done, removed) }, e.reconcile)
				e.loseWrites = false
				Expect(e.step()).To(Equal("RemovePeer"))
			}, true),
		)

		// Both keep the record, and the grace period of the member is not over any more.
		longer := func() {
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.NodeReplacement.GracePeriod.Duration = 40 * time.Minute })
		}
		goneAgain := func() {
			first := e.lost()[0].Since
			// The operator stops each time that it has stored what it saw.
			e.stopAfterWrite = true
			e.returnNode(0)
			e.now = e.now.Add(time.Minute)
			e.while(func() bool { return len(e.lost()) > 0 }, e.reconcile)
			e.loseNode(0)
			e.now = e.now.Add(time.Minute)
			e.while(func() bool { return len(e.lost()) == 0 }, e.reconcile)
			e.stopAfterWrite = false
			Expect(e.lost()[0].Since).NotTo(Equal(first))
			Expect(e.step()).NotTo(BeEmpty())
			e.now = e.now.Add(time.Minute)
		}
		DescribeTable("is dropped at once when its grace period is not over any more, and starts again at the end of that", func(step string, change func()) {
			e.running(3, replacing)
			uid := e.claim(0).UID
			e.begin()
			e.until(step, e.reconcile)
			waiting := e.backup("waiting", v1alpha1.PhasePending)
			ref := v1alpha1.RunRef{Kind: kindBackup, Name: waiting.Name, UID: waiting.UID}
			claims := func() bool {
				GinkgoHelper()
				claimed, err := e.runs().claimRun(ctx, e.get(), ref)
				Expect(err).NotTo(HaveOccurred())
				return claimed
			}
			Expect(claims()).To(BeFalse())
			taken := slices.Clone(e.done)
			change()
			// The harness also keeps an Event that an operator gave after it was stopped.
			before, since := len(e.events()), e.lost()[0].Since.Time
			ends := since.Add(e.get().Spec.NodeReplacement.GracePeriod.Duration)
			e.reconcile()

			By("the drop, which deletes nothing and leaves the grace period as it is")
			Expect(e.step()).To(BeEmpty())
			Expect(e.done).To(Equal(append(taken, wrote)))
			Expect(e.lost()).To(HaveLen(1))
			Expect(e.lost()[0].Since.Time).To(BeTemporally("==", since))
			Expect(e.lost()[0].DroppedAt.Time).To(BeTemporally("==", e.now))
			Expect(e.lost()[0].DroppedReason).To(Equal("NodeLost"))
			e.expectDegraded("NodeLost", "the grace period started anew, or is longer now, and ends at "+at(ends),
				e.pod(0)+" is replaced after the grace period, at "+at(ends))
			out := ContainSubstring("is out of the Raft group")
			if step != atVolumes {
				out = Not(out)
			}
			Expect(e.lost()[0].DroppedMessage).To(out)

			By("a backup that waited")
			Expect(claims()).To(BeTrue())
			e.pass(2)
			Expect(e.get().Status.ActiveRun).To(HaveValue(Equal(ref)))
			Expect(e.runs().releaseRun(ctx, e.get(), ref)).To(Succeed())
			waiting.Status.Phase = v1alpha1.PhaseSucceeded
			Expect(k8sClient.Status().Update(ctx, waiting)).To(Succeed())

			By("nothing before the end of the grace period")
			taken = slices.Clone(e.done)
			for e.now = ends.Add(-3 * time.Minute); e.now.Before(ends); e.now = e.now.Add(time.Minute) {
				e.tick()
				Expect(e.lost()[0].Since.Time).To(BeTemporally("==", since))
			}
			e.now = ends.Add(-time.Second)
			e.tick()
			Expect(e.done).To(Equal(taken))
			Expect(e.claim(0).UID).To(Equal(uid))

			By("the next attempt, which is not dropped")
			e.now = ends
			e.until("RemovePeer", e.reconcile)
			Expect(e.lost()[0].DroppedAt.IsZero()).To(BeTrue())
			e.until("", e.tick)
			Expect(e.claim(0).UID).NotTo(Equal(uid))
			events := e.events()[before:]
			Expect(strings.Count(events, " NodeReplacementCancelled ")).To(Equal(1), events)
			Expect(strings.Count(events, " NodeReplacementStarted ")).To(Equal(1), events)
			Expect(events).To(And(ContainSubstring("MemberReplaced"), Not(ContainSubstring("PeerStillPresent"))))
		},
			Entry("made longer at RemovePeer", "RemovePeer", longer),
			Entry("made longer at DeleteVolumes", atVolumes, longer),
			Entry("the node back and gone again at RemovePeer", "RemovePeer", goneAgain),
			Entry("the node back and gone again at DeleteVolumes", atVolumes, goneAgain),
		)

		It("is dropped when somebody deletes the claim while the peer is removed", func() {
			e.running(3, replacing)
			e.begin()
			e.keepsPeers = true
			Expect(k8sClient.Delete(ctx, e.claim(0))).To(Succeed())
			e.until("", e.reconcile)
			Expect(e.lost()).To(BeEmpty())
			Expect(e.events()).To(ContainSubstring("NodeReplacementCancelled"))
		})

		DescribeTable("gives up a step before the first deletion that takes too long", func(step, reason, why string, block func() func()) {
			e.running(3, replacing)
			template, uid := e.template(), e.claim(0).UID
			e.begin()
			e.edit(image)
			e.until(step, e.reconcile)
			clear := block()
			e.pass(9)
			Expect(e.step()).To(Equal(step))
			Expect(e.template()).To(Equal(template))
			e.until("", func() { e.pass(1) })
			since := e.now
			Expect(e.lost()).To(HaveLen(1))
			Expect(e.lost()[0].Since.Time).To(BeTemporally("==", since))
			Expect(e.lost()[0].DroppedAt.Time).To(BeTemporally("==", since))
			e.expectDegraded(reason, why, at(since.Add(10*time.Minute)))
			if step == atVolumes {
				e.expectDegraded(reason, "is out of the Raft group")
			} else {
				Expect(e.condition("Degraded").Message).NotTo(ContainSubstring("is out of the Raft group"))
			}
			Expect(e.events()).To(ContainSubstring("NodeReplacementCancelled"))
			Expect(e.claim(0).UID).To(Equal(uid))
			Expect(mayRun()).To(BeEmpty())

			By("what waited goes first")
			e.pass(3)
			Expect(templateImage(e.sts())).To(Equal(otherImage))
			e.expectDegraded(reason, why)
			Expect(e.step()).To(BeEmpty())

			By("the next attempt")
			clear()
			e.pass(5)
			Expect(e.step()).To(BeEmpty())
			e.until("RemovePeer", func() { e.pass(1) })
			Expect(e.now).To(BeTemporally(">=", since.Add(10*time.Minute)))
			Expect(e.lost()[0].DroppedAt.IsZero()).To(BeTrue())
			e.until("", e.tick)
			Expect(e.claim(0).UID).NotTo(Equal(uid))
			Expect(e.events()).To(ContainSubstring("MemberReplaced"))
		},
			Entry("the leader keeps the peer", "RemovePeer", "PeerStillPresent", "still lists it", func() func() {
				e.keepsPeers = true
				return func() { e.keepsPeers = false }
			}),
			Entry("the majority is lost at RemovePeer", "RemovePeer", "PeerStillPresent", "Available", func() func() {
				silence(2, true)
				return func() { silence(2, false) }
			}),
			Entry("the majority is lost at DeleteVolumes", atVolumes, "NodeLost", "volumes", func() func() {
				silence(2, true)
				return func() { silence(2, false) }
			}),
			Entry("the deletion is refused", atVolumes, "NodeLost", "not now", func() func() {
				e.refused = volumes
				return func() { e.refused = "" }
			}),
		)

		DescribeTable("drops and deletes nothing while something cannot be read", func(step, kind string, minutes int) {
			e.running(3, replacing)
			e.begin()
			e.until(step, e.reconcile)
			taken := slices.Clone(e.done)
			e.unreadable = kind
			e.pass(minutes)
			Expect(e.done).To(Equal(taken))
			Expect(e.step()).To(Equal(step))
			Expect(e.claim(0)).To(HaveValue(HaveField("DeletionTimestamp", BeNil())))
			e.expectDegraded("NodeLossUnknown", "no permission")

			By("the time without an answer does not count")
			e.unreadable = ""
			e.silent[2] = true
			e.kube()
			e.pass(3)
			Expect(e.step()).To(Equal(step))
			silence(2, false)
			e.until("", e.tick)
			Expect(e.events()).To(And(ContainSubstring("MemberReplaced"), Not(ContainSubstring("PeerStillPresent")), Not(ContainSubstring("Cancelled"))))
		},
			Entry("claims at RemovePeer", "RemovePeer", claimKind, 9),
			Entry("claims at DeleteVolumes, for ever: they may be deleted", atVolumes, claimKind, 25),
			Entry("nodes at RemovePeer", "RemovePeer", nodeKind, 9),
			Entry("nodes at DeleteVolumes", atVolumes, nodeKind, 9),
		)

		DescribeTable("is dropped when it was not known for too long whether the volume is lost, and deletes nothing", func(step, kind string) {
			e.running(3, replacing)
			e.begin()
			e.edit(image)
			template := e.template()
			e.until(step, e.reconcile)
			uid, taken := e.claim(0).UID, slices.Clone(e.done)
			e.unreadable = kind
			e.reconcile()
			e.pass(10)
			Expect(e.step()).To(Equal(step))
			Expect(mayRun()).NotTo(BeEmpty())
			Expect(e.template()).To(Equal(template))
			e.pass(1)
			Expect(e.step()).To(BeEmpty())
			Expect(e.lost()).To(HaveLen(1))
			Expect(e.lost()[0].DroppedAt.Time).To(BeTemporally("==", e.now))
			Expect(e.lost()[0].DroppedMessage).To(And(ContainSubstring("no permission"), ContainSubstring("10m0s")))
			Expect(mayRun()).To(BeEmpty())
			e.expectDegraded("NodeLossUnknown", "was dropped", "no permission")

			By("what waited goes first, and nothing starts while the reads fail")
			e.pass(30)
			Expect(templateImage(e.sts())).To(Equal(otherImage))
			Expect(mayRun()).To(BeEmpty())
			Expect(e.step()).To(BeEmpty())
			Expect(e.done).To(Equal(append(taken, wrote)))
			Expect(e.claim(0).UID).To(Equal(uid))
			Expect(strings.Count(e.events(), " NodeReplacementCancelled ")).To(Equal(1))

			By("the next attempt, once they work")
			e.unreadable = ""
			e.until("RemovePeer", func() { e.pass(1) })
			e.until("", e.tick)
			Expect(e.claim(0).UID).NotTo(Equal(uid))
			Expect(e.events()).To(ContainSubstring("MemberReplaced"))
		},
			Entry("claims at RemovePeer", "RemovePeer", claimKind),
			Entry("nodes at RemovePeer", "RemovePeer", nodeKind),
			Entry("volumes at RemovePeer", "RemovePeer", "PersistentVolume"),
			Entry("nodes at DeleteVolumes", atVolumes, nodeKind),
			Entry("volumes at DeleteVolumes", atVolumes, "PersistentVolume"),
		)

		DescribeTable("is dropped too when its pod cannot be read for too long", func(step string) {
			e.running(3, replacing)
			e.begin()
			e.until(step, e.reconcile)
			uid, taken := e.claim(0).UID, slices.Clone(e.done)
			e.podUnreadable = true
			e.reconcile()
			e.pass(10)
			Expect(e.step()).To(Equal(step))
			e.pass(1)
			Expect(e.step()).To(BeEmpty())
			Expect(e.lost()).To(HaveLen(1))
			Expect(e.lost()[0].DroppedMessage).To(And(ContainSubstring("its pod cannot be read"), ContainSubstring("10m0s")))
			Expect(e.done).To(Equal(append(taken, wrote)))
			Expect(e.claim(0).UID).To(Equal(uid))
		},
			Entry("at RemovePeer", "RemovePeer"),
			Entry("at DeleteVolumes", atVolumes),
		)

		It("is dropped too when two nodes share a node key for too long", func() {
			e.running(3, replacing)
			e.begin()
			node := &corev1.Node{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: e.node(1)}, node)).To(Succeed())
			node.Labels[corev1.LabelHostname] = e.node(2)
			Expect(k8sClient.Update(ctx, node)).To(Succeed())
			e.reconcile()
			e.expectDegraded("NodeLossUnknown")
			e.pass(10)
			Expect(e.step()).To(Equal("RemovePeer"))
			e.pass(1)
			Expect(e.step()).To(BeEmpty())
			Expect(mayRun()).To(BeEmpty())
			Expect(e.done).To(Equal([]string{started, wrote}))
		})

		It("counts only reads that fail one after the other", func() {
			e.running(3, replacing)
			e.begin()
			e.keepsPeers = true
			for range 3 {
				e.unreadable = nodeKind
				e.pass(7)
				Expect(e.get().Status.NodeReplacement.UnreadSince.IsZero()).To(BeFalse())
				e.unreadable = ""
				e.reconcile()
				Expect(e.step()).To(Equal("RemovePeer"))
				Expect(e.get().Status.NodeReplacement.UnreadSince.IsZero()).To(BeTrue())
			}
		})

		DescribeTable("does not count the time without an operator as reads that fail", func(gap time.Duration) {
			e.running(3, replacing)
			e.begin()
			e.unreadable = nodeKind
			e.pass(3)
			e.now = e.now.Add(gap)
			e.restartOperator()
			e.reconcile()
			Expect(e.get().Status.NodeReplacement.UnreadSince.Time).To(BeTemporally("==", e.now))
			e.pass(10)
			Expect(e.step()).To(Equal("RemovePeer"))
			e.pass(1)
			Expect(e.step()).To(BeEmpty())
		},
			Entry("longer than the step timeout", time.Hour),
			Entry("shorter than the step timeout", 6*time.Minute+30*time.Second),
		)

		It("goes on counting reads that fail when the operator only restarts", func() {
			e.running(3, replacing)
			e.begin()
			e.unreadable = nodeKind
			e.pass(9)
			e.restartOperator()
			e.pass(2)
			Expect(e.step()).To(Equal("RemovePeer"))
			e.pass(1)
			Expect(e.step()).To(BeEmpty())
		})

		It("counts the time between two looks of a running operator as reads that fail", func() {
			e.running(3, replacing)
			e.begin()
			e.unreadable = nodeKind
			e.reconcile()
			e.now = e.now.Add(11 * time.Minute)
			e.reconcile()
			Expect(e.step()).To(BeEmpty())
		})

		It("is dropped for reads that fail also when the write of that failed", func() {
			e.running(3, replacing)
			e.begin()
			e.unreadable = nodeKind
			e.pass(11)
			Expect(e.step()).To(Equal("RemovePeer"))
			end := refuseStatus(errors.New("no space left"))
			e.now = e.now.Add(time.Minute)
			_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
			Expect(err).To(MatchError(ContainSubstring("no space left")))
			end()
			Expect(e.step()).To(Equal("RemovePeer"))
			e.now = e.now.Add(30 * time.Second)
			e.reconcile()
			Expect(e.step()).To(BeEmpty())
			Expect(strings.Count(e.events(), " NodeReplacementCancelled ")).To(BeNumerically(">=", 1))
		})

		It("is not dropped when the answer to the deletion was lost", func() {
			e.running(3, replacing, withArchives)
			e.begin()
			e.until(atVolumes, e.reconcile)
			e.refused = volumes
			e.before = func(what string) {
				if what == volumes {
					e.before = nil
					Expect(k8sClient.Delete(ctx, e.claim(0))).To(Succeed())
				}
			}
			late()
			e.reconcile()
			Expect(e.claim(0)).To(BeNil())
			Expect(e.step()).To(Equal(atVolumes))
			e.until("", e.tick)
			Expect(e.done).To(ContainElement(archives))
			Expect(e.events()).To(And(ContainSubstring("MemberReplaced"), Not(ContainSubstring("Cancelled"))))
		})

		It("does not call a deletion refused that was accepted, when only the read after it fails", func() {
			e.running(3, replacing)
			e.begin()
			e.until(atVolumes, e.reconcile)
			e.before = func(what string) {
				if what == volumes {
					e.unreadable = claimKind
				}
			}
			late()
			e.reconcile()
			Expect(e.claim(0)).To(BeNil())
			Expect(e.step()).To(Equal(atVolumes))
			Expect(e.condition("Progressing").Message).To(And(ContainSubstring("read PersistentVolumeClaim data-"), Not(ContainSubstring("cannot be deleted"))))
			e.before, e.unreadable = nil, ""
			e.until("", e.tick)
			Expect(e.events()).To(ContainSubstring("MemberReplaced"))
		})

		It("reports a step that it does not know, and stores the status", func() {
			e.running(3, replacing)
			e.begin()
			c := e.get()
			c.Status.NodeReplacement.Step = "Unheard"
			busy, err := e.r.replaceMember(ctx, c, e.sts(), e.fake, &replaceView{sts: e.sts(), known: true, passed: true})
			Expect(err).NotTo(HaveOccurred())
			Expect(busy).To(BeTrue())
			Expect(c.Status.NodeReplacement).NotTo(BeNil())
			Expect(meta.FindStatusCondition(c.Status.Conditions, "Progressing").Message).To(ContainSubstring("Unheard"))
			Expect(e.done).To(Equal([]string{started}))
		})

		DescribeTable("goes on after the first deletion", func(step string, change func()) {
			e.running(3, replacing, withArchives)
			uid := e.claim(0).UID
			e.begin()
			free := func() {}
			if step == atVolumes {
				e.until(step, e.reconcile)
				free = keepClaim()
				e.while(func() bool { return !slices.Contains(e.done, volumes) }, e.reconcile)
			}
			e.until(step, e.reconcile)
			change()
			for range 3 {
				e.reconcile()
			}
			Expect(e.step()).NotTo(BeEmpty())
			free()
			e.until("", e.tick)
			Expect(e.claim(0).UID).NotTo(Equal(uid))
			Expect(e.done).To(ContainElements(volumes, archives))
			if step == atPod {
				Expect(e.done).To(ContainElement(gone))
			}
			Expect(e.events()).To(And(ContainSubstring("MemberReplaced"), Not(ContainSubstring("Cancelled"))))
		},
			Entry("DeleteVolumes, the node back", atVolumes, func() { e.returnNode(0) }),
			Entry("DeleteVolumes, turned off", atVolumes, func() { turnOff() }),
			Entry("DeletePod, the node back", atPod, func() { e.returnNode(0) }),
			Entry("DeletePod, turned off", atPod, func() { turnOff() }),
			Entry("WaitForMember, the node back", "WaitForMember", func() { e.returnNode(0) }),
			Entry("WaitForMember, turned off", "WaitForMember", func() { turnOff() }),
		)

		DescribeTable("lets the others go on when the new member takes too long", func(member int) {
			e.running(3, replacing)
			template := e.template()
			e.beginWith(member)
			e.until("WaitForMember", e.reconcile)
			silence(member, true)
			uid := e.pods()[e.pod(member)].UID
			e.edit(image)
			e.pass(9)
			Expect(e.get().Status.NodeReplacement.TimedOut).To(BeFalse())
			Expect(e.template()).To(Equal(template))
			Expect(mayRun()).To(Equal("WaitingForNodeReplacement"))
			e.pass(3)
			Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue())
			e.expectDegraded("NodeReplacementTimedOut", e.pod(member), "WaitForMember", "caught up")
			Expect(strings.Count(e.events(), " NodeReplacementTimedOut ")).To(Equal(1), e.events())

			By("a new template, which does not reach the pod that catches up")
			e.pass(3)
			Expect(templateImage(e.sts())).To(Equal(otherImage))
			Expect(e.get().Status.Upgrade).NotTo(BeNil())
			Expect(e.pods()[e.pod(member)].UID).To(Equal(uid))
			Expect(e.deletes()).NotTo(ContainElement(e.pod(member)))

			By("catching up later")
			silence(member, false)
			e.until("", e.tick)
			Expect(e.events()).To(ContainSubstring("MemberReplaced"))
			e.settle()
			Expect(e.condition("Degraded").Message).NotTo(ContainSubstring("replacement"))
			Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
		},
			Entry("the first", 0),
			Entry("the last, which an upgrade restarts first", 2),
		)

		// lags lets the new member 0 be Ready and far behind until the replacement has timed out.
		lags := func(replicas int32) {
			GinkgoHelper()
			e.running(replicas, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.MaxLag = 5 })
			e.begin()
			e.until("WaitForMember", e.reconcile)
			e.kube()
			e.fake.Lock()
			e.fake.Members[e.pod(0)].LeaderCommitIndex = 999999
			e.fake.Unlock()
			e.pass(12)
			Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue())
			Expect(memberOf(e.get(), e.pod(0)).Ready).To(BeTrue())
			e.expectAvailable()
			e.writes = nil
		}
		catchUp := func() {
			e.fake.Lock()
			defer e.fake.Unlock()
			m := e.fake.Members[e.pod(0)]
			m.AppliedIndex = m.LeaderCommitIndex
		}
		notCounted := func() OmegaMatcher {
			return And(ContainSubstring("waiting for"), ContainSubstring(e.pod(0)+" is Ready but does not count"))
		}

		It("lets no upgrade restart another member of three while the new one lags", func() {
			lags(3)
			e.edit(image)
			e.pass(4)
			Expect(e.get().Status.Upgrade).NotTo(BeNil())
			Expect(e.deletes()).To(BeEmpty())
			Expect(e.condition("Upgrading").Message).To(notCounted())
			catchUp()
			e.settle()
			Expect(e.get().Status.NodeReplacement).To(BeNil())
			Expect(e.deletes()).To(ConsistOf("X-0", "X-1", "X-2"))
			Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
		})

		It("lets an upgrade restart the others of five while the new one lags", func() {
			lags(5)
			e.edit(image)
			e.pass(8)
			Expect(e.deletes()).To(ContainElements("X-4", "X-3"))
			Expect(e.deletes()).NotTo(ContainElement("X-0"))
			Expect(e.step()).To(Equal("WaitForMember"))
		})

		It("scales no other member of three away while the new one lags", func() {
			lags(3)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
			taken := slices.Clone(e.done)
			e.pass(4)
			Expect(e.get().Status.ScaleDown).To(HaveValue(HaveField("Removing", e.pod(2))))
			Expect(e.done).To(Equal(taken))
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(3))))
			Expect(e.condition("Progressing").Message).To(notCounted())
			catchUp()
			e.settle()
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
			Expect(e.get().Status.ScaleDown).To(BeNil())
		})

		It("does not hand the leadership to a new member that lags", func() {
			lags(3)
			e.lead(e.pod(2))
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
			e.pass(3)
			transfers := slices.DeleteFunc(e.fake.CallsSnapshot(), func(call string) bool { return !strings.HasPrefix(call, "transfer:") })
			Expect(transfers).To(Equal([]string{"transfer:" + e.pod(2) + "->" + e.pod(1)}))
		})

		It("still scales the new member itself away while it lags", func() {
			e.running(3, replacing, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.MaxLag = 5 })
			e.beginWith(2)
			e.until("WaitForMember", e.reconcile)
			e.kube()
			e.fake.Lock()
			e.fake.Members[e.pod(2)].LeaderCommitIndex = 999999
			e.fake.Unlock()
			e.pass(12)
			Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue())
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
			e.pass(5)
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
		})

		It("leaves no more than half of the time after a read that fails", func() {
			e.running(3, replacing)
			e.begin()
			e.keepsPeers = true
			start := e.get().Status.NodeReplacement.StartedAt.Time
			look := func(after time.Duration) time.Time {
				GinkgoHelper()
				e.unreadable, e.now = nodeKind, start.Add(after)
				e.reconcile()
				e.unreadable = ""
				return e.get().Status.NodeReplacement.StartedAt.Time
			}
			Expect(look(7 * time.Minute)).To(BeTemporally("==", start))
			Expect(look(8 * time.Minute)).To(BeTemporally("==", start.Add(3*time.Minute)))
			e.now = start.Add(13 * time.Minute)
			e.reconcile()
			Expect(e.step()).To(Equal("RemovePeer"))
			e.now = e.now.Add(time.Minute)
			e.reconcile()
			Expect(e.step()).To(BeEmpty())
			e.expectDegraded("PeerStillPresent")
		})

		It("lets a backup run after the timeout, and ends during it", func() {
			e.running(3, replacing)
			e.begin()
			e.until("WaitForMember", e.reconcile)
			silence(0, true)
			e.pass(12)
			b := e.backup("run", v1alpha1.PhaseRunning)
			Expect(e.runs().claimRun(ctx, e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID})).To(BeTrue())
			e.pass(1)
			silence(0, false)
			e.until("", e.tick)
			Expect(e.get().Status.ActiveRun).NotTo(BeNil())
			e.settle()
			e.expectDegraded("AsExpected")
		})

		It("replaces no other member after the timeout before it is over", func() {
			e.running(5, replacing)
			e.begin()
			e.until("WaitForMember", e.reconcile)
			silence(0, true)
			e.pass(12)
			other := 1
			if e.volumeNode(0) == e.node(other) {
				// The new volume is there.
				other = 2
			}
			e.lose(other)
			e.pass(15)
			Expect(e.get().Status.NodeReplacement.Pod).To(Equal(e.pod(0)))
			Expect(e.done).NotTo(ContainElement(fmt.Sprintf("delete PersistentVolumeClaim data-X-%d", other)))
			e.expectDegraded("NodeReplacementTimedOut", e.pod(other), "not over")
			silence(0, false)
			e.until("", e.tick)
			e.until("RemovePeer", e.tick)
			Expect(e.get().Status.NodeReplacement.Pod).To(Equal(e.pod(other)))
			e.until("", e.tick)
		})

		It("starts from the beginning when the node of the new member is lost too after the timeout", func() {
			e.running(5, replacing)
			e.begin()
			e.until("WaitForMember", e.reconcile)
			silence(0, true)
			e.pass(12)
			uid := e.claim(0).UID
			on := e.volumeNode(0)
			i := slices.IndexFunc([]int{0, 1, 2, 3, 4}, func(i int) bool { return e.node(i) == on })
			e.lose(i)
			e.pass(8)
			Expect(e.claim(0).UID).To(Equal(uid), "it has a grace period of its own")
			e.until("RemovePeer", func() { e.pass(1) })
			n := e.get().Status.NodeReplacement
			Expect(n.Pod).To(Equal(e.pod(0)))
			Expect(n.TimedOut).To(BeFalse())
			Expect(n.Claims[0].UID).To(Equal(uid))
			silence(0, false)
			e.until("", e.tick)
			Expect(e.claim(0).UID).NotTo(Equal(uid))
		})

		It("names the claim that a finalizer keeps too long, leaves the pod, and goes on once the claim is gone", func() {
			e.running(3, replacing)
			e.begin()
			free := keepClaim()
			uid := e.pods()[e.pod(0)].UID
			e.pass(14)
			Expect(e.step()).To(Equal(atVolumes))
			e.expectDegraded("NodeReplacementTimedOut", "data-"+e.pod(0))
			Expect(mayRun()).To(BeEmpty())
			Expect(e.pods()[e.pod(0)].UID).To(Equal(uid))
			free()
			e.until(atPod, e.reconcile)
			Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue(), "what goes on is not held again")
			e.until("", e.tick)
			e.settle()
			e.expectDegraded("AsExpected")
		})

		It("runs out of time after the first deletion also while nothing can be read", func() {
			e.running(3, replacing)
			e.begin()
			e.until("WaitForMember", e.reconcile)
			silence(0, true)
			e.loseNode(2)
			e.kube()
			e.unreadable = nodeKind
			e.pass(12)
			Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue())
			e.expectDegraded("NodeReplacementTimedOut", "no permission")
		})

		DescribeTable("with other members of five lost meanwhile", func(step string, more int) {
			e.running(5, replacing)
			e.begin()
			e.until(step, e.reconcile)
			taken := slices.Clone(e.done)
			for i := range more {
				e.loseNode(3 + i)
			}
			e.kube()
			if more == 1 {
				e.until("", e.tick)
				Expect(e.events()).To(ContainSubstring("MemberReplaced " + e.pod(0)))
				return
			}
			for range 5 {
				e.reconcile()
			}
			Expect(e.done).To(Equal(taken))
			Expect(e.step()).To(Equal(step))
		},
			Entry("one, at RemovePeer: it goes on", "RemovePeer", 1),
			Entry("one, at DeleteVolumes: it goes on", atVolumes, 1),
			Entry("two, at RemovePeer: nothing is asked", "RemovePeer", 2),
			Entry("two, at DeleteVolumes: nothing is deleted", atVolumes, 2),
		)

		It("leaves a pod alone that somebody made again before the claims went", func() {
			e.running(3, replacing)
			e.begin()
			e.until(atVolumes, e.reconcile)
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(0)], client.GracePeriodSeconds(0))).To(Succeed())
			uid := e.createPod(e.sts(), 0).UID
			e.until("", e.tick)
			Expect(e.done).To(ContainElement(volumes))
			Expect(e.done).NotTo(ContainElement(gone))
			Expect(e.pods()[e.pod(0)].UID).To(Equal(uid))
		})

		Context("by the full restart after an expired certificate", func() {
			var expiry time.Time
			// soon starts a cluster whose certificate expires while member 0 is replaced, with an image that is held back.
			soon := func() {
				GinkgoHelper()
				e.running(3, replacing, e.withTLS)
				expiry = e.get().Status.TLS.NotAfter.Time
				e.now = expiry.Add(-16 * time.Minute)
				e.begin()
				e.edit(image)
			}
			// expire lets nobody reach a member any more, and a full restart is allowed.
			expire := func() {
				GinkgoHelper()
				e.now = expiry.Add(time.Minute)
				e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) }))
				e.silent[1], e.silent[2] = true, true
				e.kube()
				e.annotate(allowFullRestart)
			}
			restart := func() *v1alpha1.FullRestartState { return e.get().Status.FullRestart }
			begun := func() bool { return restart() == nil }
			back := func() { e.silent[1], e.silent[2] = false, false }

			DescribeTable("is dropped before the first deletion, in the write that starts the restart", func(step, cannotRead string) {
				soon()
				e.until(step, e.reconcile)
				uid := e.claim(0).UID
				expire()
				e.unreadable = cannotRead
				e.stopAfterWrite = true
				e.while(begun, e.reconcile)
				e.stopAfterWrite = false
				Expect(e.step()).To(BeEmpty())
				Expect(restart().SettingsOnly).To(BeTrue(), "the hold of before the drop")
				Expect(e.lost()[0].DroppedAt.Time).To(BeTemporally("==", e.now))
				group := "is out of the Raft group"
				if step == "RemovePeer" {
					group = "may have been asked for"
				}
				Expect(e.lost()[0].DroppedMessage).To(ContainSubstring(group))
				Expect(e.lost()[0].Since.Time).To(BeTemporally("==", e.now))
				e.unreadable = ""

				By("the restart, without the lost member")
				e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
				back()
				e.while(func() bool { return !restart().Failed }, func() {
					Expect(templateImage(e.sts())).To(Equal(testImage))
					Expect(e.claim(0).UID).To(Equal(uid))
					Expect(e.step()).To(BeEmpty())
					e.pass(1)
				})

				By("the next attempt, which ends the restart")
				e.until("RemovePeer", func() { e.pass(1) })
				e.until("", func() {
					Expect(templateImage(e.sts())).To(Equal(testImage))
					e.tick()
				})
				e.settle()
				Expect(restart()).To(BeNil())
				Expect(e.lost()).To(BeEmpty())
				Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
				Expect(strings.Count(e.events(), " NodeReplacementCancelled ")).To(Equal(1), e.events())
			},
				Entry("RemovePeer", "RemovePeer", ""),
				Entry("RemovePeer, while the nodes cannot be read", "RemovePeer", nodeKind),
				Entry(atVolumes, atVolumes, ""),
			)

			It("is dropped only once it is known that nothing was deleted", func() {
				soon()
				e.until(atVolumes, e.reconcile)
				expire()
				e.unreadable = claimKind
				e.while(begun, e.reconcile)
				e.reconcile()
				Expect(e.step()).To(Equal(atVolumes))
				Expect(restart().SettingsOnly).To(BeTrue())
				e.unreadable = ""
				e.until("", e.reconcile)
				Expect(e.done).NotTo(ContainElement(volumes))
				Expect(e.condition("Degraded").Message).To(ContainSubstring("a full restart is under way"))
			})

			DescribeTable("goes on after the first deletion, and waits for the restart with the new member", func(step string) {
				soon()
				free := func() {}
				if step == atVolumes {
					e.until(step, e.reconcile)
					free = keepClaim()
					e.while(func() bool { return !slices.Contains(e.done, volumes) }, e.reconcile)
				}
				e.until(step, e.reconcile)
				expire()
				e.while(begun, e.reconcile)
				Expect(e.step()).NotTo(BeEmpty())
				Expect(restart().SettingsOnly).To(BeTrue())
				free()
				e.until("WaitForMember", e.tick)
				Expect(restartRuns(e.get())).To(BeTrue())
				e.while(func() bool { return len(e.deletes()) < 2 }, e.tick)
				back()
				e.while(func() bool { return restart() != nil || e.step() != "" }, func() {
					Expect(templateImage(e.sts())).To(Equal(testImage))
					if restart() != nil && e.step() == "WaitForMember" {
						Expect(e.events()).NotTo(ContainSubstring("MemberReplaced"))
					}
					e.tick()
				})
				events := e.events()
				Expect(strings.Index(events, "FullRestartComplete")).To(BeNumerically("<", strings.Index(events, "MemberReplaced")), events)
				Expect(events).NotTo(ContainSubstring("Cancelled"))
				Expect(templateImage(e.sts())).To(Equal(testImage))
				e.settle()
				Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
				e.expectDegraded("AsExpected")
			},
				Entry(atVolumes, atVolumes),
				Entry(atPod, atPod),
				Entry("WaitForMember", "WaitForMember"),
			)

			// runsNewer is a cluster whose last upgrade was never recorded as complete, such as after a failed full restart.
			runsNewer := func() {
				GinkgoHelper()
				c := e.get()
				c.Status.LastCompletedImage = "arcadedata/arcadedb:26.11.1"
				Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			}
			DescribeTable("creates a deleted StatefulSet with the image that is held", func(reached func(f *v1alpha1.FullRestartState) bool, withPods bool, prepare func()) {
				soon()
				e.until(atPod, e.reconcile)
				if prepare != nil {
					prepare()
				}
				expire()
				e.stopAfterWrite = true
				e.while(begun, e.reconcile)
				e.stopAfterWrite = false
				e.while(func() bool { return !reached(restart()) }, func() { e.pass(1) })
				Expect(restart().SettingsOnly).To(BeTrue())
				Expect(templateImage(e.sts())).To(Equal(testImage))
				Expect(k8sClient.Delete(ctx, e.sts())).To(Succeed())
				if withPods {
					for _, p := range e.pods() {
						Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
					}
				}
				e.reconcile()
				Expect(templateImage(e.sts())).To(Equal(testImage))
				Expect(mounted(e.sts().Spec.Template.Spec)).To(Equal(e.get().Status.TLS.SecretName))

				By("the restart and the replacement, before the image")
				back()
				e.while(func() bool { return restart() != nil || e.step() != "" }, func() {
					Expect(templateImage(e.sts())).To(Equal(testImage))
					e.tick()
				})
				e.settle()
				Expect(templateImage(e.sts())).To(Equal(otherImage))
				Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
			},
				Entry("before the restart has written the template", func(*v1alpha1.FullRestartState) bool { return true }, false, nil),
				Entry("before a member stopped", func(f *v1alpha1.FullRestartState) bool { return f.Revision != "" }, false, nil),
				Entry("while the members start", func(f *v1alpha1.FullRestartState) bool { return f.Step == stepStarting }, false, nil),
				Entry("with its pods", func(f *v1alpha1.FullRestartState) bool { return f.Step == stepStarting }, true, nil),
				Entry("after the restart has failed", func(f *v1alpha1.FullRestartState) bool { return f.Failed }, false, nil),
				Entry("which is not the last completed one", func(f *v1alpha1.FullRestartState) bool { return f.Step == stepStarting }, true, runsNewer),
			)

			It("counts the time of the new member from the end of the restart", func() {
				soon()
				e.until(atPod, e.reconcile)
				expire()
				e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
				back()
				silence(0, true)
				e.pass(5)
				Expect(e.condition("Progressing").Message).To(ContainSubstring("full restart"))
				e.while(func() bool { return !restart().Failed }, func() { e.pass(1) })
				e.pass(9)
				Expect(e.get().Status.NodeReplacement.TimedOut).To(BeFalse())
				e.pass(3)
				Expect(e.get().Status.NodeReplacement.TimedOut).To(BeTrue())
				Expect(templateImage(e.sts())).To(Equal(testImage))
			})
		})

		// failRestart is a full restart that has failed, to a template that the others do not run.
		failRestart := func() {
			GinkgoHelper()
			sts := e.sts()
			sts.Spec.Template.Spec.TerminationGracePeriodSeconds = new(int64(77))
			Expect(k8sClient.Update(ctx, sts)).To(Succeed())
			target := e.observeTemplate().Status.UpdateRevision
			c := e.get()
			c.Status.FullRestart = &v1alpha1.FullRestartState{Kind: kindTemplate, Step: v1alpha1.FullRestartStarting, Revision: target,
				StartedAt: metav1.NewTime(e.now), Failed: true}
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		}
		DescribeTable("leaves the way to another restart after a failed one that the others do not run", func(recorded bool) {
			e.running(3, replacing)
			if recorded {
				e.begin()
				e.until("WaitForMember", e.reconcile)
				silence(0, true)
				failRestart()
				e.pass(1)
			} else {
				failRestart()
				e.lose(0)
				e.pass(15)
				Expect(e.step()).To(BeEmpty())
				e.expectDegraded("FullRestartFailed", "not every other member runs its pod template")
			}
			e.edit(image)
			e.annotate(allowFullRestart)
			e.reconcile()
			Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
			Expect(templateImage(e.sts())).To(Equal(otherImage))
		},
			Entry("before a replacement", false),
			Entry("during the wait for the new member", true),
		)
	})

	It("lets an upgrade take a new image while a member is lost", func() {
		e.running(3, replacing)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		e.while(func() bool { return e.get().Status.Upgrade == nil }, e.tick)
		e.lose(0)
		Expect(e.lost()).To(HaveLen(1))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = "arcadedata/arcadedb:27.1.2" })
		e.tick()
		Expect(templateImage(e.sts())).To(Equal("arcadedata/arcadedb:27.1.2"))
	})
})
