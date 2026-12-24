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
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

const nodeKind = "Node"

// replaceEnv is a tlsEnv whose members have volumes on nodes: every pod has a claim, bound to a volume of the node that
// has the ordinal of the pod.
type replaceEnv struct {
	*tlsEnv
	// inZone makes volumes that are bound to a zone and not to a node. Each node is the only one of its zone.
	inZone bool
	// silent are the members that do not answer, although their pod runs.
	silent map[int]bool
	// unreadable is the kind whose reads fail, such as "Node".
	unreadable string
	// reads are the kinds of the nodes, volumes and claims that the operator read.
	reads []string
}

func newReplaceEnv() *replaceEnv {
	GinkgoHelper()
	e := &replaceEnv{tlsEnv: newTLSEnv(), silent: map[int]bool{}}
	e.play = e.kube
	e.watchReads()
	DeferCleanup(func() {
		for name := range e.nodes() {
			Expect(k8sClient.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
		}
	})
	return e
}

func (e *replaceEnv) restartOperator() {
	GinkgoHelper()
	e.tlsEnv.restartOperator()
	e.watchReads()
}

// watchReads notes what both clients of the operator read of nodes, volumes and claims, and lets the unreadable fail.
func (e *replaceEnv) watchReads() {
	GinkgoHelper()
	note := func(obj runtime.Object) error {
		gvk, err := k8sClient.GroupVersionKindFor(obj)
		if err != nil {
			return err
		}
		kind := strings.TrimSuffix(gvk.Kind, "List")
		if !slices.Contains([]string{nodeKind, "PersistentVolume", "PersistentVolumeClaim"}, kind) {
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
				return cl.Get(ctx, k, obj, opts...)
			},
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := note(list); err != nil {
					return err
				}
				return cl.List(ctx, list, opts...)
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
	e.joinGroup(sts)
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
			e.pass(1)
			e.expectDegraded("NodeLost", "is due")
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
			e.expectDegraded("NodeLost", "is due")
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
			Entry("claims", "PersistentVolumeClaim"),
		)

		It("replaces the lowest ordinal of two first, and holds the template for it", func() {
			e.running(5, replacing)
			template := e.template()
			e.lose(3, 1)
			Expect(e.lost()).To(HaveLen(2))
			Expect(e.lost()[0].Pod).To(Equal(e.pod(1)))
			for _, m := range e.lost() {
				Expect(m.OthersUpdated).To(HaveValue(BeTrue()))
			}
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
			e.pass(12)
			e.expectDegraded("NodeLost", "The replacement of "+e.pod(1)+" is due", e.pod(3))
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
			e.running(3, replacing, e.withTLS)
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
			c := e.get()
			b := &v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: e.name + "-run", Namespace: testNamespace},
				Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: e.name}}
			Expect(k8sClient.Create(ctx, b)).To(Succeed())
			b.Status.Phase = v1alpha1.PhaseRunning
			Expect(k8sClient.Status().Update(ctx, b)).To(Succeed())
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

		DescribeTable("decides on what it sees after a gap, not on the time that has passed", func(back bool) {
			e.running(3, replacing)
			template := e.template()
			e.lose(1)
			e.edit(image)
			e.pass(1)
			e.silent[2] = true
			e.kube()
			e.pass(2)
			Expect(e.lost()[0].BlockedSince.IsZero()).To(BeFalse())
			e.silent[2] = !back
			e.kube()
			e.now = e.now.Add(30 * time.Minute)
			e.restartOperator()
			e.reconcile()
			Expect(e.template()).To(Equal(template), "nobody has looked yet")
			Expect(e.lost()[0].HoldEnded).To(Equal(!back), "judged on what this reconcile saw")
			e.pass(3)
			if back {
				Expect(e.lost()[0].BlockedSince.IsZero()).To(BeTrue())
				Expect(e.template()).To(Equal(template))
			} else {
				Expect(templateImage(e.sts())).To(Equal(otherImage))
				e.expectDegraded("NodeLost", "go on")
			}
		},
			Entry("the majority is back", true),
			Entry("the majority is still away", false),
		)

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
			e.running(3, replacing, e.withTLS)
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
			e.running(3, replacing)
			e.lose(1)
			e.edit(withGate)
			e.settle()
			p := e.get().Status.PreUpgrade
			Expect(p).NotTo(BeNil())
			br := &ArcadeDBBackupReconciler{RunReconciler{Client: k8sClient, APIReader: k8sClient, Recorder: e.rec, Endpoint: testEndpoint,
				Arcade: func(_, _ string, _ []byte) (arcade.BackupClient, error) { return e.fake, nil }, Now: func() time.Time { return e.now }, WorkerImage: testWorker}}
			key := types.NamespacedName{Namespace: testNamespace, Name: p.BackupName}
			look := func() *v1alpha1.ArcadeDBBackup {
				GinkgoHelper()
				_, err := br.Reconcile(ctx, reconcile.Request{NamespacedName: key})
				Expect(err).NotTo(HaveOccurred())
				b := &v1alpha1.ArcadeDBBackup{}
				Expect(k8sClient.Get(ctx, key, b)).To(Succeed())
				return b
			}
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
