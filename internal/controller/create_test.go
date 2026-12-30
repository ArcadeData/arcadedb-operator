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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

const (
	testNamespace = "default"
	testVersion   = "26.12.1"
	testImage     = "arcadedata/arcadedb:" + testVersion
)

var seq int

var _ = Describe("ArcadeDBCluster reconcile", func() {
	var (
		name string
		fake *arcade.Fake
		rec  *record.FakeRecorder
		r    *ArcadeDBClusterReconciler
		key  types.NamespacedName
	)
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("t5-%d", seq)
		key = types.NamespacedName{Namespace: testNamespace, Name: name}
		fake = arcade.NewFake()
		rec = record.NewFakeRecorder(100)
		r = &ArcadeDBClusterReconciler{
			Client:    k8sClient,
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
			Recorder:  rec,
			Arcade:    func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return fake, nil },
			Endpoint:  testEndpoint,
			Now:       func() time.Time { return now },
		}
	})

	createCluster := func(replicas int32) *v1alpha1.ArcadeDBCluster {
		c := &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
			Spec:       v1alpha1.ArcadeDBClusterSpec{Version: testVersion, Replicas: replicas, CredentialsSecret: name + "-root"},
		}
		Expect(k8sClient.Create(context.Background(), c)).To(Succeed())
		return c
	}
	createSecret := func(data map[string]string) {
		s := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-root", Namespace: testNamespace},
			StringData: data,
		}
		Expect(k8sClient.Create(context.Background(), s)).To(Succeed())
	}
	createPod := func(i int, ready bool) {
		c := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: name}}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%d", name, i), Namespace: testNamespace, Labels: resources.Labels(c)},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: resources.ContainerName, Image: testImage}}},
		}
		Expect(k8sClient.Create(context.Background(), p)).To(Succeed())
		st := corev1.ConditionFalse
		if ready {
			st = corev1.ConditionTrue
		}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: st}}
		Expect(k8sClient.Status().Update(context.Background(), p)).To(Succeed())
	}
	reconcileOnce := func() reconcile.Result {
		res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	get := func() *v1alpha1.ArcadeDBCluster {
		c := &v1alpha1.ArcadeDBCluster{}
		Expect(k8sClient.Get(context.Background(), key, c)).To(Succeed())
		return c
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

	// expectCannotObserve checks that the quorum is reported Unknown, not lost.
	expectCannotObserve := func() {
		c := get()
		Expect(c.Status.Phase).To(Equal("Unknown"))
		for _, t := range []string{v1alpha1.ConditionAvailable, v1alpha1.ConditionQuorumLost} {
			cond := meta.FindStatusCondition(c.Status.Conditions, t)
			Expect(cond).NotTo(BeNil(), t)
			Expect(cond.Status).To(Equal(metav1.ConditionUnknown), t)
			Expect(cond.Reason).To(Equal("CannotObserve"), t)
		}
	}

	It("creates the owned objects with owner references (TestCreatesOwnedObjects)", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		c := createCluster(3)
		reconcileOnce()

		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		headless := &corev1.Service{}
		Expect(k8sClient.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: name + "-headless"}, headless)).To(Succeed())
		svc := &corev1.Service{}
		Expect(k8sClient.Get(context.Background(), key, svc)).To(Succeed())
		pdb := &policyv1.PodDisruptionBudget{}
		Expect(k8sClient.Get(context.Background(), key, pdb)).To(Succeed())
		for _, o := range []client.Object{sts, headless, svc, pdb} {
			Expect(metav1.IsControlledBy(o, c)).To(BeTrue(), "%T must be controlled by the cluster", o)
		}
		Expect(*sts.Spec.Replicas).To(Equal(int32(3)))
		Expect(events()).To(ContainElement(ContainSubstring("Normal Created")))

		By("InitialPeers is set once and never changes; replicas follow spec through the scale state machine")
		Expect(get().Status.InitialPeers).To(Equal(int32(3)))
		fresh := get()
		fresh.Spec.Replicas = 5
		Expect(k8sClient.Update(context.Background(), fresh)).To(Succeed())
		reconcileOnce()
		Expect(get().Status.InitialPeers).To(Equal(int32(3)))
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		Expect(*sts.Spec.Replicas).To(Equal(int32(5)))

		By("disabling the PDB deletes it")
		fresh = get()
		off := false
		fresh.Spec.PodDisruptionBudget.Enabled = &off
		Expect(k8sClient.Update(context.Background(), fresh)).To(Succeed())
		reconcileOnce()
		err := k8sClient.Get(context.Background(), key, &policyv1.PodDisruptionBudget{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("reports status from the members (TestStatusFromFake)", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(3)
		reconcileOnce()
		for i := range 3 {
			createPod(i, true)
		}
		fake.Members[name+"-0"] = &arcade.Member{PeerID: "p0", IsLeader: true, LeaderID: "p0"}
		fake.Members[name+"-1"] = &arcade.Member{PeerID: "p1", LeaderID: "p0"}
		fake.Members[name+"-2"] = &arcade.Member{PeerID: "p2", LeaderID: "p0"}

		res := reconcileOnce()
		c := get()
		Expect(c.Status.Leader).To(Equal(name + "-0"))
		Expect(c.Status.ObservedGeneration).To(Equal(c.Generation))
		Expect(c.Status.Members).To(HaveLen(3))
		Expect(meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable)).To(BeTrue())
		for _, cond := range c.Status.Conditions {
			Expect(cond.ObservedGeneration).To(Equal(c.Generation), cond.Type)
		}
		Expect(meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionDegraded)).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(15*time.Second), "a node that stops is not seen in any other way for most of a minute")
	})

	It("reports a missing pod as an unready member (TestMissingPod)", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(3)
		reconcileOnce()
		createPod(0, true)
		fake.Members[name+"-0"] = &arcade.Member{PeerID: "p0", IsLeader: true, LeaderID: "p0"}

		res := reconcileOnce()
		c := get()
		Expect(c.Status.Members).To(HaveLen(3))
		Expect(c.Status.Members[1].Ready).To(BeFalse())
		Expect(meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable)).To(BeFalse())
		Expect(res.RequeueAfter).To(Equal(15 * time.Second))
	})

	It("is Degraded when the credentials Secret is missing (TestMissingSecretIsDegraded)", func() {
		createCluster(1)
		res := reconcileOnce()

		c := get()
		cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("CredentialsMissing"))
		Expect(cond.Message).To(ContainSubstring(name + "-root"))
		Expect(cond.Message).To(ContainSubstring(resources.RootPasswordKey))
		Expect(res.RequeueAfter).To(Equal(30 * time.Second))
		Expect(k8sClient.Get(context.Background(), key, &appsv1.StatefulSet{})).To(Succeed(), "owned objects are still created")
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Warning CredentialsMissing"))

		By("a member the operator cannot ask is not a lost quorum")
		createPod(0, true)
		reconcileOnce()
		expectCannotObserve()
	})

	It("is Degraded when the Secret lacks the key", func() {
		createSecret(map[string]string{"other": "x"})
		createCluster(1)
		reconcileOnce()
		cond := meta.FindStatusCondition(get().Status.Conditions, v1alpha1.ConditionDegraded)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Reason).To(Equal("CredentialsMissing"))
	})

	It("is Degraded when a member rejects the password (TestUnauthorizedIsDegraded)", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(1)
		reconcileOnce()
		createPod(0, true)
		fake.Errors[name+"-0"] = fmt.Errorf("login: %w", arcade.ErrUnauthorized)

		reconcileOnce()
		cond := meta.FindStatusCondition(get().Status.Conditions, v1alpha1.ConditionDegraded)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("Unauthorized"))
		Expect(strings.Join(events(), "|")).To(ContainSubstring("Warning Unauthorized"))
		expectCannotObserve()
	})

	It("clears Degraded once the Secret appears", func() {
		createCluster(1)
		reconcileOnce()
		Expect(meta.IsStatusConditionTrue(get().Status.Conditions, v1alpha1.ConditionDegraded)).To(BeTrue())
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		reconcileOnce()
		cond := meta.FindStatusCondition(get().Status.Conditions, v1alpha1.ConditionDegraded)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("AsExpected"))
	})

	It("follows pvcRetention on the StatefulSet's volume retention policy, on create and update", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(3)
		reconcileOnce()
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		Expect(sts.Spec.PersistentVolumeClaimRetentionPolicy).NotTo(BeNil())
		Expect(sts.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted).To(Equal(appsv1.RetainPersistentVolumeClaimRetentionPolicyType))
		Expect(sts.Spec.PersistentVolumeClaimRetentionPolicy.WhenScaled).To(Equal(appsv1.RetainPersistentVolumeClaimRetentionPolicyType))

		c := get()
		c.Spec.PVCRetention = v1alpha1.PVCDelete
		Expect(k8sClient.Update(context.Background(), c)).To(Succeed())
		reconcileOnce()
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		Expect(sts.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted).To(Equal(appsv1.DeletePersistentVolumeClaimRetentionPolicyType))
		Expect(sts.Spec.PersistentVolumeClaimRetentionPolicy.WhenScaled).To(Equal(appsv1.RetainPersistentVolumeClaimRetentionPolicyType),
			"the operator deletes the volumes of a scaled-down member itself, after the Raft removal")
	})

	It("keeps existing labels on owned objects", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(1)
		reconcileOnce()
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		sts.Labels["team"] = "db"
		Expect(k8sClient.Update(context.Background(), sts)).To(Succeed())
		reconcileOnce()
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		Expect(sts.Labels).To(HaveKeyWithValue("team", "db"))
		Expect(sts.Labels).To(HaveKeyWithValue("app.kubernetes.io/managed-by", "arcadedb-operator"))
	})

	It("does not overwrite InitialPeers or the template from a stale read (TestStaleReadRequeues)", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(3)
		stale := get() // InitialPeers 0, old resourceVersion
		reconcileOnce()
		Expect(get().Status.InitialPeers).To(Equal(int32(3)))
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		before := sts.Spec.Template.Spec.Containers[0].Command

		fresh := get()
		fresh.Spec.Replicas = 5
		Expect(k8sClient.Update(context.Background(), fresh)).To(Succeed())
		stale.Spec.Replicas = 5 // the newer spec seen with older status
		// A stale read from any source: the optimistic status write must still refuse it.
		r.Client = staleClient{Client: k8sClient, stale: stale}
		r.APIReader = r.Client

		res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueConflict))
		Expect(get().Status.InitialPeers).To(Equal(int32(3)))
		Expect(k8sClient.Get(context.Background(), key, sts)).To(Succeed())
		Expect(sts.Spec.Template.Spec.Containers[0].Command).To(Equal(before))
	})

	// On a real cluster the StatefulSet controller writes the StatefulSet's status
	// between our read and our update: that conflict is a retry, not a reconcile error.
	It("requeues without an error when the StatefulSet update conflicts", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(3)
		reconcileOnce()
		c := get()
		c.Spec.Image = "arcadedata/arcadedb:27.1.1"
		Expect(k8sClient.Update(context.Background(), c)).To(Succeed())

		r.Client = interceptor.NewClient(watchClient(), interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*appsv1.StatefulSet); ok {
					return apierrors.NewConflict(appsv1.Resource("statefulsets"), obj.GetName(), fmt.Errorf("the object has been modified"))
				}
				return cl.Update(ctx, obj, opts...)
			},
		})
		res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueConflict))
	})

	// Deleting a namespace removes the owned objects before the cluster: recreating
	// them is refused, and the refusal is no reconcile error.
	It("stops without an error while the namespace is terminating", func() {
		createSecret(map[string]string{resources.RootPasswordKey: "pw"})
		createCluster(3)
		r.Client = interceptor.NewClient(watchClient(), interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.Service); ok {
					return &apierrors.StatusError{ErrStatus: metav1.Status{
						Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden,
						Message: "unable to create new content in namespace because it is being terminated",
						Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{Type: corev1.NamespaceTerminatingCause}}},
					}}
				}
				return cl.Create(ctx, obj, opts...)
			},
		})
		res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeZero())
	})
})

// watchClient is a client of the test API server that interceptor.NewClient accepts.
func watchClient() client.WithWatch {
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	return c
}

// staleClient serves a stored, outdated ArcadeDBCluster on Get, as a lagging cache would.
type staleClient struct {
	client.Client
	stale *v1alpha1.ArcadeDBCluster
}

func (s staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if c, ok := obj.(*v1alpha1.ArcadeDBCluster); ok {
		s.stale.DeepCopyInto(c)
		return nil
	}
	return s.Client.Get(ctx, key, obj, opts...)
}
