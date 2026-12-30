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
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/event"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
)

// busyMembers are members under a write load: their applied index is another one at every call.
type busyMembers struct {
	arcade.ArcadeClient
	calls *atomic.Int64
}

func (b busyMembers) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	n := b.calls.Add(1)
	m, err := b.ArcadeClient.Status(ctx, endpoint)
	if err == nil {
		m.AppliedIndex, m.LeaderCommitIndex = n, n+1
	}
	return m, err
}

// noSchedules is an API server that does not list the schedules, an error that waits until the status is stored.
type noSchedules struct{ client.Reader }

func (n noSchedules) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*v1alpha1.ArcadeDBBackupScheduleList); ok {
		return errors.New("schedules are forbidden")
	}
	return n.Reader.List(ctx, list, opts...)
}

// manage runs the operator for this cluster only, with members under a write load, and returns what counts its looks.
func (e *tlsEnv) manage(change func(r *ArcadeDBClusterReconciler)) (looks func() int64) {
	GinkgoHelper()
	anyName := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{testNamespace: {}},
			// What other specs left there would wake up their clusters.
			DefaultLabelSelector: labels.SelectorFromSet(labels.Set{"app.kubernetes.io/instance": e.name}),
			ByObject: map[client.Object]cache.ByObject{
				&v1alpha1.ArcadeDBCluster{}: {Label: labels.Everything(), Field: fields.OneTermEqualSelector("metadata.name", e.name)},
			},
		},
		Client:     client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
		Controller: config.Controller{SkipNameValidation: &anyName},
	})
	Expect(err).NotTo(HaveOccurred())
	var calls atomic.Int64
	r := &ArcadeDBClusterReconciler{
		Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Scheme: mgr.GetScheme(), Recorder: e.rec, Endpoint: testEndpoint,
		Arcade: func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return busyMembers{e.fake, &calls}, nil },
	}
	change(r)
	Expect(r.SetupWithManager(mgr)).To(Succeed())
	running, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(running) }()
	DeferCleanup(func() {
		stop()
		Eventually(done, 30*time.Second).Should(Receive(BeNil()))
	})
	return func() int64 { return calls.Load() / 3 }
}

var _ = Describe("What wakes up a cluster", func() {
	DescribeTable("is every update but one of the progress of the members", func(change func(c *v1alpha1.ArcadeDBCluster), wakes bool) {
		before := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: "c", ResourceVersion: "1", Generation: 1}}
		before.Status.Members = []v1alpha1.MemberStatus{{Pod: "c-0", Ready: true, AppliedIndex: 5}, {Pod: "c-1", Ready: true, AppliedIndex: 4, Lag: 1}}
		after := before.DeepCopy()
		after.ResourceVersion = "2"
		after.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "operator"}}
		after.Status.Members[0].AppliedIndex, after.Status.Members[1].Lag = 9, 5
		change(after)
		kept := after.DeepCopy()
		Expect(clusterChanged().Update(event.UpdateEvent{ObjectOld: before, ObjectNew: after})).To(Equal(wakes))
		Expect(after).To(Equal(kept), "the objects belong to the cache")
	},
		Entry("only the progress", func(*v1alpha1.ArcadeDBCluster) {}, false),
		Entry("the spec", func(c *v1alpha1.ArcadeDBCluster) { c.Generation, c.Spec.Replicas = 2, 5 }, true),
		Entry("an annotation", func(c *v1alpha1.ArcadeDBCluster) { c.Annotations = map[string]string{allowDisruptive: annotationOn} }, true),
		Entry("the deletion", func(c *v1alpha1.ArcadeDBCluster) { c.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)} }, true),
		Entry("the claim of a run", func(c *v1alpha1.ArcadeDBCluster) { c.Status.ActiveRun = &v1alpha1.RunRef{} }, true),
		Entry("a recorded step", func(c *v1alpha1.ArcadeDBCluster) { c.Status.Upgrade = &v1alpha1.UpgradeState{Step: stepSelectPod} }, true),
		Entry("a member that is not Ready", func(c *v1alpha1.ArcadeDBCluster) { c.Status.Members[1].Ready = false }, true),
		Entry("a member that is gone", func(c *v1alpha1.ArcadeDBCluster) { c.Status.Members = c.Status.Members[:1] }, true),
	)

	It("is not its own status write under a write load, but a change of the user, in a running manager", func() {
		e := newTLSEnv()
		e.running(3)
		looks := e.manage(func(*ArcadeDBClusterReconciler) {})
		Eventually(func() int64 { return e.get().Status.Members[0].AppliedIndex }, 10*time.Second, 50*time.Millisecond).Should(BeNumerically(">", 0))
		// The first looks may follow each other: every object there is counts as new.
		time.Sleep(time.Second)
		before := looks()
		Consistently(looks, 4*time.Second, 100*time.Millisecond).Should(BeNumerically("<=", before+1), "the next look is due after 15 seconds")

		before = looks()
		e.annotate("example.com/touched")
		Eventually(looks, 5*time.Second, 50*time.Millisecond).Should(BeNumerically(">", before))
	})

	It("is an error that stays, no later than any other problem, in a running manager", func() {
		Expect((&ArcadeDBClusterReconciler{}).longestRetry()).To(Equal(15 * time.Second))
		e := newTLSEnv()
		e.running(3)
		looks := e.manage(func(r *ArcadeDBClusterReconciler) {
			r.APIReader, r.retryWithin = noSchedules{r.APIReader}, 250*time.Millisecond
		})
		// Without a limit the waits double: the last ones before this are of 1.3 and 2.6 seconds, and the next one is of 5.1.
		time.Sleep(6 * time.Second)
		before := looks()
		Eventually(looks, 2*time.Second, 50*time.Millisecond).Should(BeNumerically(">=", before+4))
		Expect(e.get().Status.Members[0].AppliedIndex).To(BeNumerically(">", 0), "the status is stored all the same")
	})
})
