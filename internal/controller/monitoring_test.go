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
	"errors"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	keySpec = "spec"
	foreign = "theirs"
	release = "release"
)

func monitoring(c *v1alpha1.ArcadeDBCluster) {
	c.Spec.Monitoring = &v1alpha1.MonitoringSpec{Enabled: true}
}

func monitoringOff(c *v1alpha1.ArcadeDBCluster) { c.Spec.Monitoring = nil }

// monitor is the ServiceMonitor with the name of the cluster, nil without one.
func (e *tlsEnv) monitor() *unstructured.Unstructured {
	GinkgoHelper()
	m := &unstructured.Unstructured{}
	m.SetGroupVersionKind(monitorGVK)
	err := k8sClient.Get(ctx, e.key, m)
	if apierrors.IsNotFound(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())
	return m
}

func (e *tlsEnv) endpoint() map[string]any {
	GinkgoHelper()
	m := e.monitor()
	Expect(m).NotTo(BeNil())
	endpoints, _, err := unstructured.NestedSlice(m.Object, keySpec, "endpoints")
	Expect(err).NotTo(HaveOccurred())
	Expect(endpoints).To(HaveLen(1))
	return endpoints[0].(map[string]any)
}

// scrapedCopy is the certificate copy with the CA that Prometheus is told to use.
func (e *tlsEnv) scrapedCopy() string {
	GinkgoHelper()
	name, _, err := unstructured.NestedString(e.endpoint(), "tlsConfig", "ca", "secret", "name")
	Expect(err).NotTo(HaveOccurred())
	return name
}

func (e *tlsEnv) expectMonitoring(status metav1.ConditionStatus, reason string) {
	GinkgoHelper()
	cond := e.condition("MonitoringReady")
	Expect(cond.Reason).To(Equal(reason), cond.Message)
	Expect(cond.Status).To(Equal(status))
	Expect(e.condition("Degraded").Status).NotTo(Equal(metav1.ConditionTrue))
}

// foreignMonitor creates a ServiceMonitor of somebody else with the name of the cluster.
func (e *tlsEnv) foreignMonitor() *unstructured.Unstructured {
	GinkgoHelper()
	m := &unstructured.Unstructured{Object: map[string]any{keySpec: map[string]any{
		"selector": map[string]any{}, "endpoints": []any{map[string]any{"port": foreign}},
	}}}
	m.SetGroupVersionKind(monitorGVK)
	m.SetName(e.name)
	m.SetNamespace(testNamespace)
	Expect(k8sClient.Create(ctx, m)).To(Succeed())
	return m
}

var _ = Describe("Monitoring of a cluster", func() {
	const missing, conflict, failed = "PrometheusOperatorMissing", "ServiceMonitorConflict", "ServiceMonitorFailed"
	var e *tlsEnv
	BeforeEach(func() { e = newTLSEnv() })

	It("creates a ServiceMonitor that the cluster owns, and then writes nothing more", func() {
		e.create(3, monitoring, func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Monitoring.Labels = map[string]string{release: "prometheus"}
			c.Spec.Monitoring.CredentialsSecret = "not-there"
		})
		e.settle()
		e.expectAvailable()
		e.expectMonitoring(metav1.ConditionTrue, "AsExpected")
		m := e.monitor()
		Expect(metav1.IsControlledBy(m, e.get())).To(BeTrue())
		Expect(m.GetLabels()).To(HaveKeyWithValue(release, "prometheus"))
		Expect(e.endpoint()).To(HaveKey("basicAuth"))
		Expect(e.events()).NotTo(ContainSubstring("Monitor"))

		e.writes, e.monitorPatches = nil, 0
		e.tick()
		Expect(e.writes).To(BeEmpty())
		Expect(e.monitorPatches).To(BeZero(), "not even one that changes nothing")
	})

	It("undoes a foreign edit, and drops a label that is not in the spec any more", func() {
		e.create(3, monitoring, func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Monitoring.Labels = map[string]string{release: "a", "team": "b"}
		})
		e.settle()
		want := e.monitor()
		edited := want.DeepCopy()
		Expect(unstructured.SetNestedSlice(edited.Object, []any{map[string]any{"port": "rpc", "interval": "1s"}}, keySpec, "endpoints")).To(Succeed())
		Expect(unstructured.SetNestedField(edited.Object, "x", keySpec, "jobLabel")).To(Succeed())
		edited.SetAnnotations(map[string]string{foreign: "stays"})
		Expect(k8sClient.Update(ctx, edited)).To(Succeed())
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Monitoring.Labels = map[string]string{release: "a"} })
		pods := e.pods()
		e.settle()
		m := e.monitor()
		Expect(m.Object[keySpec]).To(Equal(want.Object[keySpec]))
		Expect(m.GetLabels()).To(HaveKeyWithValue(release, "a"))
		Expect(m.GetLabels()).NotTo(HaveKey("team"))
		Expect(m.GetAnnotations()).To(HaveKey(foreign))
		for name, p := range e.pods() {
			Expect(p.UID).To(Equal(pods[name].UID), "a label restarts nothing")
		}
	})

	It("creates it again when somebody deletes it", func() {
		e.create(3, monitoring)
		e.settle()
		Expect(k8sClient.Delete(ctx, e.monitor())).To(Succeed())
		e.settle()
		Expect(e.monitor()).NotTo(BeNil())
	})

	It("follows HTTPS and a renewed certificate", func() {
		e.running(3, monitoring)
		Expect(e.endpoint()).To(And(HaveKeyWithValue("port", "http"), Not(HaveKey("tlsConfig"))))

		By("HTTPS is turned on")
		e.setSource(e.issue(e.ca, 3))
		e.edit(e.withHTTPSOnly)
		e.settle()
		old := e.get().Status.TLS.SecretName
		Expect(e.get().Status.TLS.HTTPS).To(BeTrue())
		Expect(e.endpoint()).To(HaveKeyWithValue("port", "https"))
		Expect(e.scrapedCopy()).To(Equal(old))

		By("the certificate is renewed")
		e.setSource(e.issue(e.ca, 3))
		e.while(func() bool { return e.secret(old) != nil }, func() {
			e.tick()
			Expect(e.secret(e.scrapedCopy())).NotTo(BeNil(), "it names a copy that exists")
		})
		Expect(e.scrapedCopy()).To(Equal(e.get().Status.TLS.SecretName))
		Expect(e.scrapedCopy()).NotTo(Equal(old))
		e.expectMonitoring(metav1.ConditionTrue, "AsExpected")
	})

	DescribeTable("deletes it when turned off", func(off func(c *v1alpha1.ArcadeDBCluster)) {
		e.create(3, monitoring)
		e.settle()
		Expect(e.monitor()).NotTo(BeNil())
		e.edit(off)
		e.settle()
		Expect(e.monitor()).To(BeNil())
		Expect(e.condition("MonitoringReady").Reason).To(BeEmpty())
		for _, p := range e.pods() {
			Expect(strings.Join(p.Spec.Containers[0].Command, " ")).NotTo(ContainSubstring("rometheus"))
		}
		e.expectAvailable()
	},
		Entry("with the field gone", monitoringOff),
		Entry("with enabled false", func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Monitoring.Enabled = false }),
	)

	// Without the condition nothing would ever look for it again.
	It("deletes one that was created right before the operator stopped, although monitoring is off since", func() {
		e.running(3)
		e.edit(monitoring)
		e.stopAfterWrite = true
		e.while(func() bool { return e.monitor() == nil }, e.tick)
		e.stopAfterWrite = false
		e.edit(monitoringOff)
		e.settle()
		Expect(e.monitor()).To(BeNil())
		Expect(e.condition("MonitoringReady").Reason).To(BeEmpty())
	})

	It("says once that the Prometheus Operator is missing, and goes on when it is installed", func() {
		e.noMonitors = true
		e.create(3, monitoring)
		e.settle()
		e.expectMonitoring(metav1.ConditionFalse, missing)
		e.expectAvailable()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
		e.settle()
		Expect(e.pods()).To(HaveLen(5))
		Expect(strings.Count(e.events(), "Warning "+missing)).To(Equal(1))

		e.noMonitors = false
		e.settle()
		e.expectMonitoring(metav1.ConditionTrue, "AsExpected")
		Expect(e.monitor()).NotTo(BeNil())
	})

	It("drops the condition when it is turned off after the Prometheus Operator is gone", func() {
		e.create(3, monitoring)
		e.settle()
		e.noMonitors = true
		e.edit(monitoringOff)
		e.settle()
		Expect(e.condition("MonitoringReady").Reason).To(BeEmpty())
	})

	It("leaves the ServiceMonitor of somebody else alone, also when turned off", func() {
		theirs := e.foreignMonitor()
		e.create(3, monitoring)
		e.settle()
		e.expectMonitoring(metav1.ConditionFalse, conflict)
		e.expectAvailable()
		Expect(strings.Count(e.events(), "Warning "+conflict)).To(Equal(1))
		e.edit(monitoringOff)
		e.settle()
		Expect(e.condition("MonitoringReady").Reason).To(BeEmpty())
		Expect(e.monitor()).To(Equal(theirs))
	})

	It("says what the API server refused, scales and upgrades all the same, and tries again", func() {
		e.running(3, monitoring)
		e.monitorErr = errors.New("servicemonitors is forbidden")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Replicas = 2
			c.Spec.Image = otherImage
		})
		e.annotate(allowDisruptive)
		e.settle()
		e.expectMonitoring(metav1.ConditionFalse, failed)
		Expect(e.condition("MonitoringReady").Message).To(ContainSubstring("servicemonitors is forbidden"))
		Expect(strings.Count(e.events(), "Warning "+failed)).To(Equal(1))
		Expect(e.pods()).To(HaveLen(2))
		for _, p := range e.pods() {
			Expect(p.Spec.Containers[0].Image).To(Equal(otherImage))
		}

		By("turning it off keeps the condition until the ServiceMonitor is gone")
		e.edit(monitoringOff)
		e.settle()
		e.expectMonitoring(metav1.ConditionFalse, failed)
		Expect(e.monitor()).NotTo(BeNil())
		e.monitorErr = nil
		e.settle()
		Expect(e.monitor()).To(BeNil())
		Expect(e.condition("MonitoringReady").Reason).To(BeEmpty())
	})

	It("says that the create was refused, and tries again", func() {
		e.running(3)
		e.monitorCreateErr = errors.New("create is forbidden")
		e.edit(monitoring)
		e.settle()
		e.expectMonitoring(metav1.ConditionFalse, failed)
		Expect(e.condition("MonitoringReady").Message).To(ContainSubstring("create is forbidden"))
		Expect(strings.Count(e.events(), "Warning "+failed)).To(Equal(1))
		Expect(e.monitor()).To(BeNil())
		e.expectAvailable()

		e.monitorCreateErr = nil
		e.settle()
		e.expectMonitoring(metav1.ConditionTrue, "AsExpected")
		Expect(e.monitor()).NotTo(BeNil())
	})

	It("goes on with no scale-down when the cluster changed since it was read, which the first condition shows", func() {
		e.running(5)
		e.lead(e.pod(4))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 3 })
		e.while(func() bool { return e.get().Status.ScaleDown == nil }, e.tick)
		e.edit(monitoring)
		changed := false
		e.beforeStatus = func(c *v1alpha1.ArcadeDBCluster) {
			cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionMonitoringReady)
			if !changed && cond != nil && cond.Reason == reasonServiceMonitorPending {
				changed = true
				e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
			}
		}
		res, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
		Expect(err).NotTo(HaveOccurred())
		Expect(changed).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(requeueConflict))
		Expect(e.fake.CallsSnapshot()).NotTo(ContainElement(HavePrefix("transfer:")))
		Expect(e.monitor()).To(BeNil())

		e.settle()
		e.expectMonitoring(metav1.ConditionTrue, "AsExpected")
		Expect(e.pods()).To(HaveLen(5))
	})

	It("gives the headless Service of a running cluster its label without a restart", func() {
		e.running(3)
		Expect(e.monitor()).To(BeNil())
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: e.name + "-headless", Namespace: testNamespace}}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(svc), svc)).To(Succeed())
		delete(svc.Labels, "arcadedb.com/service")
		Expect(k8sClient.Update(ctx, svc)).To(Succeed())
		pods := e.pods()
		e.settle()
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(svc), svc)).To(Succeed())
		Expect(svc.Labels).To(HaveKeyWithValue("arcadedb.com/service", "headless"))
		for name, p := range e.pods() {
			Expect(p.UID).To(Equal(pods[name].UID))
		}
	})
})
