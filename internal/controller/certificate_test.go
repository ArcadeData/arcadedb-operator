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
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	dto "github.com/prometheus/client_model/go"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

// Spelled out, so a renamed constant fails here.
const (
	allowDisruptive  = "arcadedb.com/allow-disruptive-upgrade"
	allowFullRestart = "arcadedb.com/allow-full-restart"
	resumeUpgrade    = "arcadedb.com/resume-upgrade"

	caKey      = "ca.crt"
	certKey    = "tls.crt"
	privateKey = "tls.key"

	otherImage = "arcadedata/arcadedb:27.1.1"
)

var (
	errKilled      = errors.New("the operator stopped")
	monitorGVK     = schema.GroupVersionKind{Group: "monitoring.coreos.com", Version: "v1", Kind: "ServiceMonitor"}
	certificateGVK = schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Certificate"}
)

// tlsEnv is a cluster on the test API server, with the StatefulSet controller, the kubelet and the Raft group played by it.
type tlsEnv struct {
	name string
	key  types.NamespacedName
	now  time.Time
	fake *arcade.Fake
	rec  *record.FakeRecorder
	r    *ArcadeDBClusterReconciler
	ca   *tlstest.CA

	// writes are those that changed something, in order.
	writes []string
	// stopAfterWrite ends every reconcile after its first such write, like an operator that is killed there.
	stopAfterWrite, stopped bool
	// noCertManager is an API server without the CRD.
	noCertManager bool
	// noMonitors is an API server without the CRD of the ServiceMonitor, and monitorErr its answer to every call about one.
	noMonitors bool
	monitorErr error
	// monitorCreateErr is its answer to a create only.
	monitorCreateErr error
	// beforeStatus runs before every status write of the operator.
	beforeStatus func(c *v1alpha1.ArcadeDBCluster)
	// monitorPatches counts the patches of a ServiceMonitor, also those that change nothing.
	monitorPatches int
	// down are the pods that do not come back.
	down map[int]bool
	// lost is a copy that the test took away.
	lost string
	// templates are the copies the pod template went through, "" without TLS.
	templates []string
	// log are the events seen so far.
	log []string
	// play is what the rest of Kubernetes does after a reconcile: kube, unless an env that is built on this one has its own.
	play func()
	// built is what such an env adds to the clients of every new operator.
	built func()
}

func newTLSEnv() *tlsEnv {
	GinkgoHelper()
	seq++
	e := &tlsEnv{
		// Not "tls-1": in the name of a copy, tls-1-tls-1f1b, that would be there twice, by the chance of the hash.
		name: fmt.Sprintf("member-%d", seq), now: time.Now().Truncate(time.Second), fake: arcade.NewFake(),
		rec: record.NewFakeRecorder(1000), ca: tlstest.NewCA(GinkgoTB(), "a"), down: map[int]bool{},
	}
	e.key = types.NamespacedName{Namespace: testNamespace, Name: e.name}
	e.fake.OnCall = func(call string) {
		if strings.HasPrefix(call, "transfer:") {
			e.lead(call[strings.Index(call, "->")+2:])
		}
		if strings.HasPrefix(call, "remove:") {
			e.fake.Lock()
			delete(e.fake.Members, call[strings.LastIndex(call, ":")+1:])
			e.listPeers()
			e.fake.Unlock()
		}
	}
	e.play = e.kube
	e.restartOperator()
	return e
}

// listPeers lets every member list the members there are. The fake is locked.
func (e *tlsEnv) listPeers() {
	peers := make([]arcade.Peer, 0, len(e.fake.Members))
	for name := range e.fake.Members {
		peers = append(peers, arcade.Peer{ID: name, Address: name + ":2434"})
	}
	for _, m := range e.fake.Members {
		m.Peers = peers
	}
}

// restartOperator replaces the reconciler by a new one, which remembers nothing.
func (e *tlsEnv) restartOperator() {
	GinkgoHelper()
	e.stopped = false
	// changed notes a write that did something.
	changed := func(what string, before string, obj client.Object, err error) error {
		if err != nil || (before != "" && before == obj.GetResourceVersion()) {
			return err
		}
		e.writes = append(e.writes, what+" "+strings.ReplaceAll(obj.GetName(), e.name, "X"))
		e.stopped = e.stopAfterWrite
		return nil
	}
	kind := func(obj client.Object) string {
		gvk, err := k8sClient.GroupVersionKindFor(obj)
		Expect(err).NotTo(HaveOccurred())
		return gvk.Kind
	}
	noMatch := func(obj client.Object) error {
		if _, ok := obj.(*unstructured.Unstructured); !ok {
			return nil
		}
		gvk := obj.GetObjectKind().GroupVersionKind()
		if (gvk == certificateGVK && e.noCertManager) || (gvk == monitorGVK && e.noMonitors) {
			return &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
		}
		if gvk == monitorGVK {
			return e.monitorErr
		}
		return nil
	}
	cached := interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			// A read through the cached client starts an informer, which needs rights the operator does not have.
			if _, ok := obj.(*unstructured.Unstructured); ok || strings.HasPrefix(k.Name, e.name+"-tls") {
				return errors.New("read through the cached client: " + k.Name)
			}
			return cl.Get(ctx, k, obj, opts...)
		},
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if e.stopped {
				return errKilled
			}
			if err := noMatch(obj); err != nil {
				return err
			}
			if obj.GetObjectKind().GroupVersionKind() == monitorGVK && e.monitorCreateErr != nil {
				return e.monitorCreateErr
			}
			return changed("create "+kind(obj), "", obj, cl.Create(ctx, obj, opts...))
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if e.stopped {
				return errKilled
			}
			o := client.UpdateOptions{}
			if o.ApplyOptions(opts); len(o.DryRun) > 0 {
				return cl.Update(ctx, obj, opts...)
			}
			before := obj.GetResourceVersion()
			return changed("update "+kind(obj), before, obj, cl.Update(ctx, obj, opts...))
		},
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if e.stopped {
				return errKilled
			}
			if err := noMatch(obj); err != nil {
				return err
			}
			if obj.GetObjectKind().GroupVersionKind() == monitorGVK {
				e.monitorPatches++
			}
			before := obj.GetResourceVersion()
			return changed("patch "+kind(obj), before, obj, cl.Patch(ctx, obj, patch, opts...))
		},
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if e.stopped {
				return errKilled
			}
			if err := noMatch(obj); err != nil {
				return err
			}
			return changed("delete "+kind(obj), "", obj, cl.Delete(ctx, obj, opts...))
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if e.stopped {
				return errKilled
			}
			if c, ok := obj.(*v1alpha1.ArcadeDBCluster); ok && e.beforeStatus != nil {
				e.beforeStatus(c)
			}
			before := obj.GetResourceVersion()
			return changed("status", before, obj, cl.SubResource(sub).Update(ctx, obj, opts...))
		},
	})
	uncached := interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := noMatch(obj); err != nil {
				return err
			}
			return cl.Get(ctx, k, obj, opts...)
		},
	})
	e.r = &ArcadeDBClusterReconciler{
		Client: cached, APIReader: uncached, Scheme: k8sClient.Scheme(), Recorder: e.rec,
		Arcade:   func(_, _ string, _ []byte) (arcade.ArcadeClient, error) { return e.fake, nil },
		Endpoint: testEndpoint, Now: func() time.Time { return e.now },
	}
	if e.built != nil {
		e.built()
	}
}

func (e *tlsEnv) pod(i int) string { return fmt.Sprintf("%s-%d", e.name, i) }

func (e *tlsEnv) lead(pod string) {
	e.fake.Lock()
	defer e.fake.Unlock()
	for name, m := range e.fake.Members {
		m.IsLeader, m.LeaderID = name == pod, pod
	}
}

func (e *tlsEnv) get() *v1alpha1.ArcadeDBCluster {
	GinkgoHelper()
	c := &v1alpha1.ArcadeDBCluster{}
	Expect(k8sClient.Get(ctx, e.key, c)).To(Succeed())
	return c
}

// edit changes the spec or the annotations.
func (e *tlsEnv) edit(change func(c *v1alpha1.ArcadeDBCluster)) {
	GinkgoHelper()
	c := e.get()
	if c.Annotations == nil {
		c.Annotations = map[string]string{}
	}
	change(c)
	Expect(k8sClient.Update(ctx, c)).To(Succeed())
}

func (e *tlsEnv) annotate(key string) {
	GinkgoHelper()
	e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Annotations[key] = annotationOn })
}

func (e *tlsEnv) sts() *appsv1.StatefulSet {
	GinkgoHelper()
	sts := &appsv1.StatefulSet{}
	err := k8sClient.Get(ctx, e.key, sts)
	if apierrors.IsNotFound(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())
	return sts
}

func (e *tlsEnv) secret(name string) *corev1.Secret {
	GinkgoHelper()
	s := &corev1.Secret{}
	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: testNamespace, Name: name}, s)
	if apierrors.IsNotFound(err) {
		return nil
	}
	Expect(err).NotTo(HaveOccurred())
	return s
}

func (e *tlsEnv) certificate() *unstructured.Unstructured {
	GinkgoHelper()
	cert := &unstructured.Unstructured{}
	cert.SetGroupVersionKind(certificateGVK)
	Expect(k8sClient.Get(ctx, e.key, cert)).To(Succeed())
	return cert
}

func (e *tlsEnv) pods() map[string]*corev1.Pod {
	GinkgoHelper()
	list := &corev1.PodList{}
	Expect(k8sClient.List(ctx, list, client.InNamespace(testNamespace), client.MatchingLabels{"app.kubernetes.io/instance": e.name})).To(Succeed())
	pods := map[string]*corev1.Pod{}
	for i := range list.Items {
		pods[list.Items[i].Name] = &list.Items[i]
	}
	return pods
}

func (e *tlsEnv) condition(t string) metav1.Condition {
	GinkgoHelper()
	cond := meta.FindStatusCondition(e.get().Status.Conditions, t)
	if cond == nil {
		return metav1.Condition{}
	}
	return *cond
}

// expectTLSReady checks the condition: True only for AsExpected.
func (e *tlsEnv) expectTLSReady(reason, message string) {
	GinkgoHelper()
	cond := e.condition("TLSReady")
	Expect(cond.Reason).To(Equal(reason), cond.Message)
	want := metav1.ConditionFalse
	if reason == "AsExpected" {
		want = metav1.ConditionTrue
	}
	Expect(cond.Status).To(Equal(want))
	Expect(cond.Message).To(ContainSubstring(message))
}

func (e *tlsEnv) expectAvailable() {
	GinkgoHelper()
	Expect(e.condition("Available").Status).To(Equal(metav1.ConditionTrue))
}

func (e *tlsEnv) events() string {
	for {
		select {
		case ev := <-e.rec.Events:
			e.log = append(e.log, ev)
		default:
			return strings.Join(e.log, "|")
		}
	}
}

// mounted is the copy a pod, or the template, mounts. It is "" without TLS.
func mounted(spec corev1.PodSpec) string {
	for _, v := range spec.Volumes {
		if v.Name == "tls" {
			return v.Secret.SecretName
		}
	}
	return ""
}

func servesTLS(spec corev1.PodSpec) (https, replication bool) {
	args := spec.Containers[0].Command
	return slices.Contains(args, "-Darcadedb.ssl.enabled=true"), slices.Contains(args, "-Darcadedb.ha.tls.enabled=true")
}

func (e *tlsEnv) material(name string) *tlsmaterial.Material {
	GinkgoHelper()
	s := e.secret(name)
	Expect(s).NotTo(BeNil(), name)
	m, err := tlsmaterial.FromSecret(s.Data)
	Expect(err).NotTo(HaveOccurred())
	return m
}

// issue makes a certificate that covers the given number of members, changed by the options.
func (e *tlsEnv) issue(ca *tlstest.CA, members int32, change ...func(*tlstest.Options)) map[string][]byte {
	GinkgoHelper()
	c := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: e.name, Namespace: testNamespace}}
	o := tlstest.Options{DNSNames: []string{e.name, e.name + ".default.svc", e.name + ".default.svc.cluster.local"}}
	for i := range members {
		o.DNSNames = append(o.DNSNames, resources.PodNames(c, i)...)
	}
	for _, f := range change {
		f(&o)
	}
	p := ca.Issue(o)
	return map[string][]byte{certKey: p.CertPEM, privateKey: p.KeyPEM, caKey: ca.PEM()}
}

func (e *tlsEnv) sourceName() string { return e.name + "-src" }

// setSource creates the Secret the spec names, or replaces its data.
func (e *tlsEnv) setSource(data map[string][]byte) {
	GinkgoHelper()
	e.setSecret(e.sourceName(), data)
}

func (e *tlsEnv) setSecret(name string, data map[string][]byte) {
	GinkgoHelper()
	s := e.secret(name)
	if s == nil {
		Expect(k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}, Data: data})).To(Succeed())
		return
	}
	s.Data = data
	Expect(k8sClient.Update(ctx, s)).To(Succeed())
}

func (e *tlsEnv) withTLS(c *v1alpha1.ArcadeDBCluster) {
	c.Spec.TLS = &v1alpha1.TLSSpec{SecretName: e.sourceName()}
}

func (e *tlsEnv) withHTTPSOnly(c *v1alpha1.ArcadeDBCluster) {
	c.Spec.TLS = &v1alpha1.TLSSpec{SecretName: e.sourceName(), Replication: new(false)}
}

// create makes the cluster object and its root password.
func (e *tlsEnv) create(replicas int32, change ...func(c *v1alpha1.ArcadeDBCluster)) {
	GinkgoHelper()
	e.setSecret(e.name+"-root", map[string][]byte{resources.RootPasswordKey: []byte(testPassword)})
	c := &v1alpha1.ArcadeDBCluster{
		ObjectMeta: metav1.ObjectMeta{Name: e.name, Namespace: testNamespace},
		Spec:       v1alpha1.ArcadeDBClusterSpec{Image: testImage, Replicas: replicas, CredentialsSecret: e.name + "-root"},
	}
	for _, f := range change {
		f(c)
	}
	Expect(k8sClient.Create(ctx, c)).To(Succeed())
}

func (e *tlsEnv) reconcile() {
	GinkgoHelper()
	_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
	if !e.stopped {
		Expect(err).NotTo(HaveOccurred())
	}
	if e.stopAfterWrite {
		e.restartOperator()
	}
}

// kube plays the StatefulSet controller and the kubelet.
func (e *tlsEnv) kube() {
	GinkgoHelper()
	sts := e.observeTemplate()
	if sts == nil {
		return
	}
	pods := e.pods()
	for i := range int(*sts.Spec.Replicas) {
		if pods[e.pod(i)] == nil && !e.down[i] {
			e.setReady(e.createPod(sts, i))
		}
	}
	for name, p := range pods {
		if ordinalOf(name) >= *sts.Spec.Replicas {
			Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
		}
	}
	e.joinGroup(sts, func(int) bool { return true })
}

// observeTemplate gives the StatefulSet the revision of its pod template, as its controller does. It is nil when there is none.
func (e *tlsEnv) observeTemplate() *appsv1.StatefulSet {
	GinkgoHelper()
	sts := e.sts()
	if sts == nil {
		return nil
	}
	if last := mounted(sts.Spec.Template.Spec); len(e.templates) == 0 || e.templates[len(e.templates)-1] != last {
		e.templates = append(e.templates, last)
	}
	raw, err := json.Marshal(sts.Spec.Template)
	Expect(err).NotTo(HaveOccurred())
	sum := sha256.Sum256(raw)
	rev := "rev-" + hex.EncodeToString(sum[:])[:10]
	if sts.Status.UpdateRevision != rev || sts.Status.ObservedGeneration != sts.Generation {
		sts.Status.UpdateRevision, sts.Status.ObservedGeneration, sts.Status.Replicas = rev, sts.Generation, *sts.Spec.Replicas
		Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())
	}
	return sts
}

// createPod creates a pod on the revision of the StatefulSet. It is not Ready yet.
func (e *tlsEnv) createPod(sts *appsv1.StatefulSet, i int) *corev1.Pod {
	GinkgoHelper()
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: e.pod(i), Namespace: testNamespace, Labels: maps.Clone(sts.Spec.Template.Labels)},
		Spec:       *sts.Spec.Template.Spec.DeepCopy(),
	}
	p.Labels["controller-revision-hash"] = sts.Status.UpdateRevision
	for _, template := range sts.Spec.VolumeClaimTemplates {
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: template.Name})
	}
	Expect(k8sClient.Create(ctx, p)).To(Succeed())
	return p
}

func (e *tlsEnv) setReady(p *corev1.Pod) {
	GinkgoHelper()
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
}

// joinGroup makes a member of the Raft group for every pod of the StatefulSet that runs, by its ordinal.
func (e *tlsEnv) joinGroup(sts *appsv1.StatefulSet, runs func(i int) bool) {
	e.fake.Lock()
	defer e.fake.Unlock()
	defer e.listPeers()
	leader := ""
	for name, m := range e.fake.Members {
		if m.IsLeader {
			leader = name
		}
	}
	if leader == "" {
		leader = e.pod(0)
	}
	for i := range int(*sts.Spec.Replicas) {
		if e.fake.Members[e.pod(i)] == nil && runs(i) {
			e.fake.Members[e.pod(i)] = &arcade.Member{PeerID: e.pod(i), LeaderID: leader, IsLeader: e.pod(i) == leader, Capabilities: []string{"capability"}}
		}
	}
}

// tick is one reconcile and what the rest of Kubernetes makes of it. After it the members must still work together.
func (e *tlsEnv) tick() {
	GinkgoHelper()
	e.reconcile()
	e.expectMembersTrustEachOther()
	e.play()
	e.expectMembersTrustEachOther()
}

// while repeats a step as long as the condition holds, but not for ever.
func (e *tlsEnv) while(condition func() bool, step func()) {
	GinkgoHelper()
	for range 60 {
		if !condition() {
			return
		}
		step()
	}
	Fail(fmt.Sprintf("no end: %v", e.writes))
}

// settle goes on until a reconcile changes nothing.
func (e *tlsEnv) settle() {
	GinkgoHelper()
	for range 120 {
		before := len(e.writes)
		pods := len(e.pods())
		e.tick()
		if len(e.writes) == before && len(e.pods()) == pods {
			return
		}
	}
	Fail(fmt.Sprintf("no end: %v", e.writes))
}

// expectMembersTrustEachOther checks the copies of the members, and of the operator, against each other, and that all exist.
func (e *tlsEnv) expectMembersTrustEachOther() {
	GinkgoHelper()
	copies := map[string]*tlsmaterial.Material{}
	for _, p := range e.pods() {
		if name := mounted(p.Spec); name != "" && name != e.lost && copies[name] == nil {
			copies[name] = e.material(name)
		}
	}
	if st := e.get().Status.TLS; st != nil && st.SecretName != "" && e.secret(st.SecretName) != nil {
		copies[st.SecretName] = e.material(st.SecretName)
	}
	for a, presents := range copies {
		for b, verifies := range copies {
			roots := x509.NewCertPool()
			for _, ca := range verifies.CAs {
				roots.AddCert(ca)
			}
			_, err := presents.Chain[0].Verify(x509.VerifyOptions{Roots: roots, CurrentTime: presents.Chain[0].NotAfter.Add(-time.Minute)})
			Expect(err).NotTo(HaveOccurred(), "%s is not trusted by %s", a, b)
		}
	}
}

// running creates a cluster that runs, with TLS when the change asks for it.
func (e *tlsEnv) running(replicas int32, change ...func(c *v1alpha1.ArcadeDBCluster)) {
	GinkgoHelper()
	e.setSource(e.issue(e.ca, replicas))
	e.create(replicas, change...)
	e.settle()
	e.expectAvailable()
	Expect(e.get().Status.LastCompletedImage).To(Equal(testImage))
	e.events()
	e.writes, e.log, e.templates = nil, nil, e.templates[len(e.templates)-1:]
}

// copies are the Secrets the operator made that still exist.
func (e *tlsEnv) copies() []string {
	GinkgoHelper()
	list := &corev1.SecretList{}
	Expect(k8sClient.List(ctx, list, client.InNamespace(testNamespace))).To(Succeed())
	var names []string
	for _, s := range list.Items {
		if strings.HasPrefix(s.Name, e.name+"-tls-") && s.Name != e.name+"-tls-source" {
			names = append(names, s.Name)
		}
	}
	return names
}

// deletes are the pods the operator restarted.
func (e *tlsEnv) deletes() []string {
	var pods []string
	for _, w := range e.writes {
		if name, ok := strings.CutPrefix(w, "delete Pod "); ok {
			pods = append(pods, name)
		}
	}
	return pods
}

// pauseHalfway lets the running roll replace the first pod of three, which does not come back in time.
func (e *tlsEnv) pauseHalfway() {
	GinkgoHelper()
	const victim = 2
	e.down[victim] = true
	for range 8 {
		e.tick()
	}
	Expect(e.pods()).NotTo(HaveKey(e.pod(victim)), "%v", e.writes)
	e.now = e.now.Add(11 * time.Minute)
	e.tick()
	Expect(e.condition("Upgrading").Reason).To(Equal("Paused"))
	e.down[victim] = false
	e.tick()
	Expect(e.condition("Upgrading").Reason).To(Equal("Paused"))
}

func copyName(e *tlsEnv, data map[string][]byte) string {
	GinkgoHelper()
	m, err := tlsmaterial.FromSecret(data)
	Expect(err).NotTo(HaveOccurred())
	return e.name + "-tls-" + m.Hash()
}

// expiryGauge returns the value of the series of the cluster, nil when there is none.
func (e *tlsEnv) expiryGauge() *float64 {
	GinkgoHelper()
	families, err := metrics.Registry.Gather()
	Expect(err).NotTo(HaveOccurred())
	for _, f := range families {
		if f.GetName() != "arcadedb_operator_certificate_expiry_timestamp_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			if slices.ContainsFunc(m.GetLabel(), func(l *dto.LabelPair) bool { return l.GetName() == "cluster" && l.GetValue() == e.name }) {
				Expect(m.GetLabel()).To(ContainElement(HaveField("Value", HaveValue(Equal(testNamespace)))))
				return new(m.GetGauge().GetValue())
			}
		}
	}
	return nil
}

var _ = Describe("Certificates of a cluster", func() {
	var e *tlsEnv
	BeforeEach(func() { e = newTLSEnv() })

	Context("new", func() {
		It("has no StatefulSet before the Secret is there and good, and starts with everything encrypted", func() {
			e.create(3, e.withTLS)
			for range 3 {
				e.tick()
			}
			Expect(e.sts()).To(BeNil())
			e.expectTLSReady("SecretMissing", e.sourceName())
			Expect(e.get().Status.Phase).To(Equal("Pending"))
			Expect(e.condition("Available").Status).To(Equal(metav1.ConditionFalse))

			data := e.issue(e.ca, 3)
			noCA := maps.Clone(data)
			delete(noCA, caKey)
			e.setSource(noCA)
			e.tick()
			e.expectTLSReady("CertificateInvalid", caKey)
			Expect(e.sts()).To(BeNil())
			Expect(e.copies()).To(BeEmpty())

			e.setSource(data)
			e.writes = nil
			e.tick()
			Expect(e.sts()).NotTo(BeNil())
			https, replication := servesTLS(e.sts().Spec.Template.Spec)
			Expect([]bool{https, replication}).To(Equal([]bool{true, true}))
			Expect(slices.Index(e.writes, "create Secret "+strings.ReplaceAll(copyName(e, data), e.name, "X"))).To(Equal(0), "%v", e.writes)
			Expect(e.writes[1]).To(Equal("status X"))
			e.settle()
			e.expectTLSReady("AsExpected", "")
			Expect(e.templates).To(Equal([]string{copyName(e, data)}))
			st := e.get().Status
			Expect(st.SecurityRoll).To(BeNil())
			Expect(st.TLS.NotAfter.Time).To(BeTemporally("~", e.material(st.TLS.SecretName).Chain[0].NotAfter, time.Second))
			Expect(st.TLS.Source).To(Equal(*e.get().Spec.TLS))
			s := e.secret(st.TLS.SecretName)
			Expect(metav1.IsControlledBy(s, e.get())).To(BeTrue())
			Expect(s.Immutable).To(HaveValue(BeTrue()))
			Expect(len(s.Data["password"])).To(BeNumerically(">=", 32))
		})

		It("goes on after a stop between any two writes", func() {
			e.stopAfterWrite = true
			e.setSource(e.issue(e.ca, 3))
			e.create(3, e.withTLS)
			e.settle()
			e.expectAvailable()
			Expect(e.copies()).To(HaveLen(1))
			Expect(e.templates).To(Equal(e.copies()))
		})

		It("takes the certificate that is there when the StatefulSet is made", func() {
			e.setSource(e.issue(e.ca, 3))
			e.create(3, e.withTLS)
			e.stopAfterWrite = true
			e.while(func() bool { return e.get().Status.TLS == nil }, e.reconcile)
			Expect(e.sts()).To(BeNil())
			first := e.get().Status.TLS.SecretName
			next := e.issue(tlstest.NewCA(GinkgoTB(), "b"), 3)
			e.setSource(next)
			e.settle()
			Expect(e.templates).To(Equal([]string{copyName(e, next)}))
			Expect(e.copies()).NotTo(ContainElement(first))
		})

		It("starts in clear when tls goes before the StatefulSet is made", func() {
			e.setSource(e.issue(e.ca, 3))
			e.create(3, e.withTLS)
			e.stopAfterWrite = true
			e.while(func() bool { return e.get().Status.TLS == nil }, e.reconcile)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			e.settle()
			Expect(e.templates).To(Equal([]string{""}))
			Expect(e.get().Status.TLS).To(BeNil())
			Expect(e.copies()).To(BeEmpty())
			Expect(e.condition("TLSReady").Reason).To(BeEmpty())
		})

		DescribeTable("starts with the members of the spec when their number changes during the wait", func(from, to int32, stop bool) {
			e.create(from, e.withTLS)
			e.tick()
			Expect(e.get().Status.InitialPeers).To(Equal(from))
			e.stopAfterWrite = stop
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = to })
			e.setSource(e.issue(e.ca, max(from, to)))
			e.while(func() bool { return e.sts() == nil }, e.reconcile)
			Expect(e.get().Status.InitialPeers).To(Equal(to), "stored before the StatefulSet")
			e.settle()
			e.expectAvailable()
			sts := e.sts()
			Expect(sts.Spec.Replicas).To(HaveValue(Equal(to)))
			Expect(e.peersIn(sts)).To(Equal(int(to)))

			By("but never after that")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = to + 2 })
			e.setSource(e.issue(e.ca, to+2))
			e.settle()
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(to + 2)))
			Expect(e.get().Status.InitialPeers).To(Equal(to))
			Expect(e.peersIn(e.sts())).To(Equal(int(to)))
		},
			Entry("down to one", int32(5), int32(1), false),
			Entry("down to one, with a stop after every write", int32(5), int32(1), true),
			Entry("up", int32(1), int32(3), false),
			Entry("up, with a stop after every write", int32(1), int32(3), true),
		)

		It("keeps the peers of the volumes when somebody deletes the StatefulSet", func() {
			e.running(3, e.withTLS)
			sts := e.sts()
			Expect(k8sClient.Delete(ctx, sts)).To(Succeed())
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
			e.tick()
			Expect(e.sts()).NotTo(BeNil())
			Expect(e.get().Status.InitialPeers).To(Equal(int32(3)))
			Expect(e.sts().Spec.Template).To(Equal(sts.Spec.Template))
		})

		It("accepts a certificate without client auth only without replication", func() {
			e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.Usages = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth} }))
			e.create(3, e.withTLS)
			e.tick()
			e.expectTLSReady("CertificateInvalid", "client auth")
			Expect(e.sts()).To(BeNil())

			e.edit(e.withHTTPSOnly)
			e.settle()
			e.expectTLSReady("AsExpected", "")
			https, replication := servesTLS(e.sts().Spec.Template.Spec)
			Expect([]bool{https, replication}).To(Equal([]bool{true, false}))
		})

		It("waits for a certificate that is not valid yet, and takes it without an edit", func() {
			e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotBefore = e.now.Add(time.Hour) }))
			e.create(3, e.withTLS)
			e.tick()
			e.expectTLSReady("CertificateInvalid", "not valid before")
			Expect(e.sts()).To(BeNil())
			e.now = e.now.Add(2 * time.Hour)
			e.settle()
			e.expectTLSReady("AsExpected", "")
			e.expectAvailable()
		})

		It("says that the certificate lacks the name of the client Service, and goes on", func() {
			e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.DNSNames = o.DNSNames[3:] }))
			e.create(3, e.withTLS)
			e.settle()
			e.expectTLSReady("AsExpected", "")
			Expect(strings.Count(e.events(), "Warning ServiceNameNotCovered")).To(Equal(1))
			Expect(e.events()).To(ContainSubstring(e.name + ".default.svc"))
		})

		It("does not use a Secret with the name of a copy that belongs to somebody else", func() {
			data := e.issue(e.ca, 3)
			e.setSource(data)
			e.setSecret(copyName(e, data), data)
			e.create(3, e.withTLS)
			e.tick()
			e.expectTLSReady("CertificateInvalid", copyName(e, data)+" exists and does not belong to this cluster")
			Expect(e.sts()).To(BeNil())
		})
	})

	Context("from cert-manager", func() {
		withIssuer := func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.TLS = &v1alpha1.TLSSpec{IssuerRef: &v1alpha1.IssuerRef{Name: "my-ca", Kind: "ClusterIssuer"}}
		}
		names := func() []string {
			list, _, err := unstructured.NestedStringSlice(e.certificate().Object, "spec", "dnsNames")
			Expect(err).NotTo(HaveOccurred())
			return list
		}

		It("owns the Certificate, waits for its Secret, and patches it when the spec changes", func() {
			e.create(3, withIssuer)
			e.tick()
			cert := e.certificate()
			Expect(metav1.IsControlledBy(cert, e.get())).To(BeTrue())
			e.expectTLSReady("CertificatePending", e.name+"-tls-source")
			Expect(e.sts()).To(BeNil())

			By("cert-manager says why, and adds what is its own")
			Expect(unstructured.SetNestedField(cert.Object, "Always", "spec", "privateKey", "rotationPolicy")).To(Succeed())
			Expect(k8sClient.Update(ctx, cert)).To(Succeed())
			Expect(unstructured.SetNestedSlice(cert.Object, []any{
				map[string]any{"type": "Ready", "status": "False", "reason": "DoesNotExist", "message": "Issuer my-ca not found"},
			}, "status", "conditions")).To(Succeed())
			Expect(k8sClient.Status().Update(ctx, cert)).To(Succeed())
			version := e.certificate().GetResourceVersion()
			e.setSecret(e.name+"-tls-source", nil)
			e.tick()
			e.expectTLSReady("CertificatePending", "Issuer my-ca not found")
			Expect(e.certificate().GetResourceVersion()).To(Equal(version), "nothing to patch")

			e.setSecret(e.name+"-tls-source", e.issue(e.ca, 3))
			e.settle()
			e.expectTLSReady("AsExpected", "")

			By("another name")
			Expect(names()).NotTo(ContainElement("db.example.com"))
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS.ExtraDNSNames = []string{"db.example.com"} })
			e.settle()
			Expect(names()).To(ContainElement("db.example.com"))
			policy, _, _ := unstructured.NestedString(e.certificate().Object, "spec", "privateKey", "rotationPolicy")
			Expect(policy).To(Equal("Always"))
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS.ExtraDNSNames = nil })
			e.settle()
			Expect(names()).NotTo(ContainElement("db.example.com"))
		})

		It("says that cert-manager is missing, and looks after everything else", func() {
			e.running(3)
			e.noCertManager = true
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				withIssuer(c)
				c.Spec.Replicas = 5
				c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
			})
			e.settle()
			e.expectTLSReady("CertManagerMissing", "cert-manager")
			e.expectAvailable()
			Expect(e.pods()).To(HaveLen(5))
			Expect(e.sts().Spec.Template.Spec.Containers[0].Resources.Requests).To(HaveKey(corev1.ResourceMemory))
			Expect(e.get().Status.Upgrade).To(BeNil(), "the other change reached every member")

			By("it is installed")
			e.noCertManager = false
			e.tick()
			e.expectTLSReady("CertificatePending", "")
		})

		It("leaves a Certificate of somebody else alone", func() {
			cert := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"secretName": "theirs"}}}
			cert.SetGroupVersionKind(certificateGVK)
			cert.SetName(e.name)
			cert.SetNamespace(testNamespace)
			Expect(k8sClient.Create(ctx, cert)).To(Succeed())
			e.create(3, withIssuer)
			e.tick()
			e.expectTLSReady("CertificateInvalid", "does not belong to this cluster")
			Expect(e.certificate().Object["spec"]).To(Equal(map[string]any{"secretName": "theirs"}))
		})
	})

	Context("encrypted replication on a server older than 27.1.1", func() {
		const needsNewer = "Warning ReplicationTLSNeedsNewerServer"

		It("says so once per change of the spec, with the version and the way out, and changes nothing", func() {
			e.setSource(e.issue(e.ca, 3))
			e.create(3, e.withTLS)
			e.settle()
			e.expectAvailable()
			e.expectTLSReady("AsExpected", "")
			https, replication := servesTLS(e.sts().Spec.Template.Spec)
			Expect([]bool{https, replication}).To(Equal([]bool{true, true}))
			ev := e.events()
			Expect(strings.Count(ev, needsNewer)).To(Equal(1), ev)
			Expect(ev).To(And(ContainSubstring(testVersion), ContainSubstring("27.1.1 or later"), ContainSubstring("tls.replication: false")))
			for range 3 {
				e.tick()
			}
			Expect(strings.Count(e.events(), needsNewer)).To(Equal(1))

			// spec.version names the same image: nothing rolls, and the new generation is said again.
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image, c.Spec.Version = "", testVersion })
			e.settle()
			Expect(strings.Count(e.events(), needsNewer)).To(Equal(2))
		})

		DescribeTable("is silent", func(image string, tls string) {
			e.setSource(e.issue(e.ca, 3))
			e.create(3, func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.Image = image
				switch tls {
				case "all":
					e.withTLS(c)
				case "https":
					e.withHTTPSOnly(c)
				}
			})
			e.settle()
			e.expectAvailable()
			Expect(e.events()).NotTo(ContainSubstring(needsNewer))
		},
			Entry("without encrypted replication", testImage, "https"),
			Entry("without TLS", testImage, ""),
			Entry("on 27.1.1", "arcadedata/arcadedb:27.1.1", "all"),
			Entry("on 27.1.1-SNAPSHOT", "arcadedata/arcadedb:27.1.1-SNAPSHOT", "all"),
			Entry("on a tag that is no version", "registry.example.com/arcadedb:custom", "all"),
			Entry("on an image without a tag", "arcadedata/arcadedb", "all"),
			Entry("on a digest", "arcadedata/arcadedb@sha256:"+strings.Repeat("0", 64), "all"),
		)
	})

	Context("running in clear", func() {
		It("writes the copy, then the status, then the template, and rolls HTTPS only", func() {
			e.running(3)
			e.edit(e.withTLS)
			e.tick()
			Expect(len(e.writes)).To(BeNumerically(">=", 3))
			Expect(e.writes[0]).To(HavePrefix("create Secret X-tls-"))
			Expect(e.writes[1]).To(Equal("status X"))
			Expect(e.writes).To(ContainElement("update StatefulSet X"))
			Expect(slices.Index(e.writes, "update StatefulSet X")).To(BeNumerically(">", 1))
			Expect(e.get().Status.SecurityRoll.Kind).To(Equal("HTTPSOn"))
			e.expectTLSReady("RestartRequired", allowFullRestart)

			e.settle()
			Expect(e.deletes()).To(ConsistOf("X-0", "X-1", "X-2"))
			Expect(e.deletes()[0]).To(Equal("X-2"))
			for _, p := range e.pods() {
				https, replication := servesTLS(p.Spec)
				Expect([]bool{https, replication}).To(Equal([]bool{true, false}))
			}
			e.expectTLSReady("RestartRequired", "replication")
			e.expectAvailable()
			Expect(e.get().Status.SecurityRoll).To(BeNil())
			Expect(e.get().Status.TLS.HTTPS).To(BeTrue())
			Expect(e.get().Status.TLS.Replication).To(BeFalse())

			By("the replication follows by a full restart, once allowed")
			e.writes = nil
			e.annotate(allowFullRestart)
			e.settle()
			e.expectTLSReady("AsExpected", "in use")
			Expect(e.deletes()).To(ConsistOf("X-0", "X-1", "X-2"))
			Expect(e.get().Status.TLS.Replication).To(BeTrue())
			Expect(e.get().Status.TLS.Source).To(Equal(*e.get().Spec.TLS))
		})

		It("goes on after a stop between any two writes", func() {
			e.running(3)
			e.stopAfterWrite = true
			e.edit(e.withHTTPSOnly)
			e.settle()
			e.expectTLSReady("AsExpected", "")
			Expect(e.deletes()).To(HaveLen(3))
			Expect(e.templates).To(Equal([]string{"", e.copies()[0]}))
		})

		It("upgrades the image first when both change in one edit", func() {
			e.running(3)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				e.withHTTPSOnly(c)
				c.Spec.Image = otherImage
			})
			e.while(func() bool { return e.get().Status.LastCompletedImage != otherImage }, func() {
				e.reconcile()
				Expect(mounted(e.sts().Spec.Template.Spec)).To(BeEmpty())
				Expect(e.get().Status.SecurityRoll).To(BeNil())
				e.kube()
			})
			Expect(e.deletes()).To(HaveLen(3))
			e.settle()
			Expect(e.deletes()).To(HaveLen(6))
			e.expectTLSReady("AsExpected", "")
		})

		It("holds back an image that changes during the roll, unless the roll is paused", func() {
			e.running(3)
			e.edit(e.withHTTPSOnly)
			e.tick()
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.Image = otherImage
				c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
			})
			e.tick()
			e.tick()
			Expect(e.condition("Upgrading").Message).To(ContainSubstring(otherImage))
			Expect(e.sts().Spec.Template.Spec.Containers[0].Resources.Requests).To(HaveKey(corev1.ResourceMemory), "everything else follows the spec")
			e.while(func() bool { return e.get().Status.SecurityRoll != nil }, func() {
				Expect(e.sts().Spec.Template.Spec.Containers[0].Image).To(Equal(testImage))
				e.tick()
			})
			Expect(e.get().Status.LastCompletedImage).To(Equal(testImage))
			e.settle()
			Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
			e.expectTLSReady("AsExpected", "")
		})

		It("lets an image through that is to repair a paused roll", func() {
			e.running(3)
			e.edit(e.withHTTPSOnly)
			e.pauseHalfway()
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
			e.tick()
			Expect(e.sts().Spec.Template.Spec.Containers[0].Image).To(Equal(otherImage))
			e.settle()
			Expect(e.get().Status.SecurityRoll).To(BeNil())
			e.expectTLSReady("AsExpected", "")
		})

		It("turns HTTPS off again when tls goes during a pause, with the members that have it still reachable", func() {
			e.running(3)
			e.edit(e.withHTTPSOnly)
			e.pauseHalfway()
			used := e.get().Status.TLS.SecretName
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			e.tick()
			st := e.get().Status
			Expect(st.SecurityRoll.Kind).To(Equal("HTTPSOff"))
			Expect(st.TLS.HTTPS).To(BeFalse())
			Expect(st.TLS.SecretName).To(Equal(used), "a member still serves HTTPS")
			Expect(e.secret(used)).NotTo(BeNil())
			e.settle()
			Expect(e.get().Status.TLS).To(BeNil())
			Expect(e.copies()).To(BeEmpty())
			Expect(e.condition("TLSReady").Reason).To(BeEmpty())
			Expect(e.templates).To(Equal([]string{"", used, ""}))
		})

		It("turns HTTPS off again during a pause also when the source changed meanwhile", func() {
			e.running(3)
			e.edit(e.withHTTPSOnly)
			e.pauseHalfway()
			used := e.get().Status.TLS.SecretName
			e.setSource(e.issue(e.ca, 3))
			e.tick()
			Expect(e.get().Status.SecurityRoll.Kind).To(Equal("HTTPSOn"))
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			e.tick()
			Expect(e.get().Status.SecurityRoll.Kind).To(Equal("HTTPSOff"))
			e.settle()
			Expect(e.get().Status.TLS).To(BeNil())
			Expect(e.templates).To(Equal([]string{"", used, ""}))
			Expect(e.copies()).To(BeEmpty())
		})

		It("turns HTTPS off again during a pause also when members are to go in the same edit", func() {
			e.running(3)
			e.edit(e.withHTTPSOnly)
			e.pauseHalfway()
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.TLS = nil
				c.Spec.Replicas = 2
			})
			e.tick()
			Expect(e.get().Status.SecurityRoll.Kind).To(Equal("HTTPSOff"), "the scale-down itself waits for the paused upgrade")
			e.settle()
			Expect(e.get().Status.TLS).To(BeNil())
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
		})

		DescribeTable("rolls after a scale-down of the same edit", func(from, to int32, first bool) {
			e.running(from)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				e.withHTTPSOnly(c)
				c.Spec.Replicas = to
			})
			e.tick()
			Expect(e.get().Status.SecurityRoll != nil).To(Equal(first))
			if !first {
				e.expectTLSReady("AsExpected", "waits for the scale-down")
				e.while(func() bool { return *e.sts().Spec.Replicas != to }, func() {
					e.tick()
					if e.get().Status.ScaleDown != nil {
						Expect(e.get().Status.SecurityRoll).To(BeNil())
					}
				})
				from = to
			}
			e.settle()
			e.expectTLSReady("AsExpected", "in use")
			Expect(e.deletes()).To(HaveLen(int(from)))
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(from)))
		},
			Entry("that is accepted", int32(4), int32(3), false),
			Entry("but not after one that is refused", int32(3), int32(1), true),
		)

		It("does not replace a paused roll that turns HTTPS on by a renewal", func() {
			e.running(3)
			e.edit(e.withHTTPSOnly)
			e.pauseHalfway()
			used, next := e.get().Status.TLS.SecretName, e.issue(e.ca, 3)
			e.setSource(next)
			for range 3 {
				e.tick()
				Expect(e.get().Status.SecurityRoll.Kind).To(Equal("HTTPSOn"))
				Expect(e.get().Status.TLS.SecretName).To(Equal(used))
			}
			e.expectTLSReady("AsExpected", "waits for the rolling restart for turning HTTPS on")
			e.annotate(resumeUpgrade)
			e.settle()
			Expect(e.templates).To(Equal([]string{"", used, copyName(e, next)}))
			Expect(e.copies()).To(Equal([]string{copyName(e, next)}))
		})

		It("waits on two members for the annotation, with the settings in use", func() {
			e.running(2)
			e.edit(e.withHTTPSOnly)
			e.settle()
			e.expectTLSReady("RestartRequired", allowDisruptive)
			Expect(e.templates).To(Equal([]string{""}))
			Expect(e.deletes()).To(BeEmpty())
			e.annotate(allowDisruptive)
			e.settle()
			e.expectTLSReady("AsExpected", "")
			Expect(e.deletes()).To(ConsistOf("X-0", "X-1"))
			Expect(e.get().Annotations).NotTo(HaveKey(allowDisruptive))
		})

		It("restarts one member once, with everything, without the annotation", func() {
			e.running(1)
			e.edit(e.withTLS)
			e.settle()
			e.expectTLSReady("AsExpected", "in use")
			Expect(e.deletes()).To(Equal([]string{"X-0"}))
			Expect(e.templates).To(Equal([]string{"", e.get().Status.TLS.SecretName}))
		})

		It("makes no request about TLS without it, and keeps the template", func() {
			// One from before TLS and tokens, with the derived token.
			e.create(3)
			c := e.get()
			c.Status.InitialPeers = 3
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
			e.settle()
			e.expectAvailable()
			e.writes = nil
			template := e.sts().Spec.Template
			var reads []string
			e.r.APIReader = interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					reads = append(reads, fmt.Sprintf("%T", obj))
					return cl.Get(ctx, k, obj, opts...)
				},
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					reads = append(reads, fmt.Sprintf("%T", list))
					return cl.List(ctx, list, opts...)
				},
			})
			e.tick()
			Expect(reads).To(Equal([]string{"*v1alpha1.ArcadeDBCluster", "*v1.StatefulSet", "*v1.PodList",
				"*v1alpha1.ArcadeDBBackupScheduleList", "*v1.PodList"}), "as before TLS")
			Expect(e.writes).To(BeEmpty())
			Expect(e.sts().Spec.Template).To(Equal(template))
			c = e.get()
			Expect(c.Status.TLS).To(BeNil())
			Expect(e.condition("TLSReady").Reason).To(BeEmpty())
			Expect(e.expiryGauge()).To(BeNil())
		})
	})

	Context("running with TLS", func() {
		It("renews with one roll, and deletes the old copy when no pod refers to it", func() {
			e.running(3, e.withTLS)
			old := e.get().Status.TLS.SecretName
			next := e.issue(e.ca, 3)
			e.setSource(next)
			e.tick()
			Expect(e.get().Status.SecurityRoll.Kind).To(Equal("Renewal"))
			Expect(e.get().Status.RetiredSecrets).To(Equal([]string{old}))
			e.while(func() bool { return e.get().Status.SecurityRoll != nil }, func() {
				for _, p := range e.pods() {
					if mounted(p.Spec) == old {
						Expect(e.secret(old)).NotTo(BeNil())
					}
				}
				e.tick()
			})
			e.settle()
			Expect(e.deletes()).To(HaveLen(3))
			Expect(e.templates).To(Equal([]string{old, copyName(e, next)}))
			Expect(e.copies()).To(Equal([]string{copyName(e, next)}))
			Expect(e.get().Status.RetiredSecrets).To(BeEmpty())
			e.expectTLSReady("AsExpected", "")
			e.expectAvailable()
		})

		// expectTwoRolls checks the CAs in each template, as in TestNext.
		expectTwoRolls := func(first string, b *tlstest.CA, next map[string][]byte) {
			GinkgoHelper()
			Expect(e.templates).To(HaveLen(3))
			Expect(e.templates[0]).To(Equal(first))
			Expect(e.deletes()).To(HaveLen(6))
			last := e.material(e.templates[2])
			Expect(last.Chain[0].Raw).To(Equal(e.materialOf(next).Chain[0].Raw))
			Expect(last.CAs).To(HaveLen(2), "the old CA stays until the next renewal")
			Expect(e.copies()).To(Equal([]string{e.templates[2]}))
			e.expectTLSReady("AsExpected", "")

			By("which drops it")
			e.writes = nil
			renewed := e.issue(b, 3)
			e.setSource(renewed)
			e.settle()
			Expect(e.deletes()).To(HaveLen(3))
			Expect(e.material(e.get().Status.TLS.SecretName).CAs).To(HaveLen(1))
			Expect(e.copies()).To(Equal([]string{copyName(e, renewed)}))
		}

		DescribeTable("moves to a new CA with two rolls", func(stop bool) {
			e.running(3, e.withTLS)
			first := e.get().Status.TLS.SecretName
			leaf := e.material(first).Chain[0].Raw
			b := tlstest.NewCA(GinkgoTB(), "b")
			next := e.issue(b, 3)
			e.stopAfterWrite = stop
			e.setSource(next)
			seen := false
			for range 400 {
				before := len(e.writes)
				e.tick()
				if st := e.get().Status; len(e.templates) == 2 && !seen {
					seen = true
					m := e.material(st.TLS.SecretName)
					Expect(m.Chain[0].Raw).To(Equal(leaf), "the certificate stays in the first roll")
					Expect(m.CAs).To(HaveLen(2))
					Expect(st.SecurityRoll.Kind).To(Equal("NewCA"))
				}
				if len(e.writes) == before {
					break
				}
			}
			Expect(seen).To(BeTrue())
			e.settle()
			expectTwoRolls(first, b, next)
		},
			Entry("in one go", false),
			Entry("with a stop of the operator between any two writes", true),
		)

		It("does not go on to the second roll of a new CA while the first one is paused", func() {
			e.running(3, e.withTLS)
			first := e.get().Status.TLS.SecretName
			b := tlstest.NewCA(GinkgoTB(), "b")
			next := e.issue(b, 3)
			e.setSource(next)
			e.pauseHalfway()
			Expect(e.templates).To(HaveLen(2))
			for range 5 {
				e.tick()
			}
			Expect(e.templates).To(HaveLen(2))
			Expect(e.condition("Upgrading").Reason).To(Equal("Paused"))
			// Often enough for every order in which the copies can be looked at.
			for range 200 {
				s := &securityState{source: e.materialOf(next), known: map[string]*tlsmaterial.Material{},
					copies: map[string]*tlsmaterial.Material{first: e.materialOf(e.secret(first).Data), e.templates[1]: e.materialOf(e.secret(e.templates[1]).Data)}}
				Expect(s.findNext(e.get(), e.now)).To(BeEmpty(), "no copy works with both")
			}
			e.writes = append([]string{}, slices.DeleteFunc(e.writes, func(w string) bool { return w != "delete Pod X-2" })...)
			e.annotate(resumeUpgrade)
			e.settle()
			expectTwoRolls(first, b, next)
		})

		It("finishes a roll before the next one when the source changes again", func() {
			e.running(3, e.withTLS)
			second, third := e.issue(e.ca, 3), e.issue(e.ca, 3)
			e.setSource(second)
			e.while(func() bool { return len(e.deletes()) == 0 }, e.tick)
			e.setSource(third)
			e.while(func() bool { return len(e.deletes()) < 3 }, func() {
				Expect(e.get().Status.TLS.SecretName).To(Equal(copyName(e, second)))
				e.tick()
			})
			e.settle()
			Expect(e.deletes()).To(HaveLen(6))
			Expect(e.templates[1:]).To(Equal([]string{copyName(e, second), copyName(e, third)}))
			Expect(e.copies()).To(Equal([]string{copyName(e, third)}))
		})

		It("replaces a paused renewal by a newer one", func() {
			e.running(3, e.withTLS)
			second, third := e.issue(e.ca, 3), e.issue(e.ca, 3)
			e.setSource(second)
			e.pauseHalfway()
			e.setSource(third)
			e.tick()
			Expect(e.get().Status.TLS.SecretName).To(Equal(copyName(e, third)))
			e.settle()
			e.expectTLSReady("AsExpected", "")
			Expect(e.copies()).To(Equal([]string{copyName(e, third)}))
		})

		It("restarts nothing for bad material, nor between two edits of one renewal", func() {
			e.running(3, e.withTLS)
			template := e.sts().Spec.Template
			good, next := e.secret(e.sourceName()).Data, e.issue(e.ca, 3)
			glued := slices.Concat(bytes.TrimSpace(tlstest.NewCA(GinkgoTB(), "b").PEM()), e.ca.PEM())
			for _, bad := range []struct {
				data    map[string][]byte
				message string
			}{
				{map[string][]byte{certKey: next[certKey], privateKey: good[privateKey], caKey: good[caKey]}, "does not match"},
				{map[string][]byte{certKey: []byte("x"), privateKey: good[privateKey], caKey: good[caKey]}, certKey},
				{map[string][]byte{certKey: next[certKey], privateKey: next[privateKey], caKey: glued}, "PEM block 2 in ca.crt"},
				{e.issue(e.ca, 2), e.pod(2)},
				{e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = e.now.Add(-time.Minute) }), "expired"},
				{nil, ""},
			} {
				e.setSource(bad.data)
				e.settle()
				e.expectTLSReady("CertificateInvalid", bad.message)
				e.expectAvailable()
				Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
				Expect(e.sts().Spec.Template).To(Equal(template))
			}
			Expect(k8sClient.Delete(ctx, e.secret(e.sourceName()))).To(Succeed())
			e.settle()
			e.expectTLSReady("SecretMissing", e.sourceName())
			Expect(e.deletes()).To(BeEmpty())
			Expect(e.sts().Spec.Template).To(Equal(template))
			Expect(strings.Count(e.events(), "Warning SecretMissing")).To(Equal(1))

			By("the second edit")
			e.setSource(next)
			e.settle()
			e.expectTLSReady("AsExpected", "")
			Expect(e.templates[1:]).To(Equal([]string{copyName(e, next)}))
		})

		It("keeps a key out of everything it says", func() {
			e.running(3, e.withTLS)
			next := e.issue(e.ca, 3)
			e.setSource(map[string][]byte{certKey: next[privateKey], privateKey: next[certKey], caKey: next[privateKey]})
			e.settle()
			e.setSource(next)
			e.settle()
			raw, err := json.Marshal(e.get())
			Expect(err).NotTo(HaveOccurred())
			said := string(raw) + e.events()
			password := string(e.secret(e.get().Status.TLS.SecretName).Data["password"])
			key := strings.Split(string(next[privateKey]), "\n")[1]
			for _, secret := range []string{"PRIVATE KEY", password, key} {
				Expect(said).NotTo(ContainSubstring(secret))
			}
		})

		It("keeps the whole template behind a closed pre-upgrade gate, a renewal included", func() {
			e.running(3, e.withTLS, func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.Backup = &v1alpha1.BackupDefaults{Destination: v1alpha1.S3Destination{Bucket: "b", CredentialsSecretRef: "s3"}}
				c.Spec.UpgradePolicy.PreUpgradeBackup = true
			})
			template := e.sts().Spec.Template
			next := e.issue(e.ca, 3)
			e.setSource(next)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
			e.settle()
			Expect(e.condition("Upgrading").Reason).To(Equal("WaitingForBackup"))
			Expect(e.sts().Spec.Template).To(Equal(template))
			Expect(e.get().Status.SecurityRoll).To(BeNil())
			Expect(e.copies()).To(HaveLen(1))

			By("the image goes first when the gate opens")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PreUpgradeBackup = false })
			e.settle()
			Expect(e.deletes()).To(HaveLen(6))
			Expect(e.templates[1:]).To(Equal([]string{copyName(e, next)}))
		})

		DescribeTable("plans nothing while something else is at work", func(busy func(s *v1alpha1.ArcadeDBClusterStatus)) {
			e.running(3, e.withTLS)
			e.setSource(e.issue(e.ca, 3))
			// Held in memory: a whole reconcile would end what is not there.
			c, live := e.get(), e.sts()
			before := c.Status.TLS.DeepCopy()
			busy(&c.Status)
			out, err := e.r.reconcileSecurity(ctx, c, live, upgradeGate{})
			Expect(err).NotTo(HaveOccurred())
			Expect(out.ready).To(BeTrue())
			Expect(c.Status.TLS).To(Equal(before))
			Expect(c.Status.SecurityRoll).To(BeNil())
			Expect(e.writes).To(BeEmpty())
		},
			Entry("a scale-down", func(s *v1alpha1.ArcadeDBClusterStatus) { s.ScaleDown = &v1alpha1.ScaleDownState{} }),
			Entry("a full restart", func(s *v1alpha1.ArcadeDBClusterStatus) { s.FullRestart = &v1alpha1.FullRestartState{Step: "Stopping"} }),
			Entry("a backup", func(s *v1alpha1.ArcadeDBClusterStatus) {
				s.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: "b", UID: "u"}
			}),
			Entry("an upgrade", func(s *v1alpha1.ArcadeDBClusterStatus) { s.Upgrade = &v1alpha1.UpgradeState{TargetRevision: "r"} }),
			Entry("an image not seen on every member", func(s *v1alpha1.ArcadeDBClusterStatus) { s.LastCompletedImage = otherImage }),
		)

		It("renews two members without the annotation, but not together with another change that waits for it", func() {
			e.running(2, e.withTLS)
			first := e.get().Status.TLS.SecretName
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.Resources.Requests = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
			})
			next := e.issue(e.ca, 2)
			e.setSource(next)
			e.settle()
			Expect(e.condition("Upgrading").Reason).To(Equal("NeedsThreeMembers"))
			Expect(e.deletes()).To(BeEmpty())
			Expect(e.get().Status.TLS.SecretName).To(Equal(first))
			e.expectTLSReady("AsExpected", "another change of the pod template")

			By("the change is taken back")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Resources = corev1.ResourceRequirements{} })
			e.settle()
			Expect(e.deletes()).To(HaveLen(2))
			Expect(e.get().Status.TLS.SecretName).To(Equal(copyName(e, next)))
		})

		It("keeps TLS when tls goes while the replication is encrypted, and renews from the source it had", func() {
			e.running(3, e.withTLS)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			e.settle()
			e.expectTLSReady("RestartRequired", allowFullRestart)
			Expect(e.deletes()).To(BeEmpty())
			next := e.issue(e.ca, 3)
			e.setSource(next)
			e.settle()
			e.expectTLSReady("RestartRequired", "")
			Expect(e.deletes()).To(HaveLen(3))
			Expect(e.get().Status.TLS.SecretName).To(Equal(copyName(e, next)))
			https, replication := servesTLS(e.sts().Spec.Template.Spec)
			Expect([]bool{https, replication}).To(Equal([]bool{true, true}))
		})

		It("remembers the source of the certificate in use when a full restart keeps it without the source of the spec", func() {
			e.running(3, e.withTLS)
			used := e.get().Status.TLS.SecretName
			e.setSecret(e.name+"-token", map[string][]byte{tokenKey: []byte(userTokenA)})
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.TLS.SecretName = e.name + "-missing"
				c.Spec.HA.ClusterToken = &v1alpha1.ClusterTokenSpec{SecretName: e.name + "-token"}
				c.Annotations = map[string]string{allowFullRestart: annotationOn}
			})
			e.settle()
			Expect(e.deletes()).To(HaveLen(3), "the full restart for the token")
			Expect(e.get().Status.FullRestart).To(BeNil())
			e.expectTLSReady("SecretMissing", e.name+"-missing")
			Expect(e.get().Status.TLS.SecretName).To(Equal(used))
			Expect(e.get().Status.TLS.Source.SecretName).To(Equal(e.sourceName()))

			By("tls goes while the replication is encrypted: the renewal reads the source the certificate came from")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			next := e.issue(e.ca, 3)
			e.setSource(next)
			e.settle()
			e.expectTLSReady("RestartRequired", allowFullRestart)
			Expect(e.condition("TLSReady").Message).NotTo(ContainSubstring("cannot be renewed"))
			Expect(e.get().Status.TLS.SecretName).To(Equal(copyName(e, next)))
		})

		It("remembers the last source, and turns HTTPS off without one", func() {
			e.running(3, e.withHTTPSOnly)
			data := e.secret(e.sourceName()).Data
			e.setSecret(e.name+"-src2", data)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS.SecretName = e.name + "-src2" })
			e.settle()
			Expect(e.get().Status.TLS.Source.SecretName).To(Equal(e.name + "-src2"))
			Expect(e.deletes()).To(BeEmpty(), "the same certificate")

			Expect(k8sClient.Delete(ctx, e.secret(e.name+"-src2"))).To(Succeed())
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			e.stopAfterWrite = true
			e.while(func() bool { return e.get().Status.TLS != nil }, func() {
				e.tick()
				if st := e.get().Status.TLS; st != nil {
					Expect(e.secret(st.SecretName)).NotTo(BeNil(), "deleted before the status let go of it")
				}
			})
			e.settle()
			Expect(e.copies()).To(BeEmpty())
			Expect(e.deletes()).To(HaveLen(3))
		})

		It("does not add a member the certificate does not cover", func() {
			e.running(3, e.withTLS)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
			e.settle()
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(3))))
			prog := e.condition("Progressing")
			Expect(prog.Status).To(Equal(metav1.ConditionFalse))
			Expect(prog.Reason).To(Equal("CertificateNameMissing"))
			Expect(prog.Message).To(ContainSubstring(e.pod(3) + "." + e.name + "-headless.default.svc"))
			e.expectTLSReady("AsExpected", "")

			e.setSource(e.issue(e.ca, 5))
			e.settle()
			Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(5))))
			Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))

			By("a scale-up that is taken back leaves no trace")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 7 })
			e.settle()
			Expect(e.condition("Progressing").Reason).To(Equal("CertificateNameMissing"))
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
			e.settle()
			Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
		})

		It("warns before the certificate expires, until the renewal has reached every member", func() {
			e.running(3, e.withTLS)
			expiry := e.get().Status.TLS.NotAfter.Time
			Expect(e.expiryGauge()).To(HaveValue(Equal(float64(expiry.Unix()))))
			e.now = expiry.Add(-15 * 24 * time.Hour)
			e.settle()
			Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
			e.now = expiry.Add(-13 * 24 * time.Hour)
			e.settle()
			deg := e.condition("Degraded")
			Expect(deg.Status).To(Equal(metav1.ConditionTrue))
			Expect(deg.Reason).To(Equal("CertificateExpiring"))
			Expect(deg.Message).To(ContainSubstring(expiry.UTC().Format(time.RFC3339)))
			Expect(strings.Count(e.events(), "Warning CertificateExpiring")).To(Equal(1))
			e.expectAvailable()

			By("also while the renewal is paused")
			next := e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) })
			e.setSource(next)
			e.pauseHalfway()
			Expect(e.condition("Degraded").Reason).To(Equal("CertificateExpiring"))
			Expect(e.condition("Degraded").Message).To(ContainSubstring("upgrade paused"))
			Expect(e.expiryGauge()).To(HaveValue(Equal(float64(expiry.Unix()))), "members still have the old one")
			e.annotate(resumeUpgrade)
			e.while(func() bool { return len(e.deletes()) < 3 }, func() {
				e.tick()
				if len(e.deletes()) < 3 {
					Expect(e.condition("Degraded").Reason).To(Equal("CertificateExpiring"))
				}
			})
			e.settle()
			Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
			Expect(e.expiryGauge()).To(HaveValue(BeNumerically(">", float64(expiry.Unix()))))

			By("the series goes with the cluster")
			Expect(k8sClient.Delete(ctx, e.get())).To(Succeed())
			e.reconcile()
			Expect(e.expiryGauge()).To(BeNil())
		})

		It("asks for a full restart once the certificate in use has expired", func() {
			e.running(3, e.withTLS)
			expiry := e.get().Status.TLS.NotAfter.Time
			e.now = expiry.Add(time.Hour)
			e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) }))
			e.settle()
			e.expectTLSReady("RestartRequired", "expired")
			Expect(e.condition("Degraded").Message).To(ContainSubstring("expired"))
			Expect(e.deletes()).To(BeEmpty())
		})

		// nearExpiry is a cluster whose certificate expires at the returned time, half an hour from now, with a renewal in the source.
		nearExpiry := func(change ...func(c *v1alpha1.ArcadeDBCluster)) time.Time {
			GinkgoHelper()
			e.running(3, append(change, e.withTLS)...)
			expiry := e.get().Status.TLS.NotAfter.Time
			e.now = expiry.Add(-30 * time.Minute)
			e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) }))
			return expiry
		}
		noPause := func(c *v1alpha1.ArcadeDBCluster) { c.Spec.UpgradePolicy.PauseOnFailure = new(false) }

		It("offers the full restart when the old certificate expires during a paused renewal, until no member has it", func() {
			expiry := nearExpiry()
			e.pauseHalfway()
			e.expectTLSReady("AsExpected", "under way")

			e.now = expiry.Add(time.Minute)
			e.tick()
			e.expectTLSReady("RestartRequired", "expired")
			e.expectTLSReady("RestartRequired", allowFullRestart)
			Expect(e.condition("Upgrading").Reason).To(Equal("Paused"))

			By("a roll that goes on after all is not interrupted")
			e.annotate(resumeUpgrade)
			e.tick()
			e.while(func() bool { return e.get().Status.SecurityRoll != nil }, func() {
				e.tick()
				e.expectTLSReady("AsExpected", "")
			})
			e.settle()
			e.expectTLSReady("AsExpected", "in use")
			Expect(e.deletes()).To(HaveLen(3))
		})

		It("does not offer the full restart while the renewal makes progress", func() {
			expiry := nearExpiry()
			e.while(func() bool { return len(e.deletes()) == 0 }, e.tick)
			e.now = expiry.Add(time.Minute)
			e.while(func() bool { return e.get().Status.SecurityRoll != nil }, func() {
				e.tick()
				e.expectTLSReady("AsExpected", "")
			})
			Expect(e.deletes()).To(HaveLen(3))
		})

		It("offers the full restart when the old certificate expires after a step that timed out", func() {
			expiry := nearExpiry(noPause)
			e.down[2] = true
			e.while(func() bool { return len(e.deletes()) == 0 }, e.tick)
			e.now = e.now.Add(11 * time.Minute)
			e.while(func() bool { return len(e.get().Status.Upgrade.TimedOut) == 0 }, e.tick)
			e.expectTLSReady("AsExpected", "under way")
			e.now = expiry.Add(time.Minute)
			e.tick()
			e.expectTLSReady("RestartRequired", allowFullRestart)
		})

		It("offers the full restart when the members with the expired certificate keep the renewal from going on", func() {
			expiry := nearExpiry(noPause)
			e.now = expiry.Add(-time.Minute)
			e.tick()
			Expect(e.get().Status.SecurityRoll).NotTo(BeNil())
			Expect(e.deletes()).To(BeEmpty())
			e.now = expiry.Add(time.Minute)
			e.fake.Lock()
			for i := range 3 {
				e.fake.Errors[e.pod(i)] = errors.New("certificate has expired")
			}
			e.fake.Unlock()
			e.tick()
			e.tick()
			Expect(e.condition("Available").Status).NotTo(Equal(metav1.ConditionTrue))
			e.expectTLSReady("AsExpected", "")
			e.now = e.now.Add(11 * time.Minute)
			for range 3 {
				e.tick()
				e.expectTLSReady("RestartRequired", allowFullRestart)
			}
			Expect(e.get().Status.Upgrade.TimedOut).To(BeEmpty(), "nothing else tells that the roll is stuck")
		})

		It("offers the full restart for HTTPS off with an expired certificate, also without a source", func() {
			e.running(3, e.withHTTPSOnly)
			e.now = e.get().Status.TLS.NotAfter.Add(time.Hour)
			Expect(k8sClient.Delete(ctx, e.secret(e.sourceName()))).To(Succeed())
			e.settle()
			e.expectTLSReady("SecretMissing", "")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			e.settle()
			e.expectTLSReady("RestartRequired", allowFullRestart)
			Expect(e.deletes()).To(BeEmpty())
		})

		It("turns HTTPS off with one roll when the source has a new CA", func() {
			e.running(3, e.withHTTPSOnly)
			used := e.get().Status.TLS.SecretName
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
			e.setSource(e.issue(tlstest.NewCA(GinkgoTB(), "b"), 3))
			e.settle()
			Expect(e.templates).To(Equal([]string{used, ""}))
			Expect(e.deletes()).To(HaveLen(3))
			Expect(e.get().Status.TLS).To(BeNil())
		})

		It("says how to get back a copy that trusts two CAs", func() {
			e.running(3, e.withTLS)
			b := tlstest.NewCA(GinkgoTB(), "b")
			next := e.issue(b, 3)
			e.setSource(next)
			e.settle()
			used := e.get().Status.TLS.SecretName
			Expect(k8sClient.Delete(ctx, e.secret(used))).To(Succeed())
			e.lost = used
			e.settle()
			deg := e.condition("Degraded")
			Expect(deg.Reason).To(Equal("CertificateCopyUnusable"))
			Expect(deg.Message).NotTo(ContainSubstring("does not hold that certificate"))
			Expect(deg.Message).To(And(ContainSubstring(used), ContainSubstring("both CAs"), ContainSubstring("backup")))

			By("and that works")
			next[caKey] = tlstest.Bundle(b, e.ca)
			e.setSource(next)
			e.settle()
			Expect(e.secret(used)).NotTo(BeNil())
			Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
			e.expectAvailable()
		})

		It("writes the copy in use again when somebody deleted it", func() {
			e.running(3, e.withTLS)
			used := e.get().Status.TLS.SecretName
			Expect(k8sClient.Delete(ctx, e.secret(used))).To(Succeed())
			e.settle()
			Expect(e.writes).To(Equal([]string{"create Secret " + strings.ReplaceAll(used, e.name, "X")}))
			Expect(metav1.IsControlledBy(e.secret(used), e.get())).To(BeTrue())
			e.expectAvailable()
		})

		It("is Degraded, without an error, when the copy in use is gone or of somebody else and cannot be written again", func() {
			e.running(3, e.withTLS)
			used := e.get().Status.TLS.SecretName
			Expect(k8sClient.Delete(ctx, e.secret(used))).To(Succeed())
			e.lost = used
			e.setSource(e.issue(e.ca, 3))
			e.settle()
			deg := e.condition("Degraded")
			Expect(deg.Status).To(Equal(metav1.ConditionTrue))
			Expect(deg.Reason).To(Equal("CertificateCopyUnusable"))
			Expect(deg.Message).To(ContainSubstring(used))
			Expect(e.condition("Available").Status).To(Equal(metav1.ConditionUnknown))
			Expect(e.deletes()).To(BeEmpty())

			e.setSecret(used, e.issue(e.ca, 3))
			e.settle()
			Expect(e.condition("Degraded").Message).To(ContainSubstring("does not belong to this cluster"))
		})
	})
})

// peersIn counts the peers the template starts a new member with.
func (e *tlsEnv) peersIn(sts *appsv1.StatefulSet) int {
	GinkgoHelper()
	for _, arg := range sts.Spec.Template.Spec.Containers[0].Command {
		if list, ok := strings.CutPrefix(arg, "-Darcadedb.ha.serverList="); ok {
			return len(strings.Split(list, ","))
		}
	}
	Fail("no server list")
	return 0
}

func (e *tlsEnv) materialOf(data map[string][]byte) *tlsmaterial.Material {
	GinkgoHelper()
	m, err := tlsmaterial.FromSecret(data)
	Expect(err).NotTo(HaveOccurred())
	return m
}
