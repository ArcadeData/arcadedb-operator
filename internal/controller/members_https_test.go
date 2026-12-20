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
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

// testEndpoint is the name of the pod, which the fake knows its members by.
func testEndpoint(c *v1alpha1.ArcadeDBCluster, ordinal int32, _ bool) string {
	return podName(c, ordinal)
}

// statusLog records the endpoints that are asked for their status.
type statusLog struct {
	*arcade.Fake
	asked []string
}

func (s *statusLog) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	s.Lock()
	s.asked = append(s.asked, endpoint)
	s.Unlock()
	return s.Fake.Status(ctx, endpoint)
}

func (s *statusLog) urls() []string {
	s.Lock()
	defer s.Unlock()
	return slices.Clone(s.asked)
}

var _ = Describe("Members with HTTPS", func() {
	const storePassword = "store-password"
	var (
		name  string
		fake  *arcade.Fake
		asked *statusLog
		given [][]byte
		cr    *ArcadeDBClusterReconciler
		br    *ArcadeDBBackupReconciler
		ca    []byte
		key   []byte
	)
	bg := context.Background()
	nsName := func(n string) types.NamespacedName { return types.NamespacedName{Namespace: testNamespace, Name: n} }
	url := func(i int32, https bool) string {
		c := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace}}
		return resources.PodEndpoint(c, i, https)
	}

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("https-%d", seq)
		fake = arcade.NewFake()
		asked = &statusLog{Fake: fake}
		given = nil
		authority := tlstest.NewCA(GinkgoTB(), "ca")
		ca, key = authority.PEM(), authority.Issue(tlstest.Options{}).KeyPEM
		now := func() time.Time { return time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC) }
		rec := record.NewFakeRecorder(1000)
		// The cached client must not be asked for the copy.
		uncachedOnly := interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if strings.Contains(k.Name, "-tls-") {
					return errors.New("the copy was read through the cached client")
				}
				return cl.Get(ctx, k, obj, opts...)
			},
		})
		cr = &ArcadeDBClusterReconciler{
			Client: uncachedOnly, APIReader: k8sClient, Scheme: k8sClient.Scheme(), Recorder: rec, Endpoint: resources.PodEndpoint, Now: now,
			Arcade: func(_, _ string, caPEM []byte) (arcade.ArcadeClient, error) {
				given = append(given, caPEM)
				return asked, nil
			},
		}
		br = &ArcadeDBBackupReconciler{RunReconciler{
			Client: uncachedOnly, APIReader: k8sClient, Recorder: rec, Endpoint: resources.PodEndpoint, Now: now, WorkerImage: testWorker,
			Arcade: func(_, _ string, caPEM []byte) (arcade.BackupClient, error) {
				given = append(given, caPEM)
				return fake, nil
			},
		}}
	})

	getCluster := func() *v1alpha1.ArcadeDBCluster {
		GinkgoHelper()
		c := &v1alpha1.ArcadeDBCluster{}
		Expect(k8sClient.Get(bg, nsName(name), c)).To(Succeed())
		return c
	}
	reconcileCluster := func() error {
		_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		return err
	}
	// start creates a cluster with a pod for every entry of https, which says if it serves HTTPS. The first one leads.
	start := func(replicas int32, https ...bool) {
		GinkgoHelper()
		Expect(k8sClient.Create(bg, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-root", Namespace: testNamespace},
			StringData: map[string]string{resources.RootPasswordKey: testPassword},
		})).To(Succeed())
		c := &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBClusterSpec{Version: testVersion, Replicas: replicas, CredentialsSecret: name + "-root",
				Backup: &v1alpha1.BackupDefaults{Destination: v1alpha1.S3Destination{Bucket: "b", CredentialsSecretRef: "s3"}}},
		}
		Expect(k8sClient.Create(bg, c)).To(Succeed())
		for i, on := range https {
			ports := []corev1.ContainerPort{{Name: "http", ContainerPort: resources.HTTPPort}}
			if on {
				ports = append(ports, corev1.ContainerPort{Name: "https", ContainerPort: resources.HTTPSPort})
			}
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: podName(c, int32(i)), Namespace: testNamespace, Labels: resources.Labels(c)},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: resources.ContainerName, Image: testImage, Ports: ports}}},
			}
			Expect(k8sClient.Create(bg, p)).To(Succeed())
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
			Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
			member := url(int32(i), on)
			fake.Members[member] = &arcade.Member{PeerID: p.Name, IsLeader: i == 0, LeaderID: name + "-0", Capabilities: []string{"cap"}}
			fake.Versions[member] = backupVersion
			fake.Databases[member] = []string{"db"}
		}
	}
	// useCopy puts a copy with the given data in the status, as the members run on it.
	useCopy := func(data map[string][]byte) {
		GinkgoHelper()
		if data != nil {
			Expect(k8sClient.Create(bg, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name + "-tls-1", Namespace: testNamespace}, Data: data})).To(Succeed())
		}
		c := getCluster()
		c.Status.InitialPeers = c.Spec.Replicas
		c.Status.TLS = &v1alpha1.TLSStatus{SecretName: name + "-tls-1", HTTPS: true}
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
	}
	copyData := func() map[string][]byte {
		return map[string][]byte{"ca.crt": ca, "tls.key": key, "password": []byte(storePassword)}
	}

	It("asks every member the way its pod serves, in one cluster", func() {
		start(3, true, false, true)
		useCopy(copyData())
		Expect(reconcileCluster()).To(Succeed())

		Expect(asked.urls()).To(ConsistOf(url(0, true), url(1, false), url(2, true)))
		Expect(url(0, true)).To(Equal("https://" + name + "-0." + name + "-headless.default.svc:2490"))
		Expect(url(1, false)).To(Equal("http://" + name + "-1." + name + "-headless.default.svc:2480"))
		Expect(given).To(Equal([][]byte{ca}))
		c := getCluster()
		Expect(available(c)).To(BeTrue())
		for i, https := range []bool{true, false, true} {
			Expect(c.Status.Members[i].HTTPS).To(Equal(https), c.Status.Members[i].Pod)
			Expect(memberEndpoint(resources.PodEndpoint, c, int32(i))).To(Equal(url(int32(i), https)))
		}
	})

	It("asks a member without TLS over plain HTTP, without a bundle", func() {
		start(1, false)
		Expect(reconcileCluster()).To(Succeed())
		Expect(asked.urls()).To(Equal([]string{url(0, false)}))
		Expect(given).To(Equal([][]byte{nil}))
		Expect(getCluster().Status.Members[0].HTTPS).To(BeFalse())
	})

	It("sends no plain request after a TLS error", func() {
		start(1, true)
		useCopy(copyData())
		fake.Errors[url(0, true)] = x509.UnknownAuthorityError{}
		for range 3 {
			Expect(reconcileCluster()).To(Succeed())
		}
		Expect(asked.urls()).To(HaveLen(3))
		Expect(asked.urls()).To(HaveEach(url(0, true)))
		Expect(available(getCluster())).To(BeFalse())
	})

	It("fails without the bundle of the copy in use, and asks nobody", func() {
		start(1, true)
		useCopy(nil)
		Expect(reconcileCluster()).To(MatchError(ContainSubstring(name + "-tls-1")))

		s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name + "-tls-1", Namespace: testNamespace}, Data: map[string][]byte{"tls.key": key}}
		Expect(k8sClient.Create(bg, s)).To(Succeed())
		err := reconcileCluster()
		Expect(err).To(MatchError(ContainSubstring("ca.crt")))
		Expect(err.Error()).NotTo(ContainSubstring(string(key)))
		Expect(asked.urls()).To(BeEmpty())
	})

	runBackup := func() (raw string, cfg worker.Config) {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-b", Namespace: testNamespace},
			Spec:       v1alpha1.ArcadeDBBackupSpec{ClusterRef: name},
		}
		Expect(k8sClient.Create(bg, b)).To(Succeed())
		_, err := br.Reconcile(bg, reconcile.Request{NamespacedName: nsName(b.Name)})
		Expect(err).NotTo(HaveOccurred())
		jobs := &batchv1.JobList{}
		Expect(k8sClient.List(bg, jobs, client.InNamespace(testNamespace), client.MatchingLabels{resources.RunUIDLabel: string(b.UID)})).To(Succeed())
		Expect(jobs.Items).To(HaveLen(1))
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(bg, client.ObjectKeyFromObject(&jobs.Items[0]), cm)).To(Succeed())
		raw = cm.Data["config.json"]
		Expect(json.Unmarshal([]byte(raw), &cfg)).To(Succeed())
		return raw, cfg
	}

	It("gives the worker the URL of every member by its state, and the bundle only", func() {
		start(4, true, false, true) // the pod of the last one is missing
		useCopy(copyData())
		Expect(reconcileCluster()).To(Succeed())
		c := getCluster()
		c.Spec.Replicas = 5 // a scale-up that is about to add one more
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		given = nil

		raw, cfg := runBackup()
		Expect(cfg.Members).To(Equal(map[string]string{
			name + "-0": url(0, true), name + "-1": url(1, false), name + "-2": url(2, true),
			name + "-3": url(3, true), name + "-4": url(4, true),
		}), "a pod that starts later has the settings in use")
		Expect(cfg.CA).To(Equal(string(ca)))
		Expect(given).To(Equal([][]byte{ca}))
		Expect(raw).NotTo(ContainSubstring("PRIVATE KEY"))
		Expect(raw).NotTo(ContainSubstring(storePassword))
	})

	It("gives the worker of a cluster without TLS the configuration of before", func() {
		start(1, false)
		Expect(reconcileCluster()).To(Succeed())
		raw, cfg := runBackup()
		Expect(cfg.Members).To(Equal(map[string]string{name + "-0": url(0, false)}))
		Expect(raw).NotTo(ContainSubstring(`"ca"`))
	})
})
