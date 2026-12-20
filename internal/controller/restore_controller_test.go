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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

const (
	restoreVersion = "26.12.1"
	sourcePath     = "old/ns/lost/nightly-12345678"
	oddName        = "a b+%é"
	missing        = "missing"
	orders         = "orders"
	testDigest     = "0123456789abcdef"
)

// numbered returns the names db<from> to db<to-1>.
func numbered(from, to int) []string {
	out := make([]string, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, fmt.Sprintf("db%02d", i))
	}
	return out
}

var _ = Describe("ArcadeDBRestore", func() {
	var (
		name  string
		fake  *arcade.Fake
		rec   *record.FakeRecorder
		runs  RunReconciler
		rr    *ArcadeDBRestoreReconciler
		br    *ArcadeDBBackupReconciler
		cr    *ArcadeDBClusterReconciler
		now   time.Time
		reads []string
	)
	bg := context.Background()
	start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	member := func(i int) string { return fmt.Sprintf("%s-%d", name, i) }
	request := func(n string) reconcile.Request {
		return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: n}}
	}
	get := func(n string, obj client.Object) {
		GinkgoHelper()
		Expect(k8sClient.Get(bg, request(n).NamespacedName, obj)).To(Succeed())
	}

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("rs-%d", seq)
		fake = arcade.NewFake()
		rec = record.NewFakeRecorder(1000)
		now = start
		reads = nil
		endpoint := func(c *v1alpha1.ArcadeDBCluster, i int32) string { return fmt.Sprintf("%s-%d", c.Name, i) }
		watching := interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Secret); ok {
					reads = append(reads, key.Name)
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		runs = RunReconciler{
			Client: watching, APIReader: watching, Recorder: rec,
			Arcade:   func(_, _ string) arcade.BackupClient { return fake },
			Endpoint: endpoint, Now: func() time.Time { return now }, WorkerImage: testWorker,
		}
		rr, br = &ArcadeDBRestoreReconciler{runs}, &ArcadeDBBackupReconciler{runs}
		cr = &ArcadeDBClusterReconciler{
			Client: k8sClient, APIReader: k8sClient, Scheme: k8sClient.Scheme(), Recorder: rec,
			Arcade:   func(_, _ string) arcade.ArcadeClient { return fake },
			Endpoint: endpoint, Now: func() time.Time { return now },
		}
	})

	getCluster := func() *v1alpha1.ArcadeDBCluster {
		GinkgoHelper()
		c := &v1alpha1.ArcadeDBCluster{}
		get(name, c)
		return c
	}
	reconcileCluster := func() {
		GinkgoHelper()
		_, err := cr.Reconcile(bg, request(name))
		Expect(err).NotTo(HaveOccurred())
	}
	reconcileRestore := func(n string) {
		GinkgoHelper()
		_, err := rr.Reconcile(bg, request(n))
		Expect(err).NotTo(HaveOccurred())
	}
	reconcileBackup := func(n string) {
		GinkgoHelper()
		_, err := br.Reconcile(bg, request(n))
		Expect(err).NotTo(HaveOccurred())
	}
	getRestore := func(n string) *v1alpha1.ArcadeDBRestore {
		GinkgoHelper()
		rs := &v1alpha1.ArcadeDBRestore{}
		get(n, rs)
		return rs
	}
	getBackup := func(n string) *v1alpha1.ArcadeDBBackup {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{}
		get(n, b)
		return b
	}
	restoreGone := func(n string) bool {
		return apierrors.IsNotFound(k8sClient.Get(bg, request(n).NamespacedName, &v1alpha1.ArcadeDBRestore{}))
	}
	succeeded := func(n string) *metav1.Condition {
		GinkgoHelper()
		cond := meta.FindStatusCondition(getRestore(n).Status.Conditions, "Succeeded")
		Expect(cond).NotTo(BeNil())
		return cond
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
	setRevision := func(rev string) {
		GinkgoHelper()
		sts := &appsv1.StatefulSet{}
		get(name, sts)
		sts.Status.UpdateRevision, sts.Status.Replicas, sts.Status.ObservedGeneration = rev, *sts.Spec.Replicas, sts.Generation
		Expect(k8sClient.Status().Update(bg, sts)).To(Succeed())
	}
	// startCluster brings up a cluster of three Ready members on 26.12.1, led by the first.
	startCluster := func() {
		GinkgoHelper()
		Expect(k8sClient.Create(bg, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-root", Namespace: testNamespace},
			StringData: map[string]string{resources.RootPasswordKey: testPassword},
		})).To(Succeed())
		c := &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
			Spec:       v1alpha1.ArcadeDBClusterSpec{Version: testVersion, Replicas: 3, CredentialsSecret: name + "-root"},
		}
		Expect(k8sClient.Create(bg, c)).To(Succeed())
		reconcileCluster()
		setRevision("rev-1")
		for i := range 3 {
			labels := maps.Clone(resources.Labels(c))
			labels[revisionLabel] = "rev-1"
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: member(i), Namespace: testNamespace, Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: resources.ContainerName, Image: testImage}}},
			}
			Expect(k8sClient.Create(bg, p)).To(Succeed())
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
			Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
			fake.Members[member(i)] = &arcade.Member{PeerID: member(i), IsLeader: i == 0, LeaderID: member(0), Capabilities: []string{"any"}}
			fake.Versions[member(i)] = restoreVersion
		}
		reconcileCluster()
		Expect(available(getCluster())).To(BeTrue())
		events()
	}

	s3Source := func(rs *v1alpha1.ArcadeDBRestore) {
		rs.Spec.Source.S3 = &v1alpha1.S3Source{Path: "/" + sourcePath + "/",
			S3Destination: v1alpha1.S3Destination{Bucket: "archives", Region: "eu", CredentialsSecretRef: "s3-read"}}
	}
	fromBackup := func(b string) func(*v1alpha1.ArcadeDBRestore) {
		return func(rs *v1alpha1.ArcadeDBRestore) { rs.Spec.Source.BackupRef = b }
	}
	listed := func(dbs ...string) func(*v1alpha1.ArcadeDBRestore) {
		return func(rs *v1alpha1.ArcadeDBRestore) {
			for _, db := range dbs {
				db, target, _ := strings.Cut(db, ">")
				rs.Spec.Databases = append(rs.Spec.Databases, v1alpha1.RestoreDatabase{Name: db, TargetName: target})
			}
		}
	}
	hourly := func(rs *v1alpha1.ArcadeDBRestore) { rs.Spec.Timeout = metav1.Duration{Duration: time.Hour} }
	createRestore := func(suffix string, mutate ...func(*v1alpha1.ArcadeDBRestore)) string {
		GinkgoHelper()
		rs := &v1alpha1.ArcadeDBRestore{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-" + suffix, Namespace: testNamespace},
			Spec:       v1alpha1.ArcadeDBRestoreSpec{ClusterRef: name},
		}
		for _, m := range mutate {
			m(rs)
		}
		Expect(k8sClient.Create(bg, rs)).To(Succeed())
		return rs.Name
	}
	createBackup := func(suffix string) string {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-" + suffix, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: name,
				Destination: &v1alpha1.S3Destination{Bucket: "backups", Prefix: "pre", ServiceAccountName: "backup-sa"}},
		}
		Expect(k8sClient.Create(bg, b)).To(Succeed())
		return b.Name
	}
	// finishBackup gives a backup the status of a finished run.
	finishBackup := func(n, phase string, dbs ...v1alpha1.DatabaseResult) {
		GinkgoHelper()
		b := getBackup(n)
		b.Status.Phase, b.Status.Destination, b.Status.Location = phase, b.Spec.Destination, "s3://backups/pre/ns/c/"+n+"-abcdef01"
		b.Status.Databases = dbs
		Expect(k8sClient.Status().Update(bg, b)).To(Succeed())
	}
	result := func(db, outcome string) v1alpha1.DatabaseResult {
		return v1alpha1.DatabaseResult{Name: db, Result: outcome}
	}

	// The part of the Job controller and the kubelet: envtest has neither.
	jobsOf := func(n string) []batchv1.Job {
		GinkgoHelper()
		list := &batchv1.JobList{}
		Expect(k8sClient.List(bg, list, client.InNamespace(testNamespace))).To(Succeed())
		out := slices.DeleteFunc(list.Items, func(j batchv1.Job) bool {
			ref := metav1.GetControllerOf(&j)
			return ref == nil || ref.Name != n
		})
		slices.SortFunc(out, func(x, y batchv1.Job) int { return strings.Compare(x.Name, y.Name) })
		return out
	}
	configOf := func(j batchv1.Job) worker.Config {
		GinkgoHelper()
		cm := &corev1.ConfigMap{}
		get(j.Name, cm)
		var cfg worker.Config
		Expect(json.Unmarshal([]byte(cm.Data["config.json"]), &cfg)).To(Succeed())
		return cfg
	}
	startPod := func(j batchv1.Job, state corev1.ContainerState) *corev1.Pod {
		GinkgoHelper()
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: j.Name + "-pod", Namespace: testNamespace, Labels: j.Spec.Template.Labels},
			Spec:       j.Spec.Template.Spec,
		}
		p.Spec.NodeName = testNode
		Expect(k8sClient.Create(bg, p)).To(Succeed())
		p.Status.Phase = corev1.PodRunning
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: resources.WorkerContainerName, State: state}}
		Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
		return p
	}
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	end := func(j batchv1.Job, message []byte) {
		GinkgoHelper()
		startPod(j, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Message: string(message), Reason: "Completed", FinishedAt: metav1.NewTime(now)}})
	}
	report := func(j batchv1.Job, total int, dbs ...string) {
		GinkgoHelper()
		end(j, worker.Report{Total: total, Items: okItems(dbs...), Digest: testDigest}.Encode())
	}
	removeJob := func(j batchv1.Job) {
		GinkgoHelper()
		get(j.Name, &j)
		Expect(j.DeletionTimestamp).NotTo(BeNil(), "the Job must be in deletion")
		j.Finalizers = nil
		Expect(k8sClient.Update(bg, &j)).To(Succeed())
	}

	It("restores listed databases from a location in S3 into a 26.12.1 server, without a backup object", func() {
		startCluster()
		rs := createRestore("s3", s3Source, listed(oddName+">copy", "orders", "orders>orders2"))
		reconcileRestore(rs)
		got := getRestore(rs)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(got.Status.Location).To(Equal("s3://archives/" + sourcePath))
		Expect(got.Status.ExpectedDatabases).To(BeEquivalentTo(3))
		Expect(got.Status.Databases).To(Equal([]v1alpha1.DatabaseResult{
			{Name: oddName, TargetName: "copy"}, {Name: orders, TargetName: orders}, {Name: orders, TargetName: "orders2"}}))
		Expect(getCluster().Status.ActiveRun).To(Equal(&v1alpha1.RunRef{Kind: "ArcadeDBRestore", Name: rs, UID: got.UID}))

		j := jobsOf(rs)[0]
		Expect(metav1.GetControllerOf(&j).Kind).To(Equal("ArcadeDBRestore"))
		cfg := configOf(j)
		Expect(cfg.Mode).To(Equal(worker.ModeRestore))
		Expect(cfg.Databases).To(Equal([]string{oddName, orders, orders}))
		Expect(cfg.Targets).To(Equal([]string{"copy", orders, "orders2"}))
		Expect(cfg.Whole).To(BeFalse())
		Expect(cfg.Location).To(Equal(worker.Location{Prefix: sourcePath}))
		Expect(cfg.S3.Bucket).To(Equal("archives"))
		Expect(cfg.S3.CredentialsDir).NotTo(BeEmpty())
		Expect(cfg.Members).To(HaveLen(3))
		Expect(cfg.Deadline).To(BeTemporally("==", start.Add(12*time.Hour)))

		report(j, 3, "copy", "orders", "orders2")
		reconcileRestore(rs)
		got = getRestore(rs)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		Expect(got.Status.Databases[0].Key).To(Equal(sourcePath + "/a%20b%2B%25%C3%A9.zip"))
		Expect(got.Status.Databases[2].Key).To(Equal(sourcePath + "/orders.zip"))
		Expect(got.Finalizers).To(BeEmpty())
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(reads).To(ContainElement(name + "-root"))
		Expect(reads).NotTo(ContainElement("s3-read"), "the operator never reads the Secret of the object store")
		for _, call := range fake.CallsSnapshot() {
			Expect(call).NotTo(HavePrefix("restore:"), "the operator itself restores nothing")
		}
		Expect(events()).NotTo(ContainSubstring(testPassword))
	})

	It("restores a whole backup in as many Jobs as the first one says", func() {
		startCluster()
		b := createBackup("src")
		finishBackup(b, v1alpha1.PhaseSucceeded)
		rs := createRestore("whole", fromBackup(b))
		reconcileRestore(rs)
		got := getRestore(rs)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(got.Status.Location).To(Equal(getBackup(b).Status.Location))
		Expect(got.Status.Destination).To(Equal(getBackup(b).Status.Destination))
		Expect(got.Status.Databases).To(BeEmpty())
		Expect(got.Status.ExpectedDatabases).To(BeZero())

		By("the backup object is not needed any more")
		Expect(k8sClient.Delete(bg, getBackup(b))).To(Succeed())
		all := numbered(0, 25)
		for i := range 3 {
			jobs := jobsOf(rs)
			Expect(jobs).To(HaveLen(i+1), "Jobs are sequential")
			cfg := configOf(jobs[i])
			Expect(cfg.Whole).To(BeTrue())
			Expect(cfg.Location.Prefix).To(Equal("pre/ns/c/" + b + "-abcdef01"))
			Expect(cfg.Offset).To(Equal(i * 10))
			Expect(cfg.Databases).To(HaveLen(i * 10))
			if i > 0 {
				Expect(cfg.Total).To(Equal(25))
				Expect(cfg.Digest).To(Equal(testDigest))
				Expect(getRestore(rs).Status.DatabasesDigest).To(Equal(testDigest))
				Expect(cfg.Databases).To(Equal(all[:i*10]))
				Expect(getRestore(rs).Status.ExpectedDatabases).To(BeEquivalentTo(25))
			}
			reconcileRestore(rs)
			Expect(jobsOf(rs)).To(HaveLen(i+1), "nothing new while the Job works")
			report(jobs[i], 25, all[i*10:min(25, i*10+10)]...)
			reconcileRestore(rs)
		}
		got = getRestore(rs)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		Expect(got.Status.Databases).To(HaveLen(25))
		for i, d := range got.Status.Databases {
			Expect(d.Name).To(Equal(all[i]))
			Expect(d.TargetName).To(Equal(all[i]))
			Expect(d.Result).To(Equal(v1alpha1.ResultSucceeded))
		}
		Expect(succeeded(rs).Message).To(ContainSubstring("25 databases"))
	})

	It("records the number of databases before the second Job exists", func() {
		startCluster()
		rs := createRestore("order", s3Source)
		reconcileRestore(rs)
		report(jobsOf(rs)[0], 11, numbered(0, 10)...)
		good := rr.Client
		rr.Client = interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				return apierrors.NewServiceUnavailable("the operator stops here")
			},
		})
		_, err := rr.Reconcile(bg, request(rs))
		Expect(err).To(HaveOccurred())
		Expect(getRestore(rs).Status.ExpectedDatabases).To(BeEquivalentTo(11))
		Expect(getRestore(rs).Status.Databases).To(HaveLen(10))
		rr.Client = good
		reconcileRestore(rs)
		Expect(jobsOf(rs)).To(HaveLen(2))
		Expect(configOf(jobsOf(rs)[1]).Total).To(Equal(11))
	})

	DescribeTable("fails a whole restore whose first Job says nothing it can use",
		func(message []byte, reason, why string) {
			startCluster()
			rs := createRestore("bad", s3Source)
			reconcileRestore(rs)
			end(jobsOf(rs)[0], message)
			reconcileRestore(rs)
			got := getRestore(rs)
			Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
			Expect(got.Status.Databases).To(BeEmpty(), "no name is invented")
			Expect(succeeded(rs).Reason).To(Equal(reason))
			Expect(succeeded(rs).Message).To(ContainSubstring(why))
			Expect(jobsOf(rs)).To(HaveLen(1))
			Expect(getCluster().Status.ActiveRun).To(BeNil())
		},
		Entry("a refusal", worker.Report{Refused: "the backup is incomplete: carts, users"}.Encode(), "Refused", "carts, users"),
		Entry("no message", nil, "NoReport", "without a report"),
		Entry("not a report", []byte("panic: x"), "NoReport", "not a worker report"),
		Entry("no total", worker.Report{Items: okItems("a")}.Encode(), "NoReport", "1 results for 0"),
		Entry("too few results", worker.Report{Total: 3, Items: okItems("a", "b")}.Encode(), "NoReport", "2 results"),
		Entry("a name twice", worker.Report{Total: 2, Items: okItems("a", "a")}.Encode(), "NoReport", "twice"),
		Entry("no digest", worker.Report{Total: 1, Items: okItems("a")}.Encode(), "NoReport", "digest"),
	)

	DescribeTable("is never Succeeded when a later Job of a whole restore does not account for its databases",
		func(message func() []byte, why string) {
			startCluster()
			rs := createRestore("later", s3Source)
			reconcileRestore(rs)
			report(jobsOf(rs)[0], 25, numbered(0, 10)...)
			reconcileRestore(rs)
			end(jobsOf(rs)[1], message())
			reconcileRestore(rs)
			got := getRestore(rs)
			Expect(got.Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
			Expect(got.Status.Databases).To(HaveLen(10))
			Expect(succeeded(rs).Status).To(Equal(metav1.ConditionFalse))
			Expect(succeeded(rs).Message).To(And(ContainSubstring(why), ContainSubstring("15 of 25")))
			Expect(jobsOf(rs)).To(HaveLen(2))
		},
		Entry("no message", func() []byte { return nil }, "without a report"),
		Entry("a refusal", worker.Report{Total: 25, Refused: "run.json changed"}.Encode, "run.json changed"),
		Entry("another total", worker.Report{Total: 20, Items: okItems(numbered(10, 20)...)}.Encode, "20"),
		Entry("a name of the first Job", worker.Report{Total: 25, Items: okItems(numbered(9, 19)...)}.Encode, "db09"),
	)

	It("is PartiallyFailed when one database of a whole restore fails, and goes on with the others", func() {
		startCluster()
		rs := createRestore("some", s3Source)
		reconcileRestore(rs)
		items := okItems(numbered(0, 10)...)
		items[4] = worker.Item{Name: "db04", Result: v1alpha1.ResultFailed, Message: "a database exists"}
		end(jobsOf(rs)[0], worker.Report{Total: 11, Items: items, Digest: testDigest}.Encode())
		reconcileRestore(rs)
		report(jobsOf(rs)[1], 11, "db10")
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
		Expect(succeeded(rs).Message).To(And(ContainSubstring("1 of 11"), ContainSubstring("db04")))
		Expect(getRestore(rs).Status.Databases[4].Message).To(Equal("a database exists"))
	})

	It("ends a whole restore whose Job is gone", func() {
		startCluster()
		rs := createRestore("gone", s3Source)
		reconcileRestore(rs)
		j := jobsOf(rs)[0]
		Expect(k8sClient.Delete(bg, &j, client.PropagationPolicy(metav1.DeletePropagationBackground))).To(Succeed())
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(rs).Message).To(And(ContainSubstring("is gone"), ContainSubstring("may still finish")))
		Expect(succeeded(rs).Message).NotTo(ContainSubstring("archive of this run"))
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("ends a whole restore whose worker does not start within 15 minutes, also the second one", func() {
		now = time.Now().Truncate(time.Second)
		startCluster()
		giveUp := func(rs string, j batchv1.Job) {
			GinkgoHelper()
			now = j.CreationTimestamp.Add(15*time.Minute + time.Second)
			reconcileRestore(rs)
			Expect(getCluster().Status.ActiveRun).NotTo(BeNil(), "the Job is not removed yet")
			removeJob(j)
			reconcileRestore(rs)
			Expect(succeeded(rs).Reason).To(Equal("WorkerNotStarted"))
			Expect(succeeded(rs).Message).To(ContainSubstring("if it started after all, the server may still finish a restore"))
			Expect(getCluster().Status.ActiveRun).To(BeNil())
		}
		first := createRestore("first", s3Source)
		reconcileRestore(first)
		giveUp(first, jobsOf(first)[0])
		Expect(getRestore(first).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(getRestore(first).Status.Databases).To(BeEmpty(), "no name is invented")

		second := createRestore("second", s3Source)
		reconcileRestore(second)
		report(jobsOf(second)[0], 11, numbered(0, 10)...)
		reconcileRestore(second)
		giveUp(second, jobsOf(second)[1])
		Expect(getRestore(second).Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
		Expect(succeeded(second).Message).To(ContainSubstring("1 of 11 databases have no result"))
	})

	It("waits for its backup without holding the claim or the queue", func() {
		startCluster()
		src := createBackup("src")
		rs := createRestore("early", fromBackup(src))
		created := getRestore(rs).CreationTimestamp.Unix()
		Eventually(func() int64 { return time.Now().Unix() }, "3s", "20ms").Should(BeNumerically(">", created))
		other := createRestore("other", s3Source, listed("a"))

		b := getBackup(src)
		b.Status.Phase = v1alpha1.PhaseRunning
		Expect(k8sClient.Status().Update(bg, b)).To(Succeed())
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(rs).Reason).To(Equal("WaitingForBackup"))
		Expect(succeeded(rs).Message).To(ContainSubstring(src))
		Expect(getCluster().Status.ActiveRun).To(BeNil())

		By("a younger run overtakes it")
		reconcileRestore(other)
		Expect(getRestore(other).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		report(jobsOf(other)[0], 1, "a")
		reconcileRestore(other)

		finishBackup(src, v1alpha1.PhaseSucceeded)
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
	})

	It("takes an incomplete backup only with a list of databases", func() {
		startCluster()
		b := createBackup("part")
		finishBackup(b, v1alpha1.PhasePartiallyFailed, result("orders", "Succeeded"), result("users", "Failed"), result("carts", "Failed"))
		rs := createRestore("all", fromBackup(b))
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(rs).Reason).To(Equal("IncompleteBackup"))
		Expect(succeeded(rs).Message).To(And(ContainSubstring("users, carts"), Not(ContainSubstring("orders"))))
		Expect(jobsOf(rs)).To(BeEmpty())

		rs = createRestore("listed", fromBackup(b), listed("orders"))
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
	})

	It("fails with a clear reason what can never start", func() {
		startCluster()
		unstarted := createBackup("unstarted")
		b := getBackup(unstarted)
		b.Status.Phase = v1alpha1.PhaseFailed
		Expect(k8sClient.Status().Update(bg, b)).To(Succeed())
		for reason, mutate := range map[string][]func(*v1alpha1.ArcadeDBRestore){
			"BackupNotFound":  {fromBackup(missing)},
			"EmptyBackup":     {fromBackup(unstarted), listed("a")},
			"InvalidSource":   {s3Source, func(rs *v1alpha1.ArcadeDBRestore) { rs.Spec.Source.S3.Path = "//" }},
			"ClusterNotFound": {s3Source, func(rs *v1alpha1.ArcadeDBRestore) { rs.Spec.ClusterRef = missing }},
			"InvalidTimeout":  {s3Source, func(rs *v1alpha1.ArcadeDBRestore) { rs.Spec.Timeout.Duration = -time.Second }},
		} {
			rs := createRestore(strings.ToLower(reason), mutate...)
			reconcileRestore(rs)
			Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseFailed), reason)
			Expect(succeeded(rs).Reason).To(Equal(reason))
			Expect(getRestore(rs).Finalizers).To(BeEmpty())
			Expect(jobsOf(rs)).To(BeEmpty())
		}
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("does not restore into a server that is too old or does not say its version", func() {
		startCluster()
		for version, reason := range map[string]string{"26.11.1": "ServerTooOld", "main": "ServerVersionUnknown"} {
			fake.Versions[member(0)] = version
			rs := createRestore(strings.ToLower(reason), s3Source, listed("a"))
			reconcileRestore(rs)
			Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseFailed), version)
			Expect(succeeded(rs).Reason).To(Equal(reason))
			Expect(succeeded(rs).Message).To(ContainSubstring(version))
			Expect(jobsOf(rs)).To(BeEmpty())
			Expect(getCluster().Status.ActiveRun).To(BeNil())
		}
		fake.Versions[member(0)] = restoreVersion + "-SNAPSHOT"
		rs := createRestore("snapshot", s3Source, listed("a"))
		reconcileRestore(rs)
		Expect(jobsOf(rs)).To(HaveLen(1))
	})

	It("shares one queue with the backups, oldest first", func() {
		startCluster()
		for i := range 3 {
			fake.Versions[member(i)] = backupVersion
			fake.Databases[member(i)] = []string{"a"}
		}
		first := createBackup("first")
		reconcileBackup(first)
		Expect(getBackup(first).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		older := createRestore("z-older", s3Source, listed("a"))
		created := getRestore(older).CreationTimestamp.Unix()
		Eventually(func() int64 { return time.Now().Unix() }, "3s", "20ms").Should(BeNumerically(">", created))
		younger := createBackup("a-younger")

		reconcileRestore(older)
		Expect(getRestore(older).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(older).Message).To(ContainSubstring("ArcadeDBBackup " + first))
		report(jobsOf(first)[0], 1, "a")
		reconcileBackup(first)

		reconcileBackup(younger)
		Expect(getBackup(younger).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(meta.FindStatusCondition(getBackup(younger).Status.Conditions, "Succeeded").Message).To(ContainSubstring("ArcadeDBRestore " + older))
		reconcileRestore(older)
		Expect(getRestore(older).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
	})

	It("makes an upgrade wait, which then goes before the next restore", func() {
		startCluster()
		rs := createRestore("holds", s3Source, listed("a"))
		reconcileRestore(rs)
		setRevision("rev-2")
		reconcileCluster()
		c := getCluster()
		Expect(c.Status.ActiveRun).NotTo(BeNil(), "the cluster reconciler keeps the claim")
		Expect(c.Status.Upgrade).To(BeNil())
		cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
		Expect(cond.Reason).To(Equal("WaitingForRun"))
		Expect(cond.Message).To(ContainSubstring("ArcadeDBRestore " + rs))

		next := createRestore("next", s3Source, listed("b"))
		report(jobsOf(rs)[0], 1, "a")
		reconcileRestore(rs)
		reconcileRestore(next)
		Expect(getRestore(next).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(next).Reason).To(Equal("WaitingForUpgrade"))
		reconcileCluster()
		Expect(getCluster().Status.Upgrade).NotTo(BeNil())
	})

	It("releases the claim of a restore that no longer exists", func() {
		startCluster()
		rs := createRestore("ghost", s3Source)
		reconcileRestore(rs)
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())

		c := getCluster()
		c.Status.ActiveRun.UID = "an-older-uid"
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).To(BeNil())

		c = getCluster()
		c.Status.ActiveRun = &v1alpha1.RunRef{Kind: "ArcadeDBRestore", Name: missing, UID: "x"}
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).To(BeNil())

		By("the restore that lost its claim fails instead of working beside another run")
		reconcileRestore(rs)
		removeJob(jobsOf(rs)[0])
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(rs).Reason).To(Equal("ClaimLost"))
	})

	It("stops the Job of a deleted restore and releases the claim only when the pod is gone", func() {
		startCluster()
		rs := createRestore("del", s3Source)
		reconcileRestore(rs)
		p := startPod(jobsOf(rs)[0], running)
		Expect(k8sClient.Delete(bg, getRestore(rs))).To(Succeed())
		reconcileRestore(rs)
		removeJob(jobsOf(rs)[0])
		reconcileRestore(rs)
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())
		Expect(restoreGone(rs)).To(BeFalse())
		Expect(k8sClient.Delete(bg, p, client.GracePeriodSeconds(0))).To(Succeed())
		reconcileRestore(rs)
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(restoreGone(rs)).To(BeTrue())
	})

	DescribeTable("releases the claim of a restore that timed out when its pod on a lost node never ends",
		func(mutate ...func(*v1alpha1.ArcadeDBRestore)) {
			startCluster()
			rs := createRestore("lostnode", append(mutate, s3Source, hourly)...)
			reconcileRestore(rs)
			startPod(jobsOf(rs)[0], running)
			for _, after := range []time.Duration{61 * time.Second, 119 * time.Second} {
				now = start.Add(time.Hour + after)
				reconcileRestore(rs)
				Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
				Expect(getCluster().Status.ActiveRun).NotTo(BeNil())
				Expect(succeeded(rs).Message).To(ContainSubstring("force-deleting the pod ends the wait"))
				Expect(jobsOf(rs)).To(HaveLen(1))
			}
			now = start.Add(time.Hour + 2*time.Minute)
			reconcileRestore(rs)
			Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
			Expect(succeeded(rs).Reason).To(Equal("TimedOut"))
			Expect(succeeded(rs).Message).To(ContainSubstring("may still finish"))
			Expect(getCluster().Status.ActiveRun).To(BeNil())
			Expect(getRestore(rs).Finalizers).To(BeEmpty())
		},
		Entry("of listed databases", listed("a")),
		Entry("of a whole backup"),
	)

	It("starts no further Job of a whole restore after the deadline", func() {
		startCluster()
		rs := createRestore("late", s3Source, hourly)
		reconcileRestore(rs)
		now = start.Add(time.Hour + 10*time.Second)
		report(jobsOf(rs)[0], 12, numbered(0, 10)...)
		reconcileRestore(rs)
		Expect(jobsOf(rs)).To(HaveLen(1))
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
		Expect(succeeded(rs).Reason).To(Equal("TimedOut"))
		Expect(succeeded(rs).Message).To(ContainSubstring("2 of 12"))

		By("a worker that stopped before it knew the databases")
		now = start
		rs = createRestore("later", s3Source, hourly)
		reconcileRestore(rs)
		now = start.Add(time.Hour + 10*time.Second)
		end(jobsOf(rs)[0], worker.Report{Refused: "not restored: the run reached its time limit"}.Encode())
		reconcileRestore(rs)
		Expect(getRestore(rs).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(rs).Reason).To(Equal("TimedOut"))
	})

	It("keeps an Event within the limit of the API server", func() {
		startCluster()
		rs := createRestore("long", s3Source)
		reconcileRestore(rs)
		end(jobsOf(rs)[0], worker.Report{Refused: "incomplete: " + strings.Repeat("é", 1800)}.Encode())
		reconcileRestore(rs)
		Expect(len(succeeded(rs).Message)).To(BeNumerically(">", 3000), "the condition has all of it")
		for e := range strings.SplitSeq(events(), "|") {
			Expect(len(e)).To(BeNumerically("<=", 1024+len("Warning Failed ")))
		}
	})
})
