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
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
	backupVersion = "27.1.1-SNAPSHOT"
	testPassword  = "hunter2-root"
	testWorker    = "example.com/operator:test"
	revisionLabel = "controller-revision-hash"
	testNode      = "node-1"
)

var _ = Describe("ArcadeDBBackup", func() {
	var (
		name      string
		fake      *arcade.Fake
		rec       *record.FakeRecorder
		br        *ArcadeDBBackupReconciler
		cr        *ArcadeDBClusterReconciler
		conflicts int
		now       time.Time
		log       *scaleLog
	)
	bg := context.Background()
	start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	member := func(i int) string { return fmt.Sprintf("%s-%d", name, i) }
	nsName := func(n string) types.NamespacedName { return types.NamespacedName{Namespace: testNamespace, Name: n} }

	newBackupReconciler := func() *ArcadeDBBackupReconciler {
		return &ArcadeDBBackupReconciler{RunReconciler{
			Client:      recordingClient{Client: k8sClient, log: log, conflicts: &conflicts},
			APIReader:   k8sClient,
			Recorder:    rec,
			Arcade:      func(_, _ string) arcade.BackupClient { return fake },
			Endpoint:    func(c *v1alpha1.ArcadeDBCluster, i int32) string { return fmt.Sprintf("%s-%d", c.Name, i) },
			Now:         func() time.Time { return now },
			WorkerImage: testWorker,
		}}
	}

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("bk-%d", seq)
		fake = arcade.NewFake()
		rec = record.NewFakeRecorder(1000)
		log = &scaleLog{}
		conflicts = 0
		now = start
		br = newBackupReconciler()
		cr = &ArcadeDBClusterReconciler{
			Client:    k8sClient,
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
			Recorder:  rec,
			Arcade:    func(_, _ string) arcade.ArcadeClient { return fake },
			Endpoint:  func(c *v1alpha1.ArcadeDBCluster, i int32) string { return fmt.Sprintf("%s-%d", c.Name, i) },
			Now:       func() time.Time { return now },
		}
	})

	getCluster := func() *v1alpha1.ArcadeDBCluster {
		GinkgoHelper()
		c := &v1alpha1.ArcadeDBCluster{}
		Expect(k8sClient.Get(bg, nsName(name), c)).To(Succeed())
		return c
	}
	getSts := func() *appsv1.StatefulSet {
		GinkgoHelper()
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(bg, nsName(name), sts)).To(Succeed())
		return sts
	}
	reconcileCluster := func() {
		GinkgoHelper()
		_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).NotTo(HaveOccurred())
	}
	reconcileBackup := func(b string) reconcile.Result {
		GinkgoHelper()
		res, err := br.Reconcile(bg, reconcile.Request{NamespacedName: nsName(b)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	getBackup := func(b string) *v1alpha1.ArcadeDBBackup {
		GinkgoHelper()
		got := &v1alpha1.ArcadeDBBackup{}
		Expect(k8sClient.Get(bg, nsName(b), got)).To(Succeed())
		return got
	}
	backupGone := func(b string) bool {
		return apierrors.IsNotFound(k8sClient.Get(bg, nsName(b), &v1alpha1.ArcadeDBBackup{}))
	}
	succeeded := func(b string) *metav1.Condition {
		GinkgoHelper()
		cond := meta.FindStatusCondition(getBackup(b).Status.Conditions, "Succeeded")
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
	destination := func() *v1alpha1.S3Destination {
		return &v1alpha1.S3Destination{Bucket: "bucket", Prefix: "pre", CredentialsSecretRef: "s3-creds"}
	}

	setRevision := func(rev string) {
		GinkgoHelper()
		sts := getSts()
		sts.Status.UpdateRevision, sts.Status.Replicas, sts.Status.ObservedGeneration = rev, *sts.Spec.Replicas, sts.Generation
		Expect(k8sClient.Status().Update(bg, sts)).To(Succeed())
	}
	// startCluster brings up a cluster of three Ready members on rev-1, led by the first, with the given databases.
	startCluster := func(databases ...string) {
		GinkgoHelper()
		Expect(k8sClient.Create(bg, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-root", Namespace: testNamespace},
			StringData: map[string]string{resources.RootPasswordKey: testPassword},
		})).To(Succeed())
		c := &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBClusterSpec{Version: testVersion, Replicas: 3, CredentialsSecret: name + "-root",
				Backup: &v1alpha1.BackupDefaults{Destination: *destination()}},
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
			fake.Versions[member(i)] = backupVersion
			fake.Databases[member(i)] = databases
		}
		reconcileCluster()
		Expect(available(getCluster())).To(BeTrue())
		events()
	}
	numbered := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("db%02d", i)
		}
		return out
	}
	// createBackup creates a backup of the cluster named <cluster>-<suffix>.
	createBackup := func(suffix string, mutate func(*v1alpha1.ArcadeDBBackup)) string {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-" + suffix, Namespace: testNamespace},
			Spec:       v1alpha1.ArcadeDBBackupSpec{ClusterRef: name},
		}
		if mutate != nil {
			mutate(b)
		}
		Expect(k8sClient.Create(bg, b)).To(Succeed())
		return b.Name
	}

	// The part of the Job controller and the kubelet: envtest has neither.
	jobsOf := func(b string) []batchv1.Job {
		GinkgoHelper()
		list := &batchv1.JobList{}
		Expect(k8sClient.List(bg, list, client.InNamespace(testNamespace))).To(Succeed())
		out := slices.DeleteFunc(list.Items, func(j batchv1.Job) bool {
			ref := metav1.GetControllerOf(&j)
			return ref == nil || ref.Name != b
		})
		slices.SortFunc(out, func(x, y batchv1.Job) int { return strings.Compare(x.Name, y.Name) })
		return out
	}
	configOf := func(j batchv1.Job) worker.Config {
		GinkgoHelper()
		cm := &corev1.ConfigMap{}
		Expect(k8sClient.Get(bg, client.ObjectKeyFromObject(&j), cm)).To(Succeed())
		var cfg worker.Config
		Expect(json.Unmarshal([]byte(cm.Data["config.json"]), &cfg)).To(Succeed())
		return cfg
	}
	assigned := func(j batchv1.Job) []string {
		cfg := configOf(j)
		return cfg.Databases[cfg.Offset:min(cfg.Offset+cfg.Limit, len(cfg.Databases))]
	}
	setPodState := func(p *corev1.Pod, state corev1.ContainerState) {
		GinkgoHelper()
		p.Status.Phase = corev1.PodRunning
		if state.Waiting != nil {
			p.Status.Phase = corev1.PodPending
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: resources.WorkerContainerName, State: state}}
		Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
	}
	// startPod creates the pod of a Job, with its container in the given state.
	startPod := func(j batchv1.Job, state corev1.ContainerState) *corev1.Pod {
		GinkgoHelper()
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: j.Name + "-pod", Namespace: testNamespace, Labels: j.Spec.Template.Labels},
			Spec:       j.Spec.Template.Spec,
		}
		// On a node, a deleted pod stays until its kubelet confirms: here, until removePod.
		p.Spec.NodeName = testNode
		Expect(k8sClient.Create(bg, p)).To(Succeed())
		setPodState(p, state)
		return p
	}
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	ended := func(message []byte) corev1.ContainerState {
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Message: string(message), Reason: "Completed", FinishedAt: metav1.NewTime(now)}}
	}
	removePod := func(p *corev1.Pod) {
		GinkgoHelper()
		Expect(client.IgnoreNotFound(k8sClient.Delete(bg, p, client.GracePeriodSeconds(0)))).To(Succeed())
	}
	// removeJob ends a foreground deletion, as the garbage collector does once the pods are gone.
	removeJob := func(j batchv1.Job) {
		GinkgoHelper()
		Expect(client.IgnoreNotFound(k8sClient.Get(bg, client.ObjectKeyFromObject(&j), &j))).To(Succeed())
		Expect(j.DeletionTimestamp).NotTo(BeNil(), "the Job must be in deletion")
		j.Finalizers = nil
		Expect(k8sClient.Update(bg, &j)).To(Succeed())
	}
	failJob := func(j batchv1.Job, reason string) {
		GinkgoHelper()
		at := metav1.NewTime(now)
		j.Status.StartTime = &at
		for _, t := range []batchv1.JobConditionType{batchv1.JobFailureTarget, batchv1.JobFailed} {
			j.Status.Conditions = append(j.Status.Conditions, batchv1.JobCondition{Type: t, Status: corev1.ConditionTrue, Reason: reason,
				LastTransitionTime: at, LastProbeTime: at})
		}
		Expect(k8sClient.Status().Update(bg, &j)).To(Succeed())
	}
	reportFor := func(databases []string, total int, failing ...string) worker.Report {
		rep := worker.Report{Total: total}
		for _, db := range databases {
			it := worker.Item{Name: db, Result: v1alpha1.ResultSucceeded, Size: 7, SHA256: "abc"}
			if slices.Contains(failing, db) {
				it = worker.Item{Name: db, Result: v1alpha1.ResultFailed, Message: "disk full", LeftOnNode: member(1)}
			}
			rep.Items = append(rep.Items, it)
		}
		return rep
	}
	complete := func(j batchv1.Job, failing ...string) {
		GinkgoHelper()
		startPod(j, ended(reportFor(assigned(j), len(configOf(j).Databases), failing...).Encode()))
	}

	It("runs 25 databases in three Jobs, one after the other, and records every result", func() {
		dbs := numbered(25)
		dbs[3] = "my db+%ü"
		startCluster(dbs...)
		b := createBackup("all", nil)
		reconcileBackup(b)

		got := getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(got.Status.StartTime.Time).To(BeTemporally("==", start))
		Expect(got.Status.Databases).To(HaveLen(25), "the list is in the status before the first result")
		Expect(got.Finalizers).NotTo(BeEmpty())
		run := b + "-" + string(got.UID)[:8]
		Expect(got.Status.Location).To(Equal("s3://bucket/pre/" + testNamespace + "/" + name + "/" + run))
		Expect(getCluster().Status.ActiveRun).To(Equal(&v1alpha1.RunRef{Kind: kindBackup, Name: b, UID: got.UID}))

		for i := range 3 {
			jobs := jobsOf(b)
			Expect(jobs).To(HaveLen(i+1), "Jobs are sequential")
			Expect(jobs[i].Name).To(Equal(fmt.Sprintf("%s-%d", run, i)))
			Expect(jobs[i].Spec.Template.Spec.Containers[0].Image).To(Equal(testWorker))
			cfg := configOf(jobs[i])
			Expect(cfg.Databases).To(Equal(dbs))
			Expect(cfg.Members).To(Equal(map[string]string{member(0): member(0), member(1): member(1), member(2): member(2)}))
			Expect(cfg.Deadline).To(BeTemporally("==", start.Add(12*time.Hour)))
			reconcileBackup(b)
			Expect(jobsOf(b)).To(HaveLen(i+1), "nothing new while the Job works")
			complete(jobs[i])
			reconcileBackup(b)
		}

		got = getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		Expect(got.Status.EndTime).NotTo(BeNil())
		for i, res := range got.Status.Databases {
			Expect(res.Name).To(Equal(dbs[i]))
			Expect(res.Result).To(Equal(v1alpha1.ResultSucceeded))
			Expect(res.Size).To(BeEquivalentTo(7))
			Expect(res.SHA256).To(Equal("abc"))
		}
		Expect(got.Status.Databases[3].Key).To(Equal("pre/" + testNamespace + "/" + name + "/" + run + "/my%20db%2B%25%C3%BC.zip"))
		Expect(succeeded(b).Status).To(Equal(metav1.ConditionTrue))
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(got.Finalizers).To(BeEmpty())
		ev := events()
		Expect(ev).To(ContainSubstring("Normal Started"))
		Expect(ev).To(ContainSubstring("Normal Succeeded"))
		Expect(ev).NotTo(ContainSubstring(testPassword))
		for _, call := range fake.CallsSnapshot() {
			Expect(call).NotTo(HavePrefix("trigger:"), "the operator itself triggers nothing")
		}

		By("a finished run is never started again and its status stays")
		now = now.Add(48 * time.Hour)
		reconcileBackup(b)
		Expect(getBackup(b).Status).To(Equal(got.Status))
		Expect(getBackup(b).ResourceVersion).To(Equal(got.ResourceVersion))
		Expect(jobsOf(b)).To(HaveLen(3))
	})

	It("is PartiallyFailed when one database fails, and Failed when all do", func() {
		startCluster("a", "b", "c")
		b := createBackup("some", nil)
		reconcileBackup(b)
		complete(jobsOf(b)[0], "b")
		reconcileBackup(b)
		got := getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
		Expect(got.Status.Databases[1]).To(Equal(v1alpha1.DatabaseResult{Name: "b", Result: "Failed", Message: "disk full", LeftOnNode: member(1)}))
		Expect(succeeded(b).Status).To(Equal(metav1.ConditionFalse))
		Expect(succeeded(b).Message).To(ContainSubstring("1 of 3"))
		Expect(succeeded(b).Message).To(ContainSubstring("b"))
		Expect(events()).To(ContainSubstring("Warning PartiallyFailed"))

		all := createBackup("none", func(b *v1alpha1.ArcadeDBBackup) { b.Spec.Databases = []string{"a", "b"} })
		reconcileBackup(all)
		complete(jobsOf(all)[0], "a", "b")
		reconcileBackup(all)
		Expect(getBackup(all).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(getBackup(all).Status.Databases).To(HaveLen(2), "an explicit list is taken as given")
		Expect(events()).To(ContainSubstring("Warning Failed"))
	})

	DescribeTable("fails the databases a Job has no valid result for, and goes on with the next Job",
		func(message func(dbs []string) []byte, failed []string, why string) {
			startCluster(numbered(11)...)
			b := createBackup("bad", nil)
			reconcileBackup(b)
			startPod(jobsOf(b)[0], ended(message(numbered(10))))
			reconcileBackup(b)
			Expect(jobsOf(b)).To(HaveLen(2))
			complete(jobsOf(b)[1])
			reconcileBackup(b)
			got := getBackup(b)
			Expect(got.Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
			for _, res := range got.Status.Databases {
				if slices.Contains(failed, res.Name) {
					Expect(res.Result).To(Equal(v1alpha1.ResultFailed), res.Name)
					Expect(res.Message).To(ContainSubstring(why))
					Expect(res.Key).To(BeEmpty())
				} else {
					Expect(res.Result).To(Equal(v1alpha1.ResultSucceeded), res.Name)
				}
			}
		},
		Entry("no message", func([]string) []byte { return nil }, numbered(10), "without a report"),
		Entry("not a report", func([]string) []byte { return []byte("panic: x") }, numbered(10), "not a worker report"),
		Entry("one name missing", func(dbs []string) []byte { return worker.Report{Total: 11, Items: okItems(dbs[1:]...)}.Encode() },
			numbered(1), "no result"),
		Entry("another name instead", func(dbs []string) []byte {
			return worker.Report{Total: 11, Items: okItems(append([]string{"stranger"}, dbs[1:]...)...)}.Encode()
		}, numbered(1), "no result"),
		Entry("a name twice", func(dbs []string) []byte {
			return worker.Report{Total: 11, Items: okItems(append([]string{"db01"}, dbs[1:]...)...)}.Encode()
		}, []string{"db00", "db01"}, "result"),
	)

	It("fails the databases of a Job whose pod is gone, with the reason Kubernetes gives", func() {
		startCluster("a")
		b := createBackup("lost", nil)
		reconcileBackup(b)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning), "a pod that does not exist yet is no failure")
		failJob(jobsOf(b)[0], "DeadlineExceeded")
		reconcileBackup(b)
		got := getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(got.Status.Databases[0].Message).To(ContainSubstring("DeadlineExceeded"))
		Expect(got.Status.Databases[0].Message).To(ContainSubstring("may be left"))
	})

	It("does not create a Job again that somebody deleted", func() {
		startCluster("a")
		b := createBackup("deljob", nil)
		reconcileBackup(b)
		j := jobsOf(b)[0]
		Expect(k8sClient.Delete(bg, &j, client.PropagationPolicy(metav1.DeletePropagationBackground))).To(Succeed())
		reconcileBackup(b)
		Expect(jobsOf(b)).To(BeEmpty())
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(getBackup(b).Status.Databases[0].Message).To(ContainSubstring("is gone"))
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("starts the next Job only when the pod of a deleted one is gone", func() {
		startCluster(numbered(11)...)
		b := createBackup("two", nil)
		reconcileBackup(b)
		j := jobsOf(b)[0]
		p := startPod(j, running)
		Expect(k8sClient.Delete(bg, &j, client.PropagationPolicy(metav1.DeletePropagationBackground))).To(Succeed())
		reconcileBackup(b)
		Expect(jobsOf(b)).To(BeEmpty())
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(succeeded(b).Message).To(ContainSubstring("waiting for pod " + p.Name))
		removePod(p)
		reconcileBackup(b)
		Expect(jobsOf(b)).To(HaveLen(1))
		Expect(configOf(jobsOf(b)[0]).Offset).To(Equal(10))
	})

	It("fails the databases of an evicted pod, with the reason of the pod", func() {
		startCluster("a")
		b := createBackup("evicted", nil)
		reconcileBackup(b)
		p := startPod(jobsOf(b)[0], running)
		p.Status.Phase, p.Status.Reason, p.Status.Message = corev1.PodFailed, "Evicted", "the node was low on memory"
		p.Status.ContainerStatuses = nil
		Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(getBackup(b).Status.Databases[0].Message).To(ContainSubstring("Evicted"))
	})

	It("says why a Job cannot be created and tries again, but gives up on one the API server calls invalid", func() {
		startCluster("a")
		b := createBackup("quota", nil)
		gr := schema.GroupResource{Group: "batch", Resource: "jobs"}
		var refusal error
		good := br.Client
		br.Client = interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*batchv1.Job); ok && refusal != nil {
					return refusal
				}
				return cl.Create(ctx, obj, opts...)
			},
		})
		refusal = apierrors.NewForbidden(gr, b, errors.New("exceeded quota"))
		_, err := br.Reconcile(bg, reconcile.Request{NamespacedName: nsName(b)})
		Expect(err).To(HaveOccurred())
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(succeeded(b).Reason).To(Equal("JobNotCreated"))
		Expect(succeeded(b).Message).To(ContainSubstring("exceeded quota"))
		refusal = nil
		reconcileBackup(b)
		Expect(jobsOf(b)).To(HaveLen(1), "the ConfigMap of the first try is taken over")
		br.Client = good
		complete(jobsOf(b)[0])
		reconcileBackup(b)

		br.Client = interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*batchv1.Job); ok {
					return apierrors.NewInvalid(schema.GroupKind{Group: "batch", Kind: "Job"}, obj.GetName(), nil)
				}
				return cl.Create(ctx, obj, opts...)
			},
		})
		invalid := createBackup("invalid", nil)
		reconcileBackup(invalid)
		Expect(getBackup(invalid).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("finds its Job again after a restart", func() {
		startCluster("a", "b")
		b := createBackup("restart", nil)
		reconcileBackup(b)
		uid := jobsOf(b)[0].UID

		By("the status that counts the Job was lost")
		got := getBackup(b)
		got.Status.Jobs = 0
		Expect(k8sClient.Status().Update(bg, got)).To(Succeed())
		fake.Databases[member(0)] = []string{"a", "b", "new"}
		br = newBackupReconciler()
		reconcileBackup(b)
		Expect(jobsOf(b)).To(HaveLen(1))
		Expect(jobsOf(b)[0].UID).To(Equal(uid))
		Expect(getBackup(b).Status.Databases).To(HaveLen(2), "the databases are listed once")

		complete(jobsOf(b)[0])
		br = newBackupReconciler()
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		Expect(jobsOf(b)).To(HaveLen(1))
	})

	It("goes on after a crash between the claim and the status of the run", func() {
		startCluster("a")
		b := createBackup("crash", nil)
		c := getCluster()
		ref := v1alpha1.RunRef{Kind: kindBackup, Name: b, UID: getBackup(b).UID}
		ok, err := br.claimRun(bg, c, ref)
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())

		By("it waits again: a Pending run must not keep upgrades from starting")
		fake.Script("ServerVersion", arcade.FakeStep{Err: errors.New("connection refused")})
		reconcileBackup(b)
		Expect(getCluster().Status.ActiveRun).To(BeNil())

		Expect(br.claimRun(bg, getCluster(), ref)).To(BeTrue())
		By("an upgrade that waits for this run does not stop it")
		setRevision("rev-2")
		reconcileCluster()
		Expect(meta.FindStatusCondition(getCluster().Status.Conditions, v1alpha1.ConditionUpgrading).Reason).To(Equal("WaitingForRun"))
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(jobsOf(b)).To(HaveLen(1))
	})

	It("claims a cluster once, and from a current read only", func() {
		startCluster("a")
		stale := getCluster()
		one := v1alpha1.RunRef{Kind: kindBackup, Name: "one", UID: "1"}
		two := v1alpha1.RunRef{Kind: kindBackup, Name: "two", UID: "2"}
		Expect(br.claimRun(bg, getCluster(), one)).To(BeTrue())
		_, err := br.claimRun(bg, stale, two)
		Expect(apierrors.IsConflict(err)).To(BeTrue())
		Expect(br.claimRun(bg, getCluster(), two)).To(BeFalse())
		Expect(br.releaseRun(bg, getCluster(), two)).To(Succeed())
		Expect(getCluster().Status.ActiveRun).To(Equal(&one), "only the holder releases")
		Expect(br.releaseRun(bg, getCluster(), one)).To(Succeed())
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("fails at once on a server that is too old, without a Job", func() {
		startCluster("a")
		fake.Versions[member(0)] = "26.12.1"
		b := createBackup("old", nil)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(b).Reason).To(Equal("ServerTooOld"))
		Expect(succeeded(b).Message).To(ContainSubstring("26.12.1"))
		Expect(jobsOf(b)).To(BeEmpty())
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(getBackup(b).Finalizers).To(BeEmpty())
		Expect(events()).To(ContainSubstring("ServerTooOld"))
	})

	It("keeps other runs of the cluster Pending and starts them oldest first", func() {
		startCluster("a")
		first := createBackup("first", nil)
		reconcileBackup(first)
		older := createBackup("z-older", nil)
		created := getBackup(older).CreationTimestamp.Unix()
		Eventually(func() int64 { return time.Now().Unix() }, "3s", "20ms").Should(BeNumerically(">", created))
		younger := createBackup("a-younger", nil)

		for _, b := range []string{younger, older} {
			reconcileBackup(b)
			Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhasePending))
			Expect(succeeded(b).Status).To(Equal(metav1.ConditionUnknown))
			Expect(succeeded(b).Reason).To(Equal("WaitingForRun"))
			Expect(succeeded(b).Message).To(ContainSubstring(first))
			Expect(jobsOf(b)).To(BeEmpty())
		}
		complete(jobsOf(first)[0])
		reconcileBackup(first)
		Expect(getBackup(first).Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))

		reconcileBackup(younger)
		Expect(getBackup(younger).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(younger).Message).To(ContainSubstring(older))
		reconcileBackup(older)
		Expect(getBackup(older).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(getBackup(older).Status.StartTime).NotTo(BeNil())
	})

	It("makes a scale-down and an upgrade wait while a run is active, and say so", func() {
		startCluster("a")
		b := createBackup("holds", nil)
		reconcileBackup(b)

		c := getCluster()
		c.Spec.Replicas = 2
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		setRevision("rev-2")
		reconcileCluster()
		reconcileCluster()
		c = getCluster()
		Expect(c.Status.ActiveRun).NotTo(BeNil(), "the cluster reconciler keeps the claim")
		Expect(c.Status.ScaleDown).To(BeNil())
		Expect(c.Status.Upgrade).To(BeNil())
		for _, t := range []string{v1alpha1.ConditionProgressing, v1alpha1.ConditionUpgrading} {
			cond := meta.FindStatusCondition(c.Status.Conditions, t)
			Expect(cond.Reason).To(Equal("WaitingForRun"), t)
			Expect(cond.Message).To(ContainSubstring(b), t)
		}

		complete(jobsOf(b)[0])
		reconcileBackup(b)
		setRevision("rev-2")
		reconcileCluster()
		Expect(getCluster().Status.ScaleDown).NotTo(BeNil(), "it goes on once the run is over")
		Expect(meta.FindStatusCondition(getCluster().Status.Conditions, v1alpha1.ConditionProgressing).Reason).To(Equal("ScalingDown"))

		By("and a run waits for the scale-down")
		next := createBackup("next", nil)
		reconcileBackup(next)
		Expect(getBackup(next).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(next).Reason).To(Equal("WaitingForScaleDown"))
	})

	It("starts no upgrade when a run claims the cluster during the reconcile", func() {
		startCluster("a")
		setRevision("rev-2")
		hooked := &claimDuringStatus{Fake: fake, claim: func() {
			Expect(br.claimRun(bg, getCluster(), v1alpha1.RunRef{Kind: kindBackup, Name: "x", UID: "x"})).To(BeTrue())
		}}
		cr.Arcade = func(_, _ string) arcade.ArcadeClient { return hooked }
		reconcileCluster()
		Expect(getCluster().Status.Upgrade).To(BeNil())
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())
	})

	// pauseUpgrade drives the cluster into an upgrade that paused on its first pod.
	pauseUpgrade := func() {
		GinkgoHelper()
		setRevision("rev-2")
		reconcileCluster()
		Expect(getCluster().Status.Upgrade).NotTo(BeNil())
		c := getCluster()
		c.Status.Upgrade.Step = stepTransferLeader
		c.Status.Upgrade.CurrentPod = member(0)
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		now = now.Add(time.Hour)
		reconcileCluster()
		Expect(paused(getCluster())).To(BeTrue())
	}
	resume := func() {
		GinkgoHelper()
		c := getCluster()
		c.Annotations = map[string]string{AnnotationResumeUpgrade: annotationOn}
		Expect(k8sClient.Update(bg, c)).To(Succeed())
	}

	It("waits for an active upgrade but not for a paused one, and a resumed upgrade waits for the run", func() {
		startCluster("a")
		setRevision("rev-2")
		reconcileCluster()
		Expect(getCluster().Status.Upgrade).NotTo(BeNil())
		b := createBackup("up", nil)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(b).Reason).To(Equal("WaitingForUpgrade"))

		pauseUpgrade()
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		reconcileCluster()
		Expect(paused(getCluster())).To(BeTrue(), "an upgrade nobody resumed stays paused")

		By("the resume annotation is kept until the run is over")
		resume()
		calls := len(fake.CallsSnapshot())
		reconcileCluster()
		c := getCluster()
		cond := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading)
		Expect(cond.Reason).To(Equal("WaitingForRun"))
		Expect(cond.Message).To(ContainSubstring(b))
		Expect(c.Annotations).To(HaveKey(AnnotationResumeUpgrade))
		Expect(fake.CallsSnapshot()).To(HaveLen(calls), "no leadership transfer")

		complete(jobsOf(b)[0])
		reconcileBackup(b)
		reconcileCluster()
		c = getCluster()
		Expect(c.Annotations).NotTo(HaveKey(AnnotationResumeUpgrade))
		Expect(meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionUpgrading).Reason).NotTo(BeElementOf("Paused", "WaitingForRun"))
	})

	It("does not act on a resumed upgrade when a run claims the cluster during the reconcile", func() {
		startCluster("a")
		pauseUpgrade()
		resume()
		// Two upgraded followers would let the transfer go ahead.
		for i := 1; i < 3; i++ {
			p := &corev1.Pod{}
			Expect(k8sClient.Get(bg, nsName(member(i)), p)).To(Succeed())
			p.Labels[revisionLabel] = "rev-2"
			Expect(k8sClient.Update(bg, p)).To(Succeed())
		}
		hooked := &claimDuringStatus{Fake: fake, claim: func() {
			Expect(br.claimRun(bg, getCluster(), v1alpha1.RunRef{Kind: kindBackup, Name: "x", UID: "x"})).To(BeTrue())
		}}
		cr.Arcade = func(_, _ string) arcade.ArcadeClient { return hooked }
		reconcileCluster()
		Expect(fake.CallsSnapshot()).NotTo(ContainElement(HavePrefix("transfer:")))
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())
		Expect(getCluster().Annotations).To(HaveKey(AnnotationResumeUpgrade))
	})

	It("stops the Job of a deleted run and releases the claim only when the pod is gone", func() {
		startCluster("a")
		b := createBackup("del", nil)
		reconcileBackup(b)
		p := startPod(jobsOf(b)[0], running)
		Expect(k8sClient.Delete(bg, getBackup(b))).To(Succeed())
		reconcileBackup(b)
		j := jobsOf(b)[0]
		Expect(j.DeletionTimestamp).NotTo(BeNil())
		Expect(succeeded(b).Message).To(ContainSubstring("waiting for pod " + p.Name))
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())

		removeJob(j)
		reconcileBackup(b)
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil(), "the pod still cleans up")
		Expect(backupGone(b)).To(BeFalse())

		removePod(p)
		events()
		reconcileBackup(b)
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(backupGone(b)).To(BeTrue())
		// The server finishes an archive it had begun, after the worker is gone, and no status is left to say so.
		Expect(events()).To(And(ContainSubstring("Cancelled"), ContainSubstring("may be left on the database pods")))
	})

	It("lets a run go that is deleted while it is Pending", func() {
		startCluster("a")
		first := createBackup("first", nil)
		reconcileBackup(first)
		b := createBackup("waits", nil)
		reconcileBackup(b)
		Expect(k8sClient.Delete(bg, getBackup(b))).To(Succeed())
		reconcileBackup(b)
		Expect(backupGone(b)).To(BeTrue())
		Expect(getCluster().Status.ActiveRun.Name).To(Equal(first))
	})

	It("releases a claim whose run no longer exists", func() {
		startCluster("a")
		b := createBackup("ghost", nil)
		reconcileBackup(b)
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())

		By("another object has the name now")
		c := getCluster()
		c.Status.ActiveRun.UID = "an-older-uid"
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).To(BeNil())

		By("there is none")
		c = getCluster()
		c.Status.ActiveRun = &v1alpha1.RunRef{Kind: kindBackup, Name: "nobody", UID: "x"}
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).To(BeNil())

		By("the run that lost its claim fails instead of working beside another one")
		reconcileBackup(b)
		removeJob(jobsOf(b)[0])
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(b).Reason).To(Equal("ClaimLost"))
	})

	It("ends a run by its timeout, names why the pod did not start, and releases the claim after the pod is gone", func() {
		startCluster(numbered(12)...)
		b := createBackup("slow", func(b *v1alpha1.ArcadeDBBackup) { b.Spec.Timeout = metav1.Duration{Duration: time.Hour} })
		reconcileBackup(b)
		p := startPod(jobsOf(b)[0], corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "no such image"}})
		now = start.Add(time.Hour + 30*time.Second)
		reconcileBackup(b)
		Expect(jobsOf(b)[0].DeletionTimestamp).To(BeNil(), "the worker stops itself and reports first")
		now = start.Add(time.Hour + 61*time.Second)
		reconcileBackup(b)
		Expect(jobsOf(b)[0].DeletionTimestamp).NotTo(BeNil())
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())

		removePod(p)
		removeJob(jobsOf(b)[0])
		reconcileBackup(b)
		got := getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(b).Reason).To(Equal("TimedOut"))
		Expect(succeeded(b).Message).To(ContainSubstring("ImagePullBackOff"))
		Expect(succeeded(b).Message).NotTo(ContainSubstring("waiting for"))
		for _, res := range got.Status.Databases {
			Expect(res.Result).To(Equal(v1alpha1.ResultFailed))
			Expect(res.Message).To(ContainSubstring("timeout"))
		}
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	Describe("a worker that does not start", func() {
		creating := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: containerCreating}}
		// The Job gets its creation time from the API server, so the clock has to be near it.
		BeforeEach(func() { now = time.Now().Truncate(time.Second) })
		// tooLate moves the clock just past the time the worker of the Job has to start.
		tooLate := func(j batchv1.Job) { now = j.CreationTimestamp.Add(15*time.Minute + time.Second) }
		// begin starts a backup and returns it with its first Job.
		begin := func(databases ...string) (string, batchv1.Job) {
			GinkgoHelper()
			startCluster(databases...)
			b := createBackup("stuck", nil)
			reconcileBackup(b)
			return b, jobsOf(b)[0]
		}

		It("ends the run after 15 minutes, names the Secrets, and releases the claim once the pod is gone", func() {
			b, j := begin(numbered(12)...)
			p := startPod(j, creating)
			now = j.CreationTimestamp.Add(15 * time.Minute)
			reconcileBackup(b)
			Expect(jobsOf(b)[0].DeletionTimestamp).To(BeNil())
			Expect(succeeded(b).Message).To(And(ContainSubstring("s3-creds"), ContainSubstring(name+"-root")))

			tooLate(j)
			reconcileBackup(b)
			Expect(jobsOf(b)[0].DeletionTimestamp).NotTo(BeNil())
			Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
			Expect(getCluster().Status.ActiveRun).NotTo(BeNil(), "the pod is still there")

			By("the operator restarts in between")
			br = newBackupReconciler()
			removeJob(j)
			reconcileBackup(b)
			Expect(getCluster().Status.ActiveRun).NotTo(BeNil(), "the pod is still there")
			removePod(p)
			br = newBackupReconciler()
			events()
			reconcileBackup(b)

			got := getBackup(b)
			Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
			Expect(got.Status.Databases).To(HaveLen(12))
			for _, res := range got.Status.Databases {
				Expect(res.Result).To(Equal(v1alpha1.ResultFailed), "the next Job could not start either")
				Expect(res.Message).To(ContainSubstring("s3-creds"))
			}
			Expect(succeeded(b).Reason).To(Equal("WorkerNotStarted"))
			Expect(succeeded(b).Message).To(And(ContainSubstring("within 15m0s"), ContainSubstring("s3-creds")))
			Expect(succeeded(b).Message).NotTo(ContainSubstring("waiting for"))
			Expect(events()).To(And(ContainSubstring("Warning Failed WorkerNotStarted"), ContainSubstring("s3-creds")))
			Expect(jobsOf(b)).To(BeEmpty(), "no second Job was created")
			Expect(getCluster().Status.ActiveRun).To(BeNil())
		})

		DescribeTable("gives the reason Kubernetes has",
			func(pod func(j batchv1.Job), parts ...string) {
				b, j := begin("a")
				pod(j)
				tooLate(j)
				reconcileBackup(b)
				Expect(jobsOf(b)[0].DeletionTimestamp).NotTo(BeNil())
				Expect(succeeded(b).Reason).To(Equal("WorkerNotStarted"))
				for _, part := range parts {
					Expect(succeeded(b).Message).To(ContainSubstring(part))
				}
			},
			Entry("an image that cannot be pulled", func(j batchv1.Job) {
				startPod(j, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "no pull secret"}})
			}, "ImagePullBackOff", "no pull secret"),
			Entry("no node for the pod", func(j batchv1.Job) {
				p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: j.Name + "-pod", Namespace: testNamespace, Labels: j.Spec.Template.Labels},
					Spec: j.Spec.Template.Spec}
				Expect(k8sClient.Create(bg, p)).To(Succeed())
				p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
					Reason: "Unschedulable", Message: "3 nodes had untolerated taints"}}
				Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
			}, "Unschedulable", "untolerated taints"),
			Entry("no pod at all", func(j batchv1.Job) {
				// What the Job controller writes when it sees a Job, before it creates a pod.
				at := metav1.NewTime(now)
				j.Status.StartTime, j.Status.UncountedTerminatedPods = &at, &batchv1.UncountedTerminatedPods{}
				Expect(k8sClient.Status().Update(bg, &j)).To(Succeed())
			}, "no pod", "quota", "ServiceAccount default"),
		)

		DescribeTable("leaves alone a worker that has started, or that nobody can see",
			func(change func(p *corev1.Pod)) {
				b, j := begin("a")
				p := startPod(j, creating)
				change(p)
				Expect(k8sClient.Status().Update(bg, p)).To(Succeed())
				for _, after := range []time.Duration{15*time.Minute + time.Second, 11 * time.Hour} {
					now = j.CreationTimestamp.Add(after)
					reconcileBackup(b)
					Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
					Expect(succeeded(b).Reason).To(Equal("JobRunning"))
					Expect(getBackup(b).Status.Databases[0].Result).To(BeEmpty())
				}
				Expect(jobsOf(b)[0].DeletionTimestamp).To(BeNil())
			},
			Entry("it runs", func(p *corev1.Pod) {
				p.Status.Phase, p.Status.ContainerStatuses[0].State = corev1.PodRunning, running
			}),
			Entry("it waits to run again", func(p *corev1.Pod) { p.Status.ContainerStatuses[0].RestartCount = 1 }),
			Entry("it ended before", func(p *corev1.Pod) {
				p.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137}}
			}),
			Entry("its node never reported it", func(p *corev1.Pod) { p.Status.ContainerStatuses = nil }),
			Entry("its state is unknown", func(p *corev1.Pod) { p.Status.Phase = corev1.PodUnknown }),
			Entry("its node is lost and it is evicted", func(p *corev1.Pod) {
				Expect(k8sClient.Delete(bg, p)).To(Succeed())
				Expect(k8sClient.Get(bg, client.ObjectKeyFromObject(p), p)).To(Succeed())
			}),
		)

		It("does not take a Job whose pod vanished for one that never had any", func() {
			b, j := begin("a")
			at := metav1.NewTime(now)
			j.Status.StartTime, j.Status.Active = &at, 1
			Expect(k8sClient.Status().Update(bg, &j)).To(Succeed())
			tooLate(j)
			reconcileBackup(b)
			Expect(jobsOf(b)[0].DeletionTimestamp).To(BeNil())
			Expect(succeeded(b).Reason).To(Equal("JobRunning"))
		})

		It("takes the report of a worker that ended, however late it is read", func() {
			b, j := begin("a")
			complete(j)
			tooLate(j)
			reconcileBackup(b)
			Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		})

		It("keeps what earlier Jobs stored, and gives each Job its own 15 minutes", func() {
			b, first := begin(numbered(25)...)
			startPod(first, running)
			now = now.Add(time.Hour)
			reconcileBackup(b)
			Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
			p := &corev1.Pod{}
			Expect(k8sClient.Get(bg, nsName(first.Name+"-pod"), p)).To(Succeed())
			setPodState(p, ended(reportFor(assigned(first), 25).Encode()))
			reconcileBackup(b)
			Expect(jobsOf(b)).To(HaveLen(2))
			second := jobsOf(b)[1]

			stuck := startPod(second, creating)
			tooLate(second)
			reconcileBackup(b)
			Expect(jobsOf(b)).To(HaveLen(2), "no third Job")
			removePod(stuck)
			// Without a Job controller the first one never got the condition that it is complete, so it is stopped too.
			for _, j := range jobsOf(b) {
				removeJob(j)
			}
			reconcileBackup(b)
			got := getBackup(b)
			Expect(got.Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
			for i, res := range got.Status.Databases {
				if i < 10 {
					Expect(res.Result).To(Equal(v1alpha1.ResultSucceeded), res.Name)
				} else {
					Expect(res.Result).To(Equal(v1alpha1.ResultFailed), res.Name)
				}
			}
			Expect(succeeded(b).Reason).To(Equal("WorkerNotStarted"))
			Expect(succeeded(b).Message).To(ContainSubstring("15 of 25 databases failed"))
			Expect(getCluster().Status.ActiveRun).To(BeNil())
		})

		It("reports nothing as stored when the worker starts at the moment it is given up", func() {
			b, j := begin("a")
			p := startPod(j, creating)
			tooLate(j)
			br.Client = interceptor.NewClient(k8sClientWithWatch(), interceptor.Funcs{
				Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					setPodState(p, running)
					return cl.Delete(ctx, obj, opts...)
				},
			})
			reconcileBackup(b)
			Expect(getCluster().Status.ActiveRun).NotTo(BeNil(), "the worker still cleans up")
			removeJob(jobsOf(b)[0])
			reconcileBackup(b)
			Expect(getCluster().Status.ActiveRun).NotTo(BeNil(), "the worker still cleans up")

			By("it was done before it was told to stop")
			setPodState(p, ended(reportFor([]string{"a"}, 1).Encode()))
			reconcileBackup(b)
			got := getBackup(b)
			Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
			Expect(got.Status.Databases[0].Key).To(BeEmpty())
			Expect(succeeded(b).Message).To(ContainSubstring("if it started after all, an archive of this run may be left"))
			Expect(getCluster().Status.ActiveRun).To(BeNil())
		})
	})

	hourly := func(b *v1alpha1.ArcadeDBBackup) { b.Spec.Timeout = metav1.Duration{Duration: time.Hour} }
	// waitsFor expects the claim to be held, and the condition to name the pod, its node and the way out.
	waitsFor := func(b string, p *corev1.Pod) {
		GinkgoHelper()
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil())
		Expect(succeeded(b).Message).To(ContainSubstring("pod " + p.Name + " on node " + testNode))
		Expect(succeeded(b).Message).To(ContainSubstring("force-deleting the pod ends the wait"))
		Expect(strings.Count(succeeded(b).Message, "force-deleting")).To(Equal(1), "the note does not pile up")
	}

	It("releases the claim of a run that timed out when its pod on a lost node never ends", func() {
		startCluster("a", "b")
		b := createBackup("lostnode", hourly)
		reconcileBackup(b)
		p := startPod(jobsOf(b)[0], running)
		for _, after := range []time.Duration{61 * time.Second, 119 * time.Second} {
			now = start.Add(time.Hour + after)
			reconcileBackup(b)
			Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
			waitsFor(b, p)
		}

		now = start.Add(time.Hour + 2*time.Minute)
		reconcileBackup(b)
		got := getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(b).Reason).To(Equal("TimedOut"))
		Expect(succeeded(b).Message).To(ContainSubstring("pod " + p.Name + " on node " + testNode + " did not"))
		Expect(succeeded(b).Message).To(ContainSubstring("may be left on the database pods"))
		Expect(succeeded(b).Message).NotTo(ContainSubstring("waiting for"))
		for _, res := range got.Status.Databases {
			Expect(res.Result).To(Equal(v1alpha1.ResultFailed))
		}
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(got.Finalizers).To(BeEmpty())
	})

	It("lets a deleted run go when its pod on a lost node never ends", func() {
		startCluster("a")
		b := createBackup("lostdel", hourly)
		reconcileBackup(b)
		p := startPod(jobsOf(b)[0], running)
		now = start.Add(10 * time.Minute)
		Expect(k8sClient.Delete(bg, getBackup(b))).To(Succeed())
		for _, after := range []time.Duration{10 * time.Minute, time.Hour + 119*time.Second} {
			now = start.Add(after)
			reconcileBackup(b)
			Expect(backupGone(b)).To(BeFalse())
			waitsFor(b, p)
		}
		events()

		now = start.Add(time.Hour + 2*time.Minute)
		reconcileBackup(b)
		Expect(backupGone(b)).To(BeTrue())
		Expect(getCluster().Status.ActiveRun).To(BeNil())
		Expect(events()).To(And(ContainSubstring("Warning Cancelled"), ContainSubstring(p.Name), ContainSubstring("may be left on the database pods")))
	})

	It("ends the wait of a running backup for a pod on a lost node when the pod is deleted by force", func() {
		startCluster(numbered(11)...)
		b := createBackup("forced", hourly)
		reconcileBackup(b)
		p := startPod(jobsOf(b)[0], running)
		reconcileBackup(b)
		Expect(succeeded(b).Message).NotTo(ContainSubstring("force-deleting"), "a pod that just works needs no advice")

		By("the node is lost, and Kubernetes evicts the pod")
		Expect(k8sClient.Delete(bg, p)).To(Succeed())
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
		waitsFor(b, p)

		removePod(p)
		failJob(jobsOf(b)[0], "BackoffLimitExceeded")
		reconcileBackup(b)
		Expect(jobsOf(b)).To(HaveLen(2))
		Expect(getBackup(b).Status.Databases[0].Message).To(ContainSubstring("may be left"))
	})

	It("ends a run whose last Job is gone when its pod on a lost node never ends", func() {
		startCluster("a")
		b := createBackup("lostjob", hourly)
		reconcileBackup(b)
		j := jobsOf(b)[0]
		p := startPod(j, running)
		Expect(k8sClient.Delete(bg, &j, client.PropagationPolicy(metav1.DeletePropagationBackground))).To(Succeed())
		for _, after := range []time.Duration{time.Minute, time.Hour + 119*time.Second} {
			now = start.Add(after)
			reconcileBackup(b)
			Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
			waitsFor(b, p)
		}
		now = start.Add(time.Hour + 2*time.Minute)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(b).Message).To(ContainSubstring("may be left on the database pods"))
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	DescribeTable("lets a waiting change of the cluster go before the queued runs",
		func(change func(), started func(v1alpha1.ArcadeDBClusterStatus) bool, reason string) {
			startCluster("a")
			first := createBackup("first", nil)
			reconcileBackup(first)
			queued := []string{createBackup("second", nil), createBackup("third", nil)}
			change()
			reconcileCluster()
			Expect(started(getCluster().Status)).To(BeFalse())

			complete(jobsOf(first)[0])
			reconcileBackup(first)
			for _, b := range queued {
				reconcileBackup(b)
				Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhasePending))
				Expect(succeeded(b).Reason).To(Equal(reason))
			}
			Expect(getCluster().Status.ActiveRun).To(BeNil())
			reconcileCluster()
			Expect(started(getCluster().Status)).To(BeTrue())
		},
		Entry("an upgrade", func() { setRevision("rev-2") },
			func(st v1alpha1.ArcadeDBClusterStatus) bool { return st.Upgrade != nil }, "WaitingForUpgrade"),
		Entry("a scale-down", func() {
			c := getCluster()
			c.Spec.Replicas = 2
			Expect(k8sClient.Update(bg, c)).To(Succeed())
		}, func(st v1alpha1.ArcadeDBClusterStatus) bool { return st.ScaleDown != nil }, "WaitingForScaleDown"),
	)

	It("starts the next run when the change that waited is withdrawn", func() {
		startCluster("a")
		first := createBackup("first", nil)
		reconcileBackup(first)
		setRevision("rev-2")
		reconcileCluster()
		complete(jobsOf(first)[0])
		reconcileBackup(first)
		next := createBackup("next", nil)
		reconcileBackup(next)
		Expect(getBackup(next).Status.Phase).To(Equal(v1alpha1.PhasePending))
		setRevision("rev-1")
		reconcileCluster()
		reconcileBackup(next)
		Expect(getBackup(next).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
	})

	It("keeps the results of a Job that ended before the cluster was deleted", func() {
		startCluster(numbered(11)...)
		b := createBackup("results", nil)
		reconcileBackup(b)
		complete(jobsOf(b)[0])
		Expect(k8sClient.Delete(bg, getCluster())).To(Succeed())
		reconcileBackup(b)
		got := getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
		Expect(succeeded(b).Reason).To(Equal("ClusterNotFound"))
		for _, res := range got.Status.Databases[:10] {
			Expect(res.Result).To(Equal(v1alpha1.ResultSucceeded), res.Name)
		}
		Expect(got.Status.Databases[10].Result).To(Equal(v1alpha1.ResultFailed))
		Expect(jobsOf(b)).To(HaveLen(1))
	})

	It("gives the worker every member the cluster has or is about to have", func() {
		startCluster("a")
		membersFor := func(suffix string, replicas int32) map[string]string {
			GinkgoHelper()
			c := getCluster()
			c.Spec.Replicas = replicas
			Expect(k8sClient.Update(bg, c)).To(Succeed())
			c.Status.Members = c.Status.Members[:1]
			Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
			b := createBackup(suffix, nil)
			reconcileBackup(b)
			j := jobsOf(b)[0]
			complete(j)
			reconcileBackup(b)
			return configOf(j).Members
		}
		Expect(membersFor("up", 5)).To(HaveLen(5), "a scale-up that did not reach the StatefulSet yet")
		Expect(membersFor("down", 2)).To(Equal(map[string]string{member(0): member(0), member(1): member(1), member(2): member(2)}),
			"a scale-down that did not start yet")
	})

	It("releases the claim of a finished run that has no finalizer any more", func() {
		startCluster("a")
		b := createBackup("done", nil)
		reconcileBackup(b)
		ref := getCluster().Status.ActiveRun
		complete(jobsOf(b)[0])
		reconcileBackup(b)
		Expect(getBackup(b).Finalizers).To(BeEmpty())
		c := getCluster()
		c.Status.ActiveRun = ref
		Expect(k8sClient.Status().Update(bg, c)).To(Succeed())
		reconcileBackup(b)
		Expect(getCluster().Status.ActiveRun).NotTo(BeNil(), "the run does nothing any more")
		reconcileCluster()
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("keeps the results a worker reported at the deadline and starts no further Job", func() {
		startCluster(numbered(12)...)
		b := createBackup("late", func(b *v1alpha1.ArcadeDBBackup) { b.Spec.Timeout = metav1.Duration{Duration: time.Hour} })
		reconcileBackup(b)
		now = start.Add(time.Hour + 10*time.Second)
		complete(jobsOf(b)[0], "db09")
		reconcileBackup(b)
		Expect(jobsOf(b)).To(HaveLen(1))
		got := getBackup(b)
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhasePartiallyFailed))
		Expect(succeeded(b).Reason).To(Equal("TimedOut"))
		Expect(got.Status.Databases[0].Result).To(Equal(v1alpha1.ResultSucceeded))
		Expect(got.Status.Databases[11].Result).To(Equal(v1alpha1.ResultFailed))
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("says in the condition of a running backup what keeps its pod from starting", func() {
		startCluster("a")
		b := createBackup("why", nil)
		reconcileBackup(b)
		startPod(jobsOf(b)[0], corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: containerCreating}})
		reconcileBackup(b)
		Expect(succeeded(b).Reason).To(Equal("JobRunning"))
		Expect(succeeded(b).Message).To(ContainSubstring("Secret"))
	})

	It("leaves the pod template of the database unchanged when spec.backup is set", func() {
		startCluster("a")
		c := getCluster()
		c.Spec.Backup = nil
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		reconcileCluster()
		before, err := json.Marshal(getSts().Spec.Template)
		Expect(err).NotTo(HaveOccurred())
		generation := getSts().Generation
		c = getCluster()
		c.Spec.Backup = &v1alpha1.BackupDefaults{Destination: *destination()}
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		reconcileCluster()
		after, err := json.Marshal(getSts().Spec.Template)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(after)).To(Equal(string(before)))
		Expect(getSts().Generation).To(Equal(generation))
	})

	It("fails with a clear reason what can never start", func() {
		b := createBackup("nocluster", nil)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(b).Reason).To(Equal("ClusterNotFound"))

		startCluster()
		b = createBackup("empty", nil)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed), "no database is no success")
		Expect(succeeded(b).Reason).To(Equal("NoDatabases"))

		c := getCluster()
		c.Spec.Backup = nil
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		b = createBackup("nodest", nil)
		reconcileBackup(b)
		Expect(succeeded(b).Reason).To(Equal("NoDestination"))

		// The typed client leaves a zero timeout out, and the default would replace it.
		u := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": v1alpha1.SchemeGroupVersion.String(), "kind": kindBackup,
			"metadata": map[string]any{"name": name + "-zero", "namespace": testNamespace},
			"spec":     map[string]any{"clusterRef": name, "timeout": "0s"},
		}}
		Expect(k8sClient.Create(bg, u)).To(Succeed())
		negative := createBackup("negative", func(b *v1alpha1.ArcadeDBBackup) { b.Spec.Timeout = metav1.Duration{Duration: -time.Second} })
		for _, b := range []string{name + "-zero", negative} {
			reconcileBackup(b)
			Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
			Expect(succeeded(b).Reason).To(Equal("InvalidTimeout"))
			Expect(jobsOf(b)).To(BeEmpty())
		}
		Expect(getCluster().Status.ActiveRun).To(BeNil())
	})

	It("waits for a cluster that is not ready or does not answer", func() {
		startCluster("a")
		leader := fake.Members[member(0)]
		delete(fake.Members, member(0))
		reconcileCluster()
		b := createBackup("early", nil)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(b).Reason).To(Equal("ClusterNotReady"))

		fake.Members[member(0)] = leader
		reconcileCluster()
		fake.Script("ServerVersion", arcade.FakeStep{Err: errors.New("connection refused")})
		res := reconcileBackup(b)
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhasePending))
		Expect(succeeded(b).Message).To(ContainSubstring("connection refused"))
		Expect(getCluster().Status.ActiveRun).To(BeNil(), "a run that waits holds no claim")

		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseRunning))
	})

	It("keeps its destination when the default of the cluster changes", func() {
		startCluster(numbered(11)...)
		b := createBackup("fixed", nil)
		reconcileBackup(b)
		c := getCluster()
		c.Spec.Backup.Destination.Bucket = "elsewhere"
		Expect(k8sClient.Update(bg, c)).To(Succeed())
		complete(jobsOf(b)[0])
		reconcileBackup(b)
		Expect(configOf(jobsOf(b)[1]).S3.Bucket).To(Equal("bucket"))
	})

	It("ends a run whose cluster is gone", func() {
		startCluster("a")
		b := createBackup("orphan", nil)
		reconcileBackup(b)
		p := startPod(jobsOf(b)[0], running)
		Expect(k8sClient.Delete(bg, getCluster())).To(Succeed())
		reconcileBackup(b)
		removePod(p)
		removeJob(jobsOf(b)[0])
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseFailed))
		Expect(succeeded(b).Reason).To(Equal("ClusterNotFound"))
		Expect(getBackup(b).Finalizers).To(BeEmpty())
	})

	It("retries soon after a conflict and repeats nothing", func() {
		startCluster("a")
		b := createBackup("conflict", nil)
		for conflicts = 1; conflicts > 0; {
			res := reconcileBackup(b)
			Expect(res.RequeueAfter).To(Equal(requeueConflict))
		}
		reconcileBackup(b)
		Expect(jobsOf(b)).To(HaveLen(1))
		complete(jobsOf(b)[0])
		conflicts = 1
		reconcileBackup(b)
		reconcileBackup(b)
		Expect(getBackup(b).Status.Phase).To(Equal(v1alpha1.PhaseSucceeded))
		Expect(strings.Count(events(), "Normal Succeeded")).To(Equal(1))
	})
})

var _ = Describe("nextRun", func() {
	It("takes the oldest, then the first by name", func() {
		at := func(name string, sec int64) Run {
			return backupRun{&v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.Unix(sec, 0)}}}
		}
		Expect(nextRun([]Run{at("a", 3), at("c", 2), at("b", 2)}).Object().GetName()).To(Equal("b"))
		Expect(nextRun(nil)).To(BeNil())
	})
})

// k8sClientWithWatch is a client the interceptor can wrap.
func k8sClientWithWatch() client.WithWatch {
	GinkgoHelper()
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: k8sClient.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	return c
}

func okItems(names ...string) []worker.Item {
	items := make([]worker.Item, len(names))
	for i, n := range names {
		items[i] = worker.Item{Name: n, Result: v1alpha1.ResultSucceeded, Size: 1, SHA256: "x"}
	}
	return items
}

// claimDuringStatus lets a run claim the cluster after the reconciler read it and before it acts.
type claimDuringStatus struct {
	*arcade.Fake
	claim func()
	once  bool
}

func (c *claimDuringStatus) Status(ctx context.Context, endpoint string) (*arcade.Member, error) {
	c.Lock()
	first := !c.once
	c.once = true
	c.Unlock()
	if first {
		func() {
			defer GinkgoRecover()
			c.claim()
		}()
	}
	return c.Fake.Status(ctx, endpoint)
}
