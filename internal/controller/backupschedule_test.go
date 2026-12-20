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
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
)

const (
	hourly          = "0 * * * *"
	otherCluster    = "other-cluster"
	metricSuccess   = "arcadedb_operator_backup_last_success_timestamp_seconds"
	metricDuration  = "arcadedb_operator_backup_duration_seconds"
	metricBytes     = "arcadedb_operator_backup_bytes"
	metricDatabases = "arcadedb_operator_backup_failed_databases"
)

// bornReader says that every schedule was created at born: the API server sets the real time, and the tests have their own.
type bornReader struct {
	client.Reader
	born time.Time
}

func (b bornReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := b.Reader.Get(ctx, key, obj, opts...)
	if s, ok := obj.(*v1alpha1.ArcadeDBBackupSchedule); ok && err == nil {
		s.CreationTimestamp = metav1.NewTime(b.born)
	}
	return err
}

// backupMetrics returns the values of the four backup metrics of a schedule, by "<metric> <cluster>".
func backupMetrics(schedule string) map[string]float64 {
	GinkgoHelper()
	families, err := metrics.Registry.Gather()
	Expect(err).NotTo(HaveOccurred())
	out := map[string]float64{}
	for _, f := range families {
		if !strings.HasPrefix(f.GetName(), "arcadedb_operator_backup_") {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			Expect(labels).To(HaveLen(3))
			if labels["namespace"] == testNamespace && labels["schedule"] == schedule {
				out[f.GetName()+" "+labels["cluster"]] = m.GetGauge().GetValue()
			}
		}
	}
	return out
}

var _ = Describe("ArcadeDBBackupSchedule", func() {
	var (
		name string // of the schedule and of the cluster
		rec  *record.FakeRecorder
		r    *ArcadeDBBackupScheduleReconciler
		cr   *ArcadeDBClusterReconciler
		now  time.Time
	)
	bg := context.Background()
	start := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	at := func(hour, minute int) time.Time { return time.Date(2026, 12, 19, hour, minute, 0, 0, time.UTC) }
	nsName := func(n string) types.NamespacedName { return types.NamespacedName{Namespace: testNamespace, Name: n} }

	// restart replaces the operator by a new process.
	restart := func() {
		r = &ArcadeDBBackupScheduleReconciler{
			Client: k8sClient, APIReader: bornReader{k8sClient, start}, Recorder: rec, Now: func() time.Time { return now },
		}
	}

	BeforeEach(func() {
		seq++
		name = fmt.Sprintf("sched-%d", seq)
		rec = record.NewFakeRecorder(1000)
		now = start
		restart()
		cr = &ArcadeDBClusterReconciler{
			Client: k8sClient, APIReader: k8sClient, Scheme: k8sClient.Scheme(), Recorder: rec,
			Arcade:   func(_, _ string) arcade.ArcadeClient { return arcade.NewFake() },
			Endpoint: func(c *v1alpha1.ArcadeDBCluster, i int32) string { return fmt.Sprintf("%s-%d", c.Name, i) },
			Now:      func() time.Time { return now },
		}
	})

	get := func(n string) *v1alpha1.ArcadeDBBackupSchedule {
		GinkgoHelper()
		s := &v1alpha1.ArcadeDBBackupSchedule{}
		Expect(k8sClient.Get(bg, nsName(n), s)).To(Succeed())
		return s
	}
	create := func(n string, mutate func(*v1alpha1.ArcadeDBBackupSchedule)) *v1alpha1.ArcadeDBBackupSchedule {
		GinkgoHelper()
		s := &v1alpha1.ArcadeDBBackupSchedule{
			ObjectMeta: metav1.ObjectMeta{Name: n, Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBBackupScheduleSpec{Schedule: hourly, Template: v1alpha1.ArcadeDBBackupSpec{
				ClusterRef: name, Databases: []string{"a", "b"},
				Destination: &v1alpha1.S3Destination{Bucket: "bucket", CredentialsSecretRef: "s3-creds"},
				Timeout:     metav1.Duration{Duration: time.Hour},
			}},
		}
		if mutate != nil {
			mutate(s)
		}
		Expect(k8sClient.Create(bg, s)).To(Succeed())
		DeferCleanup(func() { Expect(client.IgnoreNotFound(k8sClient.Delete(bg, s))).To(Succeed()) })
		return s
	}
	edit := func(n string, mutate func(*v1alpha1.ArcadeDBBackupSchedule)) {
		GinkgoHelper()
		s := get(n)
		mutate(s)
		Expect(k8sClient.Update(bg, s)).To(Succeed())
	}
	run := func(n string) reconcile.Result {
		GinkgoHelper()
		res, err := r.Reconcile(bg, reconcile.Request{NamespacedName: nsName(n)})
		Expect(err).NotTo(HaveOccurred())
		return res
	}
	// runAt moves the clock and reconciles the schedule.
	runAt := func(t time.Time) reconcile.Result {
		GinkgoHelper()
		now = t
		return run(name)
	}
	backupsOf := func(n string) []string {
		GinkgoHelper()
		list := &v1alpha1.ArcadeDBBackupList{}
		Expect(k8sClient.List(bg, list, client.InNamespace(testNamespace))).To(Succeed())
		out := []string{}
		for _, b := range list.Items {
			if ref := metav1.GetControllerOf(&b); ref != nil && ref.Name == n {
				out = append(out, b.Name)
			}
		}
		slices.Sort(out)
		return out
	}
	due := func(t time.Time) string { return fmt.Sprintf("%s-%d", name, t.Unix()/60) }
	// finish does the part of the backup controller: the run started when it was due and ends now.
	finish := func(t time.Time, phase string, failing ...string) {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{}
		Expect(k8sClient.Get(bg, nsName(due(t)), b)).To(Succeed())
		started, ended := metav1.NewTime(t), metav1.NewTime(now)
		b.Status.Phase, b.Status.StartTime, b.Status.EndTime = phase, &started, &ended
		for _, db := range b.Spec.Databases {
			res := v1alpha1.DatabaseResult{Name: db, Result: v1alpha1.ResultSucceeded, Size: 100}
			if slices.Contains(failing, db) {
				res = v1alpha1.DatabaseResult{Name: db, Result: v1alpha1.ResultFailed}
			}
			b.Status.Databases = append(b.Status.Databases, res)
		}
		Expect(k8sClient.Status().Update(bg, b)).To(Succeed())
	}
	scheduled := func() *metav1.Condition {
		GinkgoHelper()
		cond := meta.FindStatusCondition(get(name).Status.Conditions, v1alpha1.ConditionScheduled)
		Expect(cond).NotTo(BeNil())
		return cond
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
	skips := func() int {
		n := 0
		for _, e := range events() {
			if strings.Contains(e, reasonSkipped) {
				n++
			}
		}
		return n
	}

	It("creates one backup per due time, owned, labelled and with the spec of the template", func() {
		s := create(name, nil)
		Expect(runAt(at(10, 30)).RequeueAfter).To(Equal(30 * time.Minute))
		Expect(backupsOf(name)).To(BeEmpty())
		Expect(scheduled().Status).To(Equal(metav1.ConditionTrue))
		Expect(scheduled().Message).To(ContainSubstring("2026-12-19T11:00:00Z"))

		Expect(runAt(at(11, 0)).RequeueAfter).To(Equal(time.Hour))
		Expect(backupsOf(name)).To(Equal([]string{due(at(11, 0))}))
		b := &v1alpha1.ArcadeDBBackup{}
		Expect(k8sClient.Get(bg, nsName(due(at(11, 0))), b)).To(Succeed())
		Expect(b.Spec).To(Equal(s.Spec.Template))
		Expect(b.Labels).To(Equal(map[string]string{clusterLabel: name, scheduleLabel: name}))
		Expect(metav1.IsControlledBy(b, s)).To(BeTrue(), "garbage collection deletes it with the schedule")
		st := get(name).Status
		Expect(st.LastScheduleTime.Time).To(BeTemporally("==", at(11, 0)))
		Expect(st.Active).To(Equal(&v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}))

		By("another reconcile, and a restart, do not repeat it")
		runAt(at(11, 1))
		restart()
		runAt(at(11, 2))
		Expect(backupsOf(name)).To(HaveLen(1))
		Expect(skips()).To(BeZero())

		By("the next due time gets its own")
		finish(at(11, 0), v1alpha1.PhaseSucceeded)
		runAt(at(11, 10))
		Expect(get(name).Status.Active).To(BeNil())
		runAt(at(12, 0))
		Expect(backupsOf(name)).To(Equal([]string{due(at(11, 0)), due(at(12, 0))}))
	})

	It("finds the backup it created when it stopped before it wrote that down", func() {
		create(name, nil)
		lost := errors.New("the operator died")
		r.Client = interceptor.NewClient(watchClient(), interceptor.Funcs{
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return lost
			},
		})
		now = at(11, 0)
		_, err := r.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(MatchError(lost))
		Expect(backupsOf(name)).To(HaveLen(1))
		restart()
		runAt(at(11, 1))
		Expect(backupsOf(name)).To(HaveLen(1))
		Expect(get(name).Status.LastScheduleTime.Time).To(BeTemporally("==", at(11, 0)))
		Expect(get(name).Status.LastSkippedTime).To(BeNil(), "its own run does not stand in its way")
		Expect(skips()).To(BeZero())
	})

	It("requeues without an error after a conflict", func() {
		create(name, nil)
		r.Client = interceptor.NewClient(watchClient(), interceptor.Funcs{
			SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, o client.Object, _ ...client.SubResourceUpdateOption) error {
				return apierrors.NewConflict(v1alpha1.SchemeGroupVersion.WithResource("arcadedbbackupschedules").GroupResource(), o.GetName(), errors.New("changed"))
			},
		})
		Expect(runAt(at(10, 30)).RequeueAfter).To(Equal(requeueConflict))
	})

	It("runs only the latest missed time after a downtime, and none from before its creation", func() {
		create(name, nil)
		runAt(at(15, 20))
		Expect(backupsOf(name)).To(Equal([]string{due(at(15, 0))}))
		runAt(at(15, 30))
		Expect(backupsOf(name)).To(HaveLen(1))

		other := name + "-new"
		create(other, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = "0 9 * * *" })
		run(other)
		Expect(backupsOf(other)).To(BeEmpty(), "09:00 was before the creation")
	})

	It("skips a due time while its previous run is active, with one Event, and does not run it later", func() {
		create(name, nil)
		other := name + "-other"
		create(other, nil)
		manual := &v1alpha1.ArcadeDBBackup{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-manual", Namespace: testNamespace, Labels: map[string]string{scheduleLabel: name}},
			Spec:       v1alpha1.ArcadeDBBackupSpec{ClusterRef: name},
		}
		Expect(k8sClient.Create(bg, manual)).To(Succeed())
		runAt(at(11, 0))
		run(other)
		Expect(backupsOf(name)).To(HaveLen(1), "a manual backup does not hold up a schedule")
		Expect(backupsOf(other)).To(HaveLen(1), "nor does another schedule")
		Expect(skips()).To(BeZero())

		By("a Pending run counts as active")
		Expect(runAt(at(12, 0)).RequeueAfter).To(Equal(time.Hour))
		restart()
		runAt(at(12, 1))
		Expect(skips()).To(Equal(1))
		Expect(backupsOf(name)).To(HaveLen(1))
		Expect(get(name).Status.LastSkippedTime.Time).To(BeTemporally("==", at(12, 0)))
		Expect(get(name).Status.LastScheduleTime.Time).To(BeTemporally("==", at(11, 0)))

		By("the end of the run does not bring the skipped time back")
		now = at(12, 10)
		finish(at(11, 0), v1alpha1.PhaseSucceeded)
		runAt(at(12, 11))
		Expect(backupsOf(name)).To(HaveLen(1))
		runAt(at(13, 0))
		Expect(backupsOf(name)).To(Equal([]string{due(at(11, 0)), due(at(13, 0))}))
		Expect(skips()).To(BeZero())
	})

	It("starts nothing while suspended and forgets those times when it is resumed", func() {
		create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = true })
		Expect(runAt(at(11, 0)).RequeueAfter).To(BeZero())
		Expect(scheduled().Reason).To(Equal(reasonSuspended))
		Expect(scheduled().Status).To(Equal(metav1.ConditionFalse))
		runAt(at(12, 0))
		edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = false })
		Expect(runAt(at(12, 30)).RequeueAfter).To(Equal(30 * time.Minute))
		Expect(backupsOf(name)).To(BeEmpty())
		runAt(at(13, 0))
		Expect(backupsOf(name)).To(Equal([]string{due(at(13, 0))}))

		By("a suspended schedule still follows the run that is under way")
		edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = true })
		now = at(13, 10)
		finish(at(13, 0), v1alpha1.PhaseSucceeded)
		runAt(at(13, 11))
		Expect(get(name).Status.Active).To(BeNil())
		Expect(get(name).Status.LastSuccessfulTime.Time).To(BeTemporally("==", at(13, 10)))
	})

	It("uses the time zone", func() {
		create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) {
			s.Spec.Schedule, s.Spec.TimeZone = "30 6 * * *", newYork
		})
		Expect(runAt(at(11, 0)).RequeueAfter).To(Equal(30 * time.Minute))
		runAt(at(11, 30))
		Expect(backupsOf(name)).To(Equal([]string{due(at(11, 30))}))
	})

	DescribeTable("says what is wrong with the spec, starts nothing, and recovers",
		func(expression, zone, reason string) {
			create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule, s.Spec.TimeZone = expression, zone })
			Expect(runAt(at(11, 0))).To(Equal(reconcile.Result{}), "only a change of the spec can help")
			Expect(scheduled().Status).To(Equal(metav1.ConditionFalse))
			Expect(scheduled().Reason).To(Equal(reason))
			Expect(backupsOf(name)).To(BeEmpty())

			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule, s.Spec.TimeZone = hourly, "" })
			runAt(at(12, 30))
			Expect(scheduled().Status).To(Equal(metav1.ConditionTrue))
			Expect(backupsOf(name)).To(BeEmpty(), "12:00 was before the correction")
			runAt(at(13, 0))
			Expect(backupsOf(name)).To(HaveLen(1))
		},
		Entry("not a cron expression", "soon", "", reasonInvalidSchedule),
		Entry("a time zone in the expression", "TZ=UTC 0 * * * *", "", reasonInvalidSchedule),
		Entry("30 February", "0 0 30 2 *", "", reasonInvalidSchedule),
		Entry("an unknown time zone", hourly, noZone, reasonInvalidTimeZone),
	)

	It("does not run a time that was due only by a new expression", func() {
		create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = "0 20 * * *" })
		runAt(at(10, 10))
		edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = "15 * * * *" })
		runAt(at(11, 20))
		Expect(backupsOf(name)).To(BeEmpty())
		runAt(at(12, 15))
		Expect(backupsOf(name)).To(Equal([]string{due(at(12, 15))}))
	})

	It("does not adopt a backup of somebody else that has the name", func() {
		create(name, nil)
		foreign := &v1alpha1.ArcadeDBBackup{
			ObjectMeta: metav1.ObjectMeta{Name: due(at(11, 0)), Namespace: testNamespace},
			Spec:       v1alpha1.ArcadeDBBackupSpec{ClusterRef: name},
		}
		Expect(k8sClient.Create(bg, foreign)).To(Succeed())
		Expect(runAt(at(11, 0)).RequeueAfter).To(BeNumerically("<=", time.Minute))
		Expect(scheduled().Status).To(Equal(metav1.ConditionFalse))
		Expect(scheduled().Reason).To(Equal(reasonNameTaken))
		Expect(scheduled().Message).To(ContainSubstring(foreign.Name))
		Expect(backupsOf(name)).To(BeEmpty())
		Expect(get(name).Status.Active).To(BeNil())
		Expect(get(name).Status.LastScheduleTime).To(BeNil())

		runAt(at(12, 0))
		Expect(backupsOf(name)).To(Equal([]string{due(at(12, 0))}))
		Expect(scheduled().Status).To(Equal(metav1.ConditionTrue))
	})

	It("keeps the newest finished backups, successful and failed apart, and deletes nothing else", func() {
		two, one := int32(2), int32(1)
		create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) {
			s.Spec.SuccessfulHistoryLimit, s.Spec.FailedHistoryLimit = &two, &one
		})
		manual := &v1alpha1.ArcadeDBBackup{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-manual", Namespace: testNamespace, Labels: map[string]string{scheduleLabel: name}},
			Spec:       v1alpha1.ArcadeDBBackupSpec{ClusterRef: name},
		}
		Expect(k8sClient.Create(bg, manual)).To(Succeed())
		manual.Status.Phase = v1alpha1.PhaseSucceeded
		Expect(k8sClient.Status().Update(bg, manual)).To(Succeed())

		phases := []string{v1alpha1.PhaseFailed, v1alpha1.PhaseSucceeded, v1alpha1.PhasePartiallyFailed,
			v1alpha1.PhaseSucceeded, v1alpha1.PhaseSucceeded}
		for i, phase := range phases {
			runAt(at(11+i, 0))
			now = at(11+i, 10)
			finish(at(11+i, 0), phase)
		}
		runAt(at(16, 0))
		// 11 is a failure older than 13; 12 is the third success. 16 is active and counts for neither.
		Expect(backupsOf(name)).To(Equal([]string{due(at(13, 0)), due(at(14, 0)), due(at(15, 0)), due(at(16, 0))}))
		Expect(k8sClient.Get(bg, client.ObjectKeyFromObject(manual), manual)).To(Succeed())
	})

	It("publishes the metrics from the status, also with no history and after a restart, and removes them", func() {
		zero := int32(0)
		create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) {
			s.Spec.SuccessfulHistoryLimit, s.Spec.FailedHistoryLimit = &zero, &zero
		})
		runAt(at(11, 0))
		Expect(backupMetrics(name)).To(BeEmpty(), "nothing has finished")
		now = at(11, 5)
		finish(at(11, 0), v1alpha1.PhaseSucceeded)
		runAt(at(11, 6))
		Expect(backupsOf(name)).To(BeEmpty())
		Expect(backupMetrics(name)).To(Equal(map[string]float64{
			metricSuccess + " " + name: float64(at(11, 5).Unix()), metricDuration + " " + name: 300,
			metricBytes + " " + name: 200, metricDatabases + " " + name: 0,
		}))

		runAt(at(12, 0))
		now = at(12, 1)
		finish(at(12, 0), v1alpha1.PhasePartiallyFailed, "b")
		runAt(at(12, 2))
		Expect(backupsOf(name)).To(BeEmpty())
		want := map[string]float64{
			metricSuccess + " " + name: float64(at(11, 5).Unix()), metricDuration + " " + name: 60,
			metricBytes + " " + name: 100, metricDatabases + " " + name: 1,
		}
		Expect(backupMetrics(name)).To(Equal(want))

		By("a new process has them from the first reconcile on")
		dropBackupMetrics(testNamespace, name)
		Expect(backupMetrics(name)).To(BeEmpty())
		restart()
		runAt(at(12, 3))
		Expect(backupMetrics(name)).To(Equal(want))

		By("another cluster has no results yet")
		edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Template.ClusterRef = otherCluster })
		runAt(at(12, 4))
		Expect(backupMetrics(name)).To(BeEmpty())
		Expect(get(name).Status.LastRun).To(BeNil())
		Expect(get(name).Status.LastSuccessfulTime).To(BeNil())

		runAt(at(13, 0))
		now = at(13, 1)
		finish(at(13, 0), v1alpha1.PhaseSucceeded)
		runAt(at(13, 2))
		Expect(backupMetrics(name)).To(HaveLen(4))
		Expect(backupMetrics(name)).To(HaveKey(metricBytes + " " + otherCluster))

		Expect(k8sClient.Delete(bg, get(name))).To(Succeed())
		runAt(at(13, 3))
		Expect(backupMetrics(name)).To(BeEmpty())
	})

	// refuse ends a run the way the backup controller does before it has a list of databases.
	refuse := func(t time.Time) {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{}
		Expect(k8sClient.Get(bg, nsName(due(t)), b)).To(Succeed())
		ended := metav1.NewTime(now)
		b.Status.Phase, b.Status.EndTime = v1alpha1.PhaseFailed, &ended
		setSucceeded(backupRun{b}, metav1.ConditionFalse, reasonClusterNotFound, "no such cluster")
		Expect(k8sClient.Status().Update(bg, b)).To(Succeed())
	}

	It("publishes a run that failed before it had a list of databases as a failure, and a last success of 0", func() {
		create(name, nil)
		runAt(at(11, 0))
		Expect(backupMetrics(name)).To(BeEmpty(), "before the first finished run there is no series")
		refuse(at(11, 0))
		runAt(at(11, 1))
		Expect(backupMetrics(name)).To(Equal(map[string]float64{
			metricSuccess + " " + name: 0, metricDuration + " " + name: 0, metricBytes + " " + name: 0, metricDatabases + " " + name: 2,
		}))
		Expect(get(name).Status.LastRun.FailedDatabaseNames).To(Equal([]string{"a", "b"}))

		edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Template.Databases = nil })
		runAt(at(12, 0))
		refuse(at(12, 0))
		runAt(at(12, 1))
		Expect(backupMetrics(name)).To(HaveKeyWithValue(metricDatabases+" "+name, 1.0), "nobody knows how many, but not 0")

		runAt(at(13, 0))
		finish(at(13, 0), v1alpha1.PhaseSucceeded)
		runAt(at(13, 1))
		Expect(backupMetrics(name)).To(HaveKeyWithValue(metricSuccess+" "+name, float64(at(13, 0).Unix())))
		Expect(backupMetrics(name)).To(HaveKeyWithValue(metricDatabases+" "+name, 0.0))
	})

	It("goes on after the clock was ahead, without a second backup for one due time", func() {
		zero := int32(0)
		create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.SuccessfulHistoryLimit = &zero })
		runAt(at(11, 0))
		finish(at(11, 0), v1alpha1.PhaseSucceeded)
		runAt(at(11, 1))
		Expect(backupsOf(name)).To(BeEmpty())

		By("the clock jumps ahead by a year and a bit, and back")
		ahead := at(11, 0).AddDate(1, 0, 0)
		runAt(ahead)
		Expect(backupsOf(name)).To(Equal([]string{due(ahead)}))
		finish(ahead, v1alpha1.PhaseFailed, "a", "b")
		runAt(ahead.Add(time.Minute))
		Expect(runAt(at(11, 30)).RequeueAfter).To(Equal(30 * time.Minute))
		Expect(backupsOf(name)).To(Equal([]string{due(ahead)}), "11:00 ran before the jump")
		Expect(get(name).Status.LastRun.Phase).To(Equal(v1alpha1.PhaseFailed), "the failure is the last thing that is known")

		runAt(at(12, 0))
		Expect(backupsOf(name)).To(ConsistOf(due(at(12, 0)), due(ahead)))
		now = at(12, 5)
		finish(at(12, 0), v1alpha1.PhaseSucceeded)
		runAt(at(12, 6))
		Expect(get(name).Status.LastRun.Name).To(Equal(due(at(12, 0))))
		Expect(get(name).Status.LastSuccessfulTime.Time).To(BeTemporally("==", at(12, 5)))
		runAt(at(13, 0))
		Expect(backupsOf(name)).To(ConsistOf(due(at(13, 0)), due(ahead)))
	})

	It("does not repeat a due time the clock reaches again", func() {
		zero := int32(0)
		create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.SuccessfulHistoryLimit = &zero })
		runAt(at(14, 0))
		finish(at(14, 0), v1alpha1.PhaseSucceeded)
		runAt(at(14, 1))
		Expect(backupsOf(name)).To(BeEmpty())
		runAt(at(13, 30))
		runAt(at(14, 0))
		Expect(backupsOf(name)).To(BeEmpty())
		Expect(skips()).To(BeZero())
		runAt(at(15, 0))
		Expect(backupsOf(name)).To(Equal([]string{due(at(15, 0))}))
	})

	It("keeps the transition time of the condition while creating a backup keeps failing", func() {
		create(name, nil)
		refused := errors.New("quota exceeded")
		r.Client = interceptor.NewClient(watchClient(), interceptor.Funcs{
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return refused },
		})
		now = at(11, 0)
		_, err := r.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(MatchError(refused))
		Expect(scheduled().Reason).To(Equal(reasonCreateFailed))
		Expect(scheduled().Status).To(Equal(metav1.ConditionFalse))

		s := get(name)
		long := metav1.NewTime(start.AddDate(-1, 0, 0))
		s.Status.Conditions[0].LastTransitionTime = long
		Expect(k8sClient.Status().Update(bg, s)).To(Succeed())
		_, err = r.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
		Expect(err).To(MatchError(refused))
		Expect(scheduled().LastTransitionTime.Time).To(BeTemporally("==", long.Time))
	})

	Describe("BackupFailing on the cluster", func() {
		getCluster := func() *v1alpha1.ArcadeDBCluster {
			GinkgoHelper()
			c := &v1alpha1.ArcadeDBCluster{}
			Expect(k8sClient.Get(bg, nsName(name), c)).To(Succeed())
			return c
		}
		failing := func() *metav1.Condition {
			GinkgoHelper()
			return meta.FindStatusCondition(getCluster().Status.Conditions, v1alpha1.ConditionBackupFailing)
		}
		clusterAt := func(t time.Time) reconcile.Result {
			GinkgoHelper()
			now = t
			res, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		// bothAt is what the watch on the schedules does: the cluster follows the schedule.
		bothAt := func(t time.Time) reconcile.Result {
			GinkgoHelper()
			runAt(t)
			return clusterAt(t)
		}
		expectFailing := func(status metav1.ConditionStatus) string {
			GinkgoHelper()
			cond := failing()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(status), cond.Message)
			return cond.Message
		}

		BeforeEach(func() {
			Expect(k8sClient.Create(bg, &v1alpha1.ArcadeDBCluster{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
				Spec:       v1alpha1.ArcadeDBClusterSpec{Version: testVersion, Replicas: 1, CredentialsSecret: name + "-root"},
			})).To(Succeed())
		})

		It("is True after a run that did not succeed, names schedule and databases, and clears on a success", func() {
			clusterAt(at(10, 0))
			Expect(failing()).To(BeNil(), "a cluster without a schedule has no such condition")
			create(name, nil)
			create(name+"-other", func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Template.ClusterRef = otherCluster })
			bothAt(at(10, 30))
			expectFailing(metav1.ConditionFalse)

			runAt(at(11, 0))
			now = at(11, 5)
			finish(at(11, 0), v1alpha1.PhasePartiallyFailed, "b")
			before := getCluster().Status
			bothAt(at(11, 6))
			msg := expectFailing(metav1.ConditionTrue)
			Expect(msg).To(ContainSubstring(name))
			Expect(msg).To(ContainSubstring(v1alpha1.PhasePartiallyFailed))
			Expect(msg).To(HaveSuffix("failed databases: 1 (b)"))
			Expect(failing().Reason).To(Equal(reasonBackupFailed))
			after := getCluster().Status
			Expect(after.Phase).To(Equal(before.Phase))
			Expect(meta.FindStatusCondition(after.Conditions, v1alpha1.ConditionAvailable)).To(
				Equal(meta.FindStatusCondition(before.Conditions, v1alpha1.ConditionAvailable)))
			Expect(meta.FindStatusCondition(after.Conditions, v1alpha1.ConditionDegraded)).To(
				Equal(meta.FindStatusCondition(before.Conditions, v1alpha1.ConditionDegraded)))

			By("suspending does not hide a failed run")
			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = true })
			bothAt(at(11, 7))
			expectFailing(metav1.ConditionTrue)
			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = false })

			bothAt(at(11, 8))
			bothAt(at(12, 0))
			expectFailing(metav1.ConditionTrue)
			now = at(12, 5)
			finish(at(12, 0), v1alpha1.PhaseSucceeded)
			bothAt(at(12, 6))
			expectFailing(metav1.ConditionFalse)

			By("it goes with the last schedule")
			Expect(k8sClient.Delete(bg, get(name))).To(Succeed())
			clusterAt(at(12, 7))
			Expect(failing()).To(BeNil())
		})

		It("says why no worker of a backup started", func() {
			create(name, nil)
			bothAt(at(10, 30))
			runAt(at(11, 0))
			now = at(11, 16)
			finish(at(11, 0), v1alpha1.PhaseFailed, "a", "b")
			b := &v1alpha1.ArcadeDBBackup{}
			Expect(k8sClient.Get(bg, nsName(due(at(11, 0))), b)).To(Succeed())
			meta.SetStatusCondition(&b.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionSucceeded, Status: metav1.ConditionFalse,
				Reason: "WorkerNotStarted", Message: "a Secret it mounts may be missing: s3-typo" + strings.Repeat("x", 2000)})
			Expect(k8sClient.Status().Update(bg, b)).To(Succeed())
			bothAt(at(11, 17))
			msg := expectFailing(metav1.ConditionTrue)
			Expect(msg).To(And(ContainSubstring("(WorkerNotStarted: a Secret it mounts may be missing: s3-typo"), HaveSuffix("failed databases: 2 (a, b)")))
			Expect(len(msg)).To(BeNumerically("<", 1000))
		})

		It("is True when two due times passed without a success, and looks again at that moment", func() {
			create(name, nil)
			bothAt(at(10, 30))
			runAt(at(11, 0)) // and this run never ends
			clusterAt(at(11, 0))
			expectFailing(metav1.ConditionFalse)
			Expect(clusterAt(at(12, 0).Add(-10 * time.Second)).RequeueAfter).To(Equal(10 * time.Second))
			expectFailing(metav1.ConditionFalse)
			clusterAt(at(12, 0))
			Expect(expectFailing(metav1.ConditionTrue)).To(ContainSubstring(name))
			Expect(failing().Reason).To(Equal(reasonNoRecentBackup))
			version := getCluster().ResourceVersion
			Expect(clusterAt(at(12, 30)).RequeueAfter).To(Equal(requeueCredential), "nothing changes by itself any more")
			Expect(getCluster().ResourceVersion).To(Equal(version))

			By("a suspended schedule is not late, and after that it counts from the resumption")
			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = true })
			bothAt(at(12, 40))
			expectFailing(metav1.ConditionFalse)
			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = false })
			clusterAt(at(18, 29))
			expectFailing(metav1.ConditionFalse)
			bothAt(at(18, 30))
			expectFailing(metav1.ConditionFalse)
			bothAt(at(19, 59))
			expectFailing(metav1.ConditionFalse)
			bothAt(at(20, 0))
			expectFailing(metav1.ConditionTrue)

			By("the success counts from its end")
			now = at(20, 10)
			finish(at(11, 0), v1alpha1.PhaseSucceeded)
			bothAt(at(20, 11))
			expectFailing(metav1.ConditionFalse)
		})

		It("bounds the message", func() {
			dbs := make([]string, 30)
			for i := range dbs {
				dbs[i] = fmt.Sprintf("%s%02d", strings.Repeat("d", 250), i)
			}
			for i := range 8 {
				n := fmt.Sprintf("%s-%d", name, i)
				s := create(n, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = true })
				run(n)
				s = get(s.Name)
				s.Status.LastRun = &v1alpha1.ScheduledRunResult{Name: n + "-1", Phase: v1alpha1.PhaseFailed, Reason: "TimedOut",
					ScheduleTime: metav1.NewTime(start), FailedDatabases: 30, FailedDatabaseNames: dbs[:5]}
				Expect(k8sClient.Status().Update(bg, s)).To(Succeed())
			}
			clusterAt(at(11, 0))
			msg := expectFailing(metav1.ConditionTrue)
			Expect(len(msg)).To(BeNumerically("<", 10_000))
			Expect(msg).To(ContainSubstring("3 more"))
			Expect(msg).To(ContainSubstring("failed databases: 30 (" + dbs[0]))
			Expect(msg).To(ContainSubstring("..."))
		})

		It("is True for a schedule that cannot run, until it is corrected", func() {
			create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = "0 0 30 2 *" })
			clusterAt(at(10, 1))
			expectFailing(metav1.ConditionTrue) // also before the schedule controller saw it
			bothAt(at(10, 1))
			Expect(expectFailing(metav1.ConditionTrue)).To(ContainSubstring("never due"))
			Expect(failing().Reason).To(Equal(reasonInvalidSchedule))

			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = true })
			bothAt(at(10, 2))
			expectFailing(metav1.ConditionFalse)

			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) {
				s.Spec.Suspend, s.Spec.Schedule, s.Spec.TimeZone = false, hourly, noZone
			})
			bothAt(at(10, 3))
			Expect(expectFailing(metav1.ConditionTrue)).To(ContainSubstring(noZone))
			Expect(failing().Reason).To(Equal(reasonInvalidTimeZone))

			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.TimeZone = "" })
			bothAt(at(10, 4))
			expectFailing(metav1.ConditionFalse)
		})

		It("is True while another object has the name of the backup", func() {
			create(name, nil)
			Expect(k8sClient.Create(bg, &v1alpha1.ArcadeDBBackup{
				ObjectMeta: metav1.ObjectMeta{Name: due(at(11, 0)), Namespace: testNamespace},
				Spec:       v1alpha1.ArcadeDBBackupSpec{ClusterRef: name},
			})).To(Succeed())
			runAt(at(10, 30))
			older := get(name)
			bothAt(at(11, 0))
			Expect(expectFailing(metav1.ConditionTrue)).To(ContainSubstring(due(at(11, 0))))
			Expect(failing().Reason).To(Equal(reasonNameTaken))
			Expect(backupEvidenceChanged(older, get(name))).To(BeTrue(), "the watch must see it")
			bothAt(at(12, 0))
			expectFailing(metav1.ConditionTrue)
			Expect(failing().Reason).To(Equal(reasonNoRecentBackup), "the name of 12:00 is free, but 11:00 had no backup")
			finish(at(12, 0), v1alpha1.PhaseSucceeded)
			bothAt(at(12, 1))
			expectFailing(metav1.ConditionFalse)
		})

		It("keeps a schedule late through edits and typos until a success", func() {
			create(name, nil)
			runAt(at(11, 0)) // never ends
			bothAt(at(12, 0))
			expectFailing(metav1.ConditionTrue)

			for i, change := range []func(*v1alpha1.ArcadeDBBackupSchedule){
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = "0 2 1 * *" },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.TimeZone = newYork },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = "0 2 1 *" },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = hourly },
			} {
				edit(name, change)
				clusterAt(at(12, 1+i))
				expectFailing(metav1.ConditionTrue)
				bothAt(at(12, 1+i))
				expectFailing(metav1.ConditionTrue)
			}
			Expect(failing().Reason).To(Equal(reasonNoRecentBackup))
			Expect(failing().Message).To(ContainSubstring("2026-12-19T10:00:00Z"), "since it was created")

			now = at(12, 10)
			finish(at(11, 0), v1alpha1.PhaseSucceeded)
			bothAt(at(12, 11))
			expectFailing(metav1.ConditionFalse)

			By("an edit does not make a schedule late that was not")
			bothAt(at(12, 12))
			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = everyMinute })
			clusterAt(at(12, 40))
			expectFailing(metav1.ConditionFalse)
			bothAt(at(12, 40))
			expectFailing(metav1.ConditionFalse)
		})

		It("starts afresh with another cluster", func() {
			create(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Template.ClusterRef = otherCluster })
			runAt(at(10, 30))
			now = at(13, 0)
			edit(name, func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Template.ClusterRef = name })
			clusterAt(at(13, 0))
			expectFailing(metav1.ConditionFalse)
			bothAt(at(13, 1))
			expectFailing(metav1.ConditionFalse)
		})

		It("does not take a success from a clock that was ahead for a recent one", func() {
			create(name, nil)
			runAt(at(10, 30))
			ahead := at(11, 0).AddDate(1, 0, 0)
			runAt(ahead)
			finish(ahead, v1alpha1.PhaseSucceeded)
			runAt(ahead.Add(time.Minute))
			bothAt(at(10, 40))
			runAt(at(11, 0)) // never ends
			clusterAt(at(11, 59))
			expectFailing(metav1.ConditionFalse)
			Expect(backupMetrics(name)).To(HaveKeyWithValue(metricSuccess+" "+name, 0.0))
			bothAt(at(12, 0))
			expectFailing(metav1.ConditionTrue)
			Expect(failing().Reason).To(Equal(reasonNoRecentBackup))
		})

		It("names the failed schedules before the late ones", func() {
			create(name+"-a", nil)
			create(name+"-b", nil)
			for _, n := range []string{name + "-a", name + "-b"} {
				run(n)
			}
			s := get(name + "-b")
			s.Status.LastRun = &v1alpha1.ScheduledRunResult{Name: "x", Phase: v1alpha1.PhaseFailed, ScheduleTime: metav1.NewTime(start)}
			Expect(k8sClient.Status().Update(bg, s)).To(Succeed())
			clusterAt(at(12, 0))
			msg := expectFailing(metav1.ConditionTrue)
			Expect(failing().Reason).To(Equal(reasonBackupFailed))
			Expect(msg).To(HavePrefix("schedule " + name + "-b: "))
			Expect(msg).To(ContainSubstring("schedule " + name + "-a: "))
		})

		It("stores the rest of the status when the schedules cannot be read, and keeps the condition", func() {
			create(name, nil)
			runAt(at(11, 0))
			finish(at(11, 0), v1alpha1.PhaseFailed, "a", "b")
			bothAt(at(11, 1))
			expectFailing(metav1.ConditionTrue)
			c := getCluster()
			c.Status.Phase = "Edited"
			Expect(k8sClient.Status().Update(bg, c)).To(Succeed())

			refused := errors.New("no list today")
			cr.APIReader = interceptor.NewClient(watchClient(), interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*v1alpha1.ArcadeDBBackupScheduleList); ok {
						return refused
					}
					return cl.List(ctx, list, opts...)
				},
			})
			_, err := cr.Reconcile(bg, reconcile.Request{NamespacedName: nsName(name)})
			Expect(err).To(MatchError(refused))
			expectFailing(metav1.ConditionTrue)
			Expect(getCluster().Status.Phase).NotTo(Equal("Edited"))
		})

		It("wakes up the cluster only for what it looks at", func() {
			older := create(name, nil)
			newer := older.DeepCopy()
			Expect(backupEvidenceChanged(older, newer)).To(BeFalse())
			skipped := metav1.NewTime(start)
			newer.Status.LastSkippedTime, newer.Status.LastScheduleTime, newer.Spec.FailedHistoryLimit = &skipped, &skipped, nil
			newer.Status.Active = &v1alpha1.RunRef{}
			Expect(backupEvidenceChanged(older, newer)).To(BeFalse())
			for _, change := range []func(*v1alpha1.ArcadeDBBackupSchedule){
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Suspend = true },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Schedule = "1 * * * *" },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.TimeZone = newYork },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Spec.Template.ClusterRef = "x" },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Status.LastRun = &v1alpha1.ScheduledRunResult{} },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Status.LastSuccessfulTime = &skipped },
				func(s *v1alpha1.ArcadeDBBackupSchedule) { s.Status.Counting = &v1alpha1.ScheduleCounting{} },
			} {
				changed := older.DeepCopy()
				change(changed)
				Expect(backupEvidenceChanged(older, changed)).To(BeTrue())
			}
		})
	})

	It("follows its backups and wakes up the cluster in a running manager", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "sched-"}}
		Expect(k8sClient.Create(bg, ns)).To(Succeed())
		key := types.NamespacedName{Namespace: ns.Name, Name: name}
		Expect(k8sClient.Create(bg, &v1alpha1.ArcadeDBCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns.Name},
			Spec:       v1alpha1.ArcadeDBClusterSpec{Version: testVersion, Replicas: 1, CredentialsSecret: name + "-root"},
		})).To(Succeed())

		anyName := true
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
			Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{ns.Name: {}}},
			Client:     client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
			Controller: config.Controller{SkipNameValidation: &anyName},
		})
		Expect(err).NotTo(HaveOccurred())
		// Its own clock and recorder: the ones of the specs are not for several goroutines.
		clock := func() time.Time { return start }
		Expect((&ArcadeDBBackupScheduleReconciler{
			Client: mgr.GetClient(), APIReader: bornReader{mgr.GetAPIReader(), start.Add(-time.Hour)}, Now: clock,
		}).SetupWithManager(mgr)).To(Succeed())
		Expect((&ArcadeDBClusterReconciler{
			Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Scheme: mgr.GetScheme(), Now: clock,
			Arcade: cr.Arcade, Endpoint: cr.Endpoint,
		}).SetupWithManager(mgr)).To(Succeed())
		running, stop := context.WithCancel(bg)
		done := make(chan error, 1)
		go func() { done <- mgr.Start(running) }()
		DeferCleanup(func() {
			stop()
			Eventually(done, 30*time.Second).Should(Receive(BeNil()))
		})

		condition := func() *metav1.Condition {
			c := &v1alpha1.ArcadeDBCluster{}
			if err := k8sClient.Get(bg, key, c); err != nil {
				return nil
			}
			return meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionBackupFailing)
		}
		s := &v1alpha1.ArcadeDBBackupSchedule{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns.Name},
			Spec:       v1alpha1.ArcadeDBBackupScheduleSpec{Schedule: hourly, Template: v1alpha1.ArcadeDBBackupSpec{ClusterRef: name}},
		}
		Expect(k8sClient.Create(bg, s)).To(Succeed())
		// The cluster looks again by itself only after 30 seconds: less than that shows the watch.
		const soon = 15 * time.Second
		b := &v1alpha1.ArcadeDBBackup{}
		Eventually(func() error {
			return k8sClient.Get(bg, types.NamespacedName{Namespace: ns.Name, Name: due(start)}, b)
		}, soon, 50*time.Millisecond).Should(Succeed())
		Eventually(condition, soon, 50*time.Millisecond).Should(HaveField("Status", metav1.ConditionFalse))
		ended := metav1.NewTime(start)
		b.Status.Phase, b.Status.EndTime = v1alpha1.PhaseFailed, &ended
		Expect(k8sClient.Status().Update(bg, b)).To(Succeed())
		Eventually(condition, soon, 50*time.Millisecond).Should(HaveField("Status", metav1.ConditionTrue))
		Expect(k8sClient.Delete(bg, s)).To(Succeed())
		Eventually(condition, soon, 50*time.Millisecond).Should(BeNil())
	})
})
