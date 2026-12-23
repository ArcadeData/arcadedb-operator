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
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

var _ = Describe("Full restart", func() {
	var e *tlsEnv
	BeforeEach(func() { e = newTLSEnv() })

	// step is one tick, and the writes of its reconcile.
	step := func() []string {
		GinkgoHelper()
		before := len(e.writes)
		e.tick()
		return e.writes[before:]
	}
	withReplicationAllowed := func(c *v1alpha1.ArcadeDBCluster) {
		e.withTLS(c)
		c.Annotations[allowFullRestart] = annotationOn
	}
	expectPodsServe := func(https, replication bool) {
		GinkgoHelper()
		Expect(e.pods()).NotTo(BeEmpty())
		for name, p := range e.pods() {
			h, r := servesTLS(p.Spec)
			Expect([]bool{h, r}).To(Equal([]bool{https, replication}), name)
		}
	}
	setDown := func(down bool, members int) {
		for i := range members {
			e.down[i] = down
		}
	}
	// startRun makes a backup or restore that runs and holds the claim on the cluster, and returns its name.
	startRun := func(restore bool) string {
		GinkgoHelper()
		meta := metav1.ObjectMeta{Name: e.name + "-run", Namespace: testNamespace}
		var ref v1alpha1.RunRef
		if restore {
			rs := &v1alpha1.ArcadeDBRestore{ObjectMeta: meta, Spec: v1alpha1.ArcadeDBRestoreSpec{ClusterRef: e.name,
				Source: v1alpha1.RestoreSource{BackupRef: "earlier"}}}
			Expect(k8sClient.Create(ctx, rs)).To(Succeed())
			rs.Status.Phase = v1alpha1.PhaseRunning
			Expect(k8sClient.Status().Update(ctx, rs)).To(Succeed())
			ref = v1alpha1.RunRef{Kind: kindRestore, Name: rs.Name, UID: rs.UID}
		} else {
			b := &v1alpha1.ArcadeDBBackup{ObjectMeta: meta, Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: e.name}}
			Expect(k8sClient.Create(ctx, b)).To(Succeed())
			b.Status.Phase = v1alpha1.PhaseRunning
			Expect(k8sClient.Status().Update(ctx, b)).To(Succeed())
			ref = v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
		}
		c := e.get()
		c.Status.ActiveRun = &ref
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		return ref.Name
	}
	endRun := func() {
		GinkgoHelper()
		c := e.get()
		c.Status.ActiveRun = nil
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
	}
	// failRestart starts a full restart that turns the replication on and lets it fail: no member comes back in time.
	failRestart := func() {
		GinkgoHelper()
		e.running(3, e.withHTTPSOnly)
		e.edit(withReplicationAllowed)
		setDown(true, 3)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
	}

	It("turns the replication on: the status, then the template, then every member at once, then done once all are back", func() {
		e.running(3, e.withHTTPSOnly)
		e.edit(withReplicationAllowed)

		writes := step()
		Expect(writes).To(ContainElements("status X", "update StatefulSet X"))
		Expect(slices.Index(writes, "status X")).To(BeNumerically("<", slices.Index(writes, "update StatefulSet X")), "%v", writes)
		Expect(e.deletes()).To(BeEmpty())
		f := e.get().Status.FullRestart
		Expect(f).NotTo(BeNil())
		Expect(f.Kind).To(Equal("Replication"))
		Expect(f.Step).To(Equal("Stopping"))
		Expect(f.PreviousTLS.Replication).To(BeFalse())
		Expect(e.get().Status.TLS.Replication).To(BeTrue())
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart), "gone once the start is stored")
		_, replication := servesTLS(e.sts().Spec.Template.Spec)
		Expect(replication).To(BeTrue())

		var stops []string
		e.while(func() bool { return len(stops) == 0 }, func() {
			for _, w := range step() {
				if strings.HasPrefix(w, "delete Pod ") {
					stops = append(stops, w)
				}
			}
		})
		Expect(stops).To(ConsistOf("delete Pod X-0", "delete Pod X-1", "delete Pod X-2"), "in one reconcile")
		Expect(e.get().Status.FullRestart.Step).To(Equal("Starting"))
		Expect(e.condition("Upgrading").Reason).To(Equal("FullRestart"))

		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsServe(true, true)
		e.expectAvailable()
		e.expectTLSReady("AsExpected", "in use")
		Expect(e.condition("Upgrading").Status).To(Equal(metav1.ConditionFalse))
		Expect(e.events()).To(And(ContainSubstring("Normal FullRestartStarted"), ContainSubstring("Normal FullRestartComplete")))
	})

	It("waits for the annotation with the settings in use, also for a pod that restarts by itself", func() {
		e.running(3, e.withHTTPSOnly)
		e.edit(e.withTLS)
		e.settle()
		e.expectTLSReady("RestartRequired", allowFullRestart)
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.get().Status.FullRestart).To(BeNil())

		Expect(k8sClient.Delete(ctx, e.pods()[e.pod(1)])).To(Succeed())
		e.settle()
		expectPodsServe(true, false)
		Expect(e.deletes()).To(BeEmpty())
	})

	DescribeTable("waits for a running backup or restore, then holds back the runs queued behind it, also while it restarts", func(restore bool) {
		e.running(3, e.withHTTPSOnly)
		name := startRun(restore)

		e.edit(withReplicationAllowed)
		e.settle()
		e.expectTLSReady("AsExpected", "waits for")
		e.expectTLSReady("AsExpected", name)
		up := e.condition("Upgrading")
		Expect(up.Reason).To(Equal("FullRestartWaitingForRun"))
		Expect(up.Message).To(ContainSubstring(name))
		// The only Warning is the one about encrypted replication on testVersion.
		ev := e.events()
		Expect(strings.Count(ev, "Warning")).To(Equal(strings.Count(ev, "Warning ReplicationTLSNeedsNewerServer")), ev)
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Annotations).To(HaveKey(allowFullRestart), "it waits for the run")

		endRun()
		queued := v1alpha1.RunRef{Kind: kindBackup, Name: "queued", UID: "q"}
		reason, msg := runBlocked(e.get(), queued)
		Expect(reason).To(Equal("WaitingForFullRestart"))
		Expect(msg).To(ContainSubstring("goes first"))

		e.tick()
		Expect(e.get().Status.FullRestart).NotTo(BeNil())
		reason, msg = runBlocked(e.get(), queued)
		Expect(reason).To(Equal("WaitingForFullRestart"))
		Expect(msg).To(ContainSubstring("to finish"))

		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		reason, _ = runBlocked(e.get(), queued)
		Expect(reason).To(BeEmpty())
	},
		Entry("a backup", false),
		Entry("a restore", true),
	)

	It("after a failed restart that turned TLS off, says what a change waits for and holds back the runs behind it", func() {
		e.running(3, e.withTLS)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.TLS = nil
			c.Annotations[allowFullRestart] = annotationOn
		})
		setDown(true, 3)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.get().Status.TLS).To(BeNil(), "no pod has TLS any more")

		By("a change of the template waits for the annotation, and says so")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		e.tick()
		up := e.condition("Upgrading")
		Expect(up.Reason).To(Equal("RestartRequired"))
		Expect(up.Message).To(And(ContainSubstring(allowFullRestart), ContainSubstring("unavailable")))
		Expect(templateImage(e.sts())).To(Equal(testImage))

		By("allowed, it waits for a run, and the runs queued behind it wait for the restart")
		name := startRun(false)
		e.annotate(allowFullRestart)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		up = e.condition("Upgrading")
		Expect(up.Reason).To(Equal("FullRestartWaitingForRun"))
		Expect(up.Message).To(ContainSubstring(name))
		endRun()
		reason, _ := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: "queued", UID: "q"})
		Expect(reason).To(Equal("WaitingForFullRestart"))

		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
		expectPodsServe(false, false)
	})

	DescribeTable("stops nobody again for a template that somebody else changed during the restart", func(failed bool) {
		e.running(3, e.withHTTPSOnly)
		e.edit(withReplicationAllowed)
		e.down[2] = failed
		e.while(func() bool { f := e.get().Status.FullRestart; return f == nil || f.Step != "Starting" }, e.tick)
		Expect(e.deletes()).To(HaveLen(3))
		if failed {
			e.now = e.now.Add(11 * time.Minute)
			e.tick()
			Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		}

		// What kubectl rollout restart does.
		Eventually(func() error {
			sts := e.sts()
			if sts.Spec.Template.Annotations == nil {
				sts.Spec.Template.Annotations = map[string]string{}
			}
			sts.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] = "now"
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		e.kube()
		e.down[2] = false
		e.while(func() bool { return e.get().Status.FullRestart != nil }, func() {
			Expect(len(slices.DeleteFunc(step(), func(w string) bool { return !strings.HasPrefix(w, "delete Pod ") }))).To(BeNumerically("<=", 1))
		})
		e.settle()
		expectPodsServe(true, true)
		e.expectAvailable()
	},
		Entry("running", false),
		Entry("failed", true),
	)

	It("goes on after a stop between any two writes, without stopping a member that runs the new template", func() {
		e.running(3, e.withHTTPSOnly)
		e.stopAfterWrite = true
		e.edit(withReplicationAllowed)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(ConsistOf("X-0", "X-1", "X-2"))
		expectPodsServe(true, true)
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
		e.expectAvailable()
	})

	It("fails when the members are not back within the step timeout, and completes when they come back later", func() {
		failRestart()
		deg := e.condition("Degraded")
		Expect(deg.Status).To(Equal(metav1.ConditionTrue))
		Expect(deg.Reason).To(Equal("FullRestartFailed"))
		Expect(deg.Message).To(ContainSubstring(allowFullRestart))
		Expect(e.events()).To(ContainSubstring("Warning FullRestartFailed"))

		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
		expectPodsServe(true, true)
		Expect(e.deletes()).To(HaveLen(3))
	})

	It("restores the settings of before by another full restart after a failure, though the cluster is not Available", func() {
		failRestart()
		template := e.sts().Spec.Template

		By("without the annotation the template stays")
		e.edit(e.withHTTPSOnly)
		for range 3 {
			e.tick()
		}
		Expect(e.sts().Spec.Template).To(Equal(template))
		e.expectTLSReady("RestartRequired", allowFullRestart)
		Expect(e.condition("Available").Status).NotTo(Equal(metav1.ConditionTrue))

		By("with it")
		e.annotate(allowFullRestart)
		e.tick()
		f := e.get().Status.FullRestart
		Expect(f).NotTo(BeNil())
		Expect(f.Failed).To(BeFalse())
		Expect(f.Kind).To(Equal("Replication"))
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsServe(true, false)
		Expect(e.get().Status.TLS.Replication).To(BeFalse())
		e.expectAvailable()
	})

	It("does not wait for a scale-down of the same edit after a failure: the scale-down follows the restart", func() {
		failRestart()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			e.withHTTPSOnly(c)
			c.Spec.Replicas = 2
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		Expect(e.get().Status.ScaleDown).To(BeNil())
		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
		expectPodsServe(true, false)
	})

	DescribeTable("neither completes nor stops anybody when somebody else takes the template back to the settings of before", func(failed bool) {
		e.running(3, e.withHTTPSOnly)
		before := *e.sts().Spec.Template.DeepCopy()
		e.edit(withReplicationAllowed)
		e.down[2] = failed
		e.while(func() bool { f := e.get().Status.FullRestart; return f == nil || f.Step != "Starting" }, e.tick)
		Expect(e.deletes()).To(HaveLen(3))
		if failed {
			e.now = e.now.Add(11 * time.Minute)
			e.tick()
			Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		}

		// What kubectl rollout undo does.
		Eventually(func() error {
			sts := e.sts()
			sts.Spec.Template = before
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		e.kube()
		e.down[2] = false
		for range 5 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart).NotTo(BeNil(), "not complete")
		Expect(e.deletes()).To(HaveLen(3), "nobody stopped")
		deg := e.condition("Degraded")
		Expect(deg.Reason).To(Equal("FullRestartTemplateChanged"))
		Expect(deg.Message).To(ContainSubstring("other than those of the full restart"))
		if failed {
			_, replication := servesTLS(e.pods()[e.pod(2)].Spec)
			Expect(replication).To(BeFalse(), "it came back on the template of somebody else")
		}

		By("failed after the step timeout, the annotation allows another full restart, which writes the template again")
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsServe(true, true)
		e.expectAvailable()
	},
		Entry("running", false),
		Entry("failed", true),
	)

	It("takes another image as the fix after a failure, with the annotation only", func() {
		failRestart()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		for range 3 {
			e.tick()
		}
		Expect(templateImage(e.sts())).To(Equal(testImage))
		up := e.condition("Upgrading")
		Expect(up.Reason).To(Equal("RestartRequired"))
		Expect(up.Message).To(ContainSubstring(allowFullRestart))
		e.expectTLSReady("AsExpected", "")

		e.annotate(allowFullRestart)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		Expect(templateImage(e.sts())).To(Equal(otherImage))
		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
		expectPodsServe(true, true)
		for _, p := range e.pods() {
			Expect(p.Spec.Containers[0].Image).To(Equal(otherImage))
		}
	})

	It("restarts one member for every change without the annotation, the undo of a failure too", func() {
		e.running(1)
		e.edit(e.withTLS)
		e.settle()
		Expect(e.deletes()).To(Equal([]string{"X-0"}))
		expectPodsServe(true, true)
		Expect(e.get().Status.FullRestart).To(BeNil())

		By("a change that fails")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.TLS = nil })
		setDown(true, 1)
		e.while(func() bool { return len(e.deletes()) < 2 }, e.tick)
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())

		By("and its undo")
		e.edit(e.withTLS)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		setDown(false, 1)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsServe(true, true)
		Expect(e.events()).NotTo(ContainSubstring("RestartRequired"))
	})

	It("replaces an expired certificate of unreachable members with the annotation", func() {
		e.running(3, e.withTLS)
		expiry := e.get().Status.TLS.NotAfter.Time
		e.now = expiry.Add(time.Hour)
		next := e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) })
		e.setSource(next)
		e.fake.Lock()
		for i := range 3 {
			e.fake.Errors[e.pod(i)] = errors.New("certificate has expired")
		}
		e.fake.Unlock()
		e.settle()
		e.expectTLSReady("RestartRequired", "expired")
		Expect(e.condition("Available").Status).NotTo(Equal(metav1.ConditionTrue))
		Expect(e.deletes()).To(BeEmpty())

		e.annotate(allowFullRestart)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		Expect(e.get().Status.FullRestart.Kind).To(Equal("Expired"))
		e.fake.Lock()
		clear(e.fake.Errors)
		e.fake.Unlock()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.TLS.SecretName).To(Equal(copyName(e, next)))
		for _, p := range e.pods() {
			Expect(mounted(p.Spec)).To(Equal(copyName(e, next)))
		}
		e.expectAvailable()
		Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
	})

	// withGate asks for a backup before an upgrade, and for another image: the gate closes, and nothing runs the backup.
	withGate := func(c *v1alpha1.ArcadeDBCluster) {
		c.Spec.Backup = &v1alpha1.BackupDefaults{Destination: v1alpha1.S3Destination{Bucket: "gate-bucket", CredentialsSecretRef: "gate-keys"}}
		c.Spec.UpgradePolicy.PreUpgradeBackup = true
		c.Spec.Image = otherImage
	}
	// expire lets the certificate in use expire, so that the operator reaches no member, and puts a good one into the source.
	expire := func() {
		GinkgoHelper()
		expiry := e.get().Status.TLS.NotAfter.Time
		e.now = expiry.Add(time.Hour)
		e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) }))
		e.fake.Lock()
		defer e.fake.Unlock()
		for i := range 3 {
			e.fake.Errors[e.pod(i)] = errors.New("certificate has expired")
		}
	}
	reachable := func() {
		e.fake.Lock()
		defer e.fake.Unlock()
		clear(e.fake.Errors)
	}

	const newImageArg = "-Donly.for=the-new-image"
	DescribeTable("replaces an expired certificate ahead of an upgrade whose backup cannot run, on the image of before", func(stops bool) {
		e.running(3, e.withTLS)
		expire()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withGate(c)
			c.Spec.HA.ExtraArgs = []string{newImageArg}
		})
		e.settle()
		Expect(e.get().Status.PreUpgrade).NotTo(BeNil())
		Expect(e.deletes()).To(BeEmpty())

		e.stopAfterWrite = stops
		e.annotate(allowFullRestart)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		Expect(e.get().Status.FullRestart.Kind).To(Equal("Expired"))
		Expect(templateImage(e.sts())).To(Equal(testImage), "no backup was taken")
		reachable()
		e.settle()
		c := e.get()
		Expect(c.Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		e.expectAvailable()
		expectPodsServe(true, true)
		for name, p := range e.pods() {
			Expect(mounted(p.Spec)).To(Equal(c.Status.TLS.SecretName), name)
			Expect(p.Spec.Containers[0].Image).To(Equal(testImage), name)
			Expect(p.Spec.Containers[0].Command).NotTo(ContainElement(newImageArg), "it waits with the image")
		}
		Expect(c.Status.PreUpgrade).NotTo(BeNil(), "the upgrade still waits for its backup")
	},
		Entry("in one go", false),
		Entry("with a stop between any two writes", true),
	)

	It("replaces an expired certificate ahead of a scale-down that cannot go on, which follows", func() {
		e.running(3, e.withTLS)
		expire()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
		e.settle()
		Expect(e.get().Status.ScaleDown).NotTo(BeNil())
		Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(3))))

		e.annotate(allowFullRestart)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		reachable()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
		e.expectAvailable()
	})

	It("takes another restart after one that went ahead of a scale-down failed", func() {
		e.running(3, e.withTLS)
		expire()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
		e.settle()
		Expect(e.get().Status.ScaleDown).NotTo(BeNil())
		e.annotate(allowFullRestart)
		setDown(true, 3)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		reachable()
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())

		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Image = otherImage
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse(), e.condition("Upgrading").Message)
		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.ScaleDown).To(BeNil())
		Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
		e.expectAvailable()
	})

	It("does not count the time of a full restart towards the start of the backup before an upgrade", func() {
		e.running(3, e.withTLS)
		expire()
		e.edit(withGate)
		e.settle()
		e.now = e.now.Add(4 * time.Minute)
		e.annotate(allowFullRestart)
		setDown(true, 3)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		e.now = e.now.Add(7 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		Expect(e.get().Status.PreUpgrade.Phase).To(Equal(v1alpha1.PreUpgradeBackup), "not paused")
	})

	It("says without TLS that a change of the token waits for a scale-down", func() {
		e.running(3)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Replicas = 2
			c.Spec.HA.ExtraArgs = []string{"-Darcadedb.ha.clusterToken=" + strings.Repeat("t", 40)}
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.tick()
		Expect(e.get().Status.ScaleDown).NotTo(BeNil())
		Expect(e.condition("Upgrading").Reason).To(Equal("FullRestartWaiting"))
		Expect(e.condition("Upgrading").Message).To(ContainSubstring("the scale-down"))
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.condition("Upgrading").Reason).To(Equal("AsExpected"))
		Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
	})

	It("gives the cause when the template is changed before anybody was stopped", func() {
		e.running(3, e.withHTTPSOnly)
		before := *e.sts().Spec.Template.DeepCopy()
		e.edit(withReplicationAllowed)
		e.while(func() bool { f := e.get().Status.FullRestart; return f == nil || f.Revision == "" }, e.tick)
		Expect(e.deletes()).To(BeEmpty())
		restart := *e.sts().Spec.Template.DeepCopy()
		Eventually(func() error {
			sts := e.sts()
			sts.Spec.Template = before
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		e.kube()
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		up := e.condition("Upgrading")
		Expect(up.Reason).To(Equal("FullRestartFailed"))
		Expect(up.Message).To(ContainSubstring("the pod template was changed"))
		Expect(up.Message).NotTo(ContainSubstring("not observed"))

		By("its template put back: under way again in one write of the status, and nobody stops before a later reconcile")
		Eventually(func() error {
			sts := e.sts()
			sts.Spec.Template = restart
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		e.kube()
		e.reconcile()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		Expect(e.deletes()).To(BeEmpty())
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsServe(true, true)
	})

	It("completes without the member that a scale-down was removing", func() {
		e.running(3, e.withTLS)
		expire()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
		e.settle()
		Expect(e.get().Status.ScaleDown.Removing).To(Equal(e.pod(2)))
		e.annotate(allowFullRestart)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		// It was out of the group already: it never catches up.
		e.down[2] = true
		if p := e.pods()[e.pod(2)]; p != nil {
			Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
		}
		reachable()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.sts().Spec.Replicas).To(HaveValue(Equal(int32(2))))
	})

	It("after a failure waits for the backup before an upgrade, and says so and how to go on without it", func() {
		failRestart()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			e.withHTTPSOnly(c)
			withGate(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		for range 4 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(templateImage(e.sts())).To(Equal(testImage))
		up := e.condition("Upgrading")
		Expect(up.Reason).To(Equal("FullRestartWaiting"))
		Expect(up.Message).To(And(ContainSubstring("the upgrade of the image"), ContainSubstring("preUpgradeBackup")))
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartFailed"))
		Expect(e.get().Annotations).To(HaveKey(allowFullRestart))

		By("a condition that stays False keeps its time")
		c := e.get()
		since := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
		for i := range c.Status.Conditions {
			if c.Status.Conditions[i].Type == v1alpha1.ConditionUpgrading {
				c.Status.Conditions[i].LastTransitionTime = since
			}
		}
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		e.tick()
		e.tick()
		Expect(e.condition("Upgrading").Status).To(Equal(metav1.ConditionFalse))
		Expect(e.condition("Upgrading").LastTransitionTime.Unix()).To(Equal(since.Unix()))

		By("the image set back")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = testImage })
		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsServe(true, false)
	})

	It("says without TLS that a change of the token waits for the backup before an upgrade", func() {
		e.running(3)
		e.edit(withGate)
		e.settle()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ExtraArgs = []string{"-Darcadedb.ha.clusterToken=" + strings.Repeat("t", 40)}
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.settle()
		prog := e.condition("Progressing")
		Expect(prog.Reason).To(Equal("FullRestartWaiting"))
		Expect(prog.Message).To(And(ContainSubstring("the cluster token"), ContainSubstring("waits for the upgrade of the image")))
		Expect(e.condition("Upgrading").Reason).To(Equal("WaitingForBackup"))
		Expect(e.events()).NotTo(ContainSubstring("Warning FullRestartWaiting"), "nobody has to do anything")

		By("the image set back, it goes on")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = testImage })
		e.settle()
		Expect(e.deletes()).To(HaveLen(3))
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
	})

	It("fails when the StatefulSet controller does not observe the template in time, and goes on when it does, but not under a run", func() {
		e.running(3, e.withHTTPSOnly)
		e.edit(withReplicationAllowed)
		e.reconcile()
		e.reconcile()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		deg := e.condition("Degraded")
		Expect(deg.Reason).To(Equal("FullRestartFailed"))
		Expect(deg.Message).To(And(ContainSubstring("StatefulSet controller"), ContainSubstring("has not observed")))
		Expect(e.deletes()).To(BeEmpty())

		By("a run that started meanwhile ends first")
		name := startRun(false)
		for range 3 {
			e.tick()
		}
		Expect(e.deletes()).To(BeEmpty())
		up := e.condition("Upgrading")
		Expect(up.Reason).To(Equal("FullRestartWaitingForRun"))
		Expect(up.Message).To(ContainSubstring(name))

		endRun()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsServe(true, true)
		Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
	})

	It("takes no change of the template without the annotation after it failed before it stopped anybody", func() {
		e.running(3, e.withHTTPSOnly)
		e.edit(withReplicationAllowed)
		e.reconcile()
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		e.reconcile()
		e.reconcile()
		Expect(templateImage(e.sts())).To(Equal(testImage))
		Expect(e.condition("Upgrading").Message).To(ContainSubstring(allowFullRestart))
	})

	It("does not adopt a template that was taken back after it failed before the controller observed the template", func() {
		e.running(3, e.withHTTPSOnly)
		before := *e.sts().Spec.Template.DeepCopy()
		e.edit(withReplicationAllowed)
		e.reconcile()
		e.reconcile()
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		f := e.get().Status.FullRestart
		Expect(f.Failed).To(BeTrue())
		Expect(f.Revision).To(BeEmpty())
		Eventually(func() error {
			sts := e.sts()
			sts.Spec.Template = before
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		for range 4 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart).NotTo(BeNil(), "it is not complete")
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartTemplateChanged"))
		Expect(e.condition("Degraded").Message).To(And(ContainSubstring("has failed: set"), Not(ContainSubstring("instead of"))))
		Expect(e.deletes()).To(BeEmpty())

		By("another one writes the template again and stops all members at once")
		e.annotate(allowFullRestart)
		e.while(func() bool { return len(e.deletes()) == 0 }, e.tick)
		Expect(e.deletes()).To(HaveLen(3))
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsServe(true, true)
	})

	It("holds back the runs queued behind the one it waits for, also with another change in the spec", func() {
		e.running(3, e.withHTTPSOnly)
		e.edit(withReplicationAllowed)
		e.reconcile()
		e.reconcile()
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		name := startRun(false)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		e.tick()
		e.tick()
		up := e.condition("Upgrading")
		Expect(up.Reason).To(Equal("FullRestartWaitingForRun"), up.Message)
		Expect(up.Message).To(ContainSubstring(name))
		endRun()
		reason, _ := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: "next", UID: "next"})
		Expect(reason).To(Equal("WaitingForFullRestart"))

		By("under way again, which the change does not hide")
		e.while(func() bool { return e.get().Status.FullRestart.Failed }, e.tick)
		up = e.condition("Upgrading")
		Expect(up.Reason).To(Equal("FullRestart"), up.Message)
		Expect(up.Status).To(Equal(metav1.ConditionTrue))
	})

	It("does not count the time that the operator was down before it wrote the template", func() {
		e.running(3, e.withHTTPSOnly)
		e.edit(withReplicationAllowed)
		e.stopAfterWrite = true
		e.while(func() bool { return e.get().Status.FullRestart == nil }, e.reconcile)
		_, replication := servesTLS(e.sts().Spec.Template.Spec)
		Expect(replication).To(BeFalse(), "stopped before the write of the template")

		e.stopAfterWrite = false
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		_, replication = servesTLS(e.sts().Spec.Template.Spec)
		Expect(replication).To(BeTrue())
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		e.kube()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsServe(true, true)
	})

	It("completes with the one member that is left of two", func() {
		e.running(2, e.withTLS)
		expire()
		c := e.get()
		c.Status.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: 1, Removing: e.pod(1), Step: stepRemovePeer}
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Replicas = 1
			if c.Annotations == nil {
				c.Annotations = map[string]string{}
			}
			c.Annotations[AnnotationForceScaleDown] = annotationOn
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.while(func() bool { return len(e.deletes()) < 2 }, e.tick)
		// Out of the group already: it never comes back.
		e.down[1] = true
		if p := e.pods()[e.pod(1)]; p != nil {
			Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
		}
		reachable()
		e.while(func() bool { return e.get().Status.FullRestart != nil }, e.tick)
		Expect(e.events()).To(ContainSubstring("Normal FullRestartComplete"))
	})

	It("warns when it cannot keep the rest of a pod template that somebody else changed", func() {
		e.running(3, e.withTLS)
		expire()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withGate(c)
			c.Spec.HA.ExtraArgs = []string{newImageArg}
		})
		e.settle()
		Eventually(func() error {
			sts := e.sts()
			pod := &sts.Spec.Template.Spec
			pod.Containers = slices.Insert(pod.Containers, 0, corev1.Container{Name: "injected", Image: "injected:1"})
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		e.kube()
		e.events()
		e.annotate(allowFullRestart)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		Expect(e.sts().Spec.Template.Spec.Containers).To(HaveLen(1))
		Expect(templateImage(e.sts())).To(Equal(testImage), "the image still waits")
		Expect(strings.Count(e.events(), "Warning PodTemplateReplaced")).To(Equal(1))
	})

	It("keeps the annotation of a renewal after a failure while it waits for a run", func() {
		failRestart()
		e.setSource(e.issue(e.ca, 3))
		startRun(false)
		e.annotate(allowFullRestart)
		for range 3 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.get().Annotations).To(HaveKey(allowFullRestart))

		endRun()
		setDown(false, 3)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
	})

	It("says when to set the annotation after somebody else took the template back", func() {
		e.running(3, e.withHTTPSOnly)
		before := *e.sts().Spec.Template.DeepCopy()
		e.edit(withReplicationAllowed)
		e.while(func() bool { f := e.get().Status.FullRestart; return f == nil || f.Step != stepStarting }, e.tick)
		Eventually(func() error {
			sts := e.sts()
			sts.Spec.Template = before
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		e.kube()
		e.tick()
		Expect(e.condition("Degraded").Message).To(And(ContainSubstring("once it has failed"), ContainSubstring(allowFullRestart)))
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.condition("Degraded").Message).To(And(ContainSubstring("has failed: set"), ContainSubstring(allowFullRestart)))
	})

	It("removes the annotation when nothing waits for it, and counts it when it comes with the change", func() {
		e.running(3)
		e.annotate(allowFullRestart)
		e.tick()
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
		Expect(e.deletes()).To(BeEmpty())

		By("in the same edit as the change: one full restart does everything")
		e.edit(withReplicationAllowed)
		e.settle()
		Expect(e.deletes()).To(HaveLen(3))
		Expect(e.templates).To(HaveLen(2))
		Expect(e.events()).NotTo(ContainSubstring("SecurityRollStarted"))
		expectPodsServe(true, true)
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))

		By("also with TLS in use")
		e.annotate(allowFullRestart)
		e.tick()
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
		Expect(e.deletes()).To(HaveLen(3))
	})
})
