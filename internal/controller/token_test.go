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
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	tokenKey     = "clusterToken"
	tokenPathArg = "-Darcadedb.ha.clusterTokenPath=/etc/arcadedb/token/clusterToken"
	// Tokens long enough, and easy to find in a text they must not be part of.
	userTokenA = "user-token-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	userTokenB = "user-token-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	argTokenA  = "arg-token-cccccccccccccccccccccccccccccccccccccccccc"
	argTokenB  = "arg-token-dddddddddddddddddddddddddddddddddddddddddd"
	argA       = "-Darcadedb.ha.clusterToken=" + argTokenA
	argB       = "-Darcadedb.ha.clusterToken=" + argTokenB

	// The sources of status.clusterToken, spelled out.
	sourceDerived   = "Derived"
	sourceGenerated = "Generated"
	sourceSecret    = "Secret"
	sourceExtraArgs = "ExtraArgs"
	stepStarting    = "Starting"
)

var _ = Describe("Cluster token", func() {
	var e *tlsEnv
	BeforeEach(func() { e = newTLSEnv() })

	generatedName := func() string { return e.name + "-cluster-token" }
	userName := func() string { return e.name + "-token" }
	tokenOf := func(name string) string {
		GinkgoHelper()
		s := e.secret(name)
		Expect(s).NotTo(BeNil(), name)
		return string(s.Data[tokenKey])
	}
	// tokenMount is the copy of the token a pod spec mounts, "" without one.
	tokenMount := func(spec corev1.PodSpec) string {
		for _, v := range spec.Volumes {
			if v.Name == "cluster-token" {
				return v.Secret.SecretName
			}
		}
		return ""
	}
	tokenArgs := func(spec corev1.PodSpec) []string {
		var args []string
		for _, arg := range spec.Containers[0].Command {
			if strings.HasPrefix(arg, "-Darcadedb.ha.clusterToken") {
				args = append(args, arg)
			}
		}
		return args
	}
	withGenerated := func(c *v1alpha1.ArcadeDBCluster) { c.Spec.HA.ClusterToken = &v1alpha1.ClusterTokenSpec{} }
	withUserSecret := func(c *v1alpha1.ArcadeDBCluster) {
		c.Spec.HA.ClusterToken = &v1alpha1.ClusterTokenSpec{SecretName: userName()}
	}
	withArg := func(arg string) func(c *v1alpha1.ArcadeDBCluster) {
		return func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ExtraArgs = slices.DeleteFunc(c.Spec.HA.ExtraArgs, func(a string) bool { return strings.HasPrefix(a, "-Darcadedb.ha.clusterToken") })
			if arg != "" {
				c.Spec.HA.ExtraArgs = append(c.Spec.HA.ExtraArgs, arg)
			}
		}
	}
	setUserToken := func(token string) { e.setSecret(userName(), map[string][]byte{tokenKey: []byte(token)}) }
	reset := func() {
		e.events()
		e.writes, e.log = nil, nil
	}
	// existing is a cluster from before the operator gave clusters a token: it has its initial peers and no token in the status.
	existing := func(change ...func(c *v1alpha1.ArcadeDBCluster)) {
		GinkgoHelper()
		e.create(3, change...)
		c := e.get()
		c.Status.InitialPeers = 3
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		e.settle()
		e.expectAvailable()
		reset()
	}
	running := func(change ...func(c *v1alpha1.ArcadeDBCluster)) {
		GinkgoHelper()
		e.create(3, change...)
		e.settle()
		e.expectAvailable()
		reset()
	}
	expectProgressing := func(reason, message string) {
		GinkgoHelper()
		prog := e.condition("Progressing")
		Expect(prog.Reason).To(Equal(reason), prog.Message)
		Expect(prog.Status).To(Equal(metav1.ConditionFalse))
		Expect(prog.Message).To(ContainSubstring(message))
	}
	// expectHidden checks that no token is in an Event, a condition, the status or a ConfigMap.
	expectHidden := func(tokens ...string) {
		GinkgoHelper()
		raw, err := json.Marshal(e.get().Status)
		Expect(err).NotTo(HaveOccurred())
		texts := e.events() + string(raw)
		maps := &corev1.ConfigMapList{}
		Expect(k8sClient.List(ctx, maps, client.InNamespace(testNamespace))).To(Succeed())
		for _, cm := range maps.Items {
			for _, v := range cm.Data {
				texts += v
			}
		}
		for _, token := range tokens {
			Expect(texts).NotTo(ContainSubstring(token))
		}
	}
	expectPodsMount := func(copyName string, args []string) {
		GinkgoHelper()
		Expect(e.pods()).To(HaveLen(3))
		for name, p := range e.pods() {
			Expect(tokenMount(p.Spec)).To(Equal(copyName), name)
			Expect(tokenArgs(p.Spec)).To(Equal(args), name)
		}
	}
	setDown := func(down bool) {
		for i := range 3 {
			e.down[i] = down
		}
	}

	It("gives a new cluster a token of its own, recorded with the initial peers, and mounted from the first template", func() {
		e.stopAfterWrite = true
		e.create(3)
		e.while(func() bool { return !slices.Contains(e.writes, "status X") }, e.tick)
		st := e.get().Status
		Expect(st.InitialPeers).To(Equal(int32(3)))
		Expect(st.ClusterToken).NotTo(BeNil(), "in the same write as the initial peers")
		Expect(st.ClusterToken.Source).To(Equal(sourceGenerated))
		Expect(slices.Index(e.writes, "create Secret X-cluster-token")).To(BeNumerically("<", slices.Index(e.writes, "status X")), "%v", e.writes)
		Expect(e.sts()).To(BeNil())

		e.settle()
		e.expectAvailable()
		token := tokenOf(generatedName())
		Expect(token).To(HaveLen(64))
		_, err := hex.DecodeString(token)
		Expect(err).NotTo(HaveOccurred())
		Expect(metav1.IsControlledBy(e.secret(generatedName()), e.get())).To(BeTrue())

		st = e.get().Status
		Expect(st.ClusterToken.Source).To(Equal(sourceGenerated))
		copyName := st.ClusterToken.SecretName
		Expect(copyName).To(HavePrefix(e.name + "-cluster-token-"))
		Expect(tokenOf(copyName)).To(Equal(token))
		cp := e.secret(copyName)
		Expect(cp.Immutable).To(HaveValue(BeTrue()))
		Expect(metav1.IsControlledBy(cp, e.get())).To(BeTrue())
		Expect(e.writes).NotTo(ContainElement("update StatefulSet X"), "from the first template")
		Expect(tokenMount(e.sts().Spec.Template.Spec)).To(Equal(copyName))
		expectPodsMount(copyName, []string{tokenPathArg})
		expectHidden(token)
	})

	It("keeps the derived token of an existing cluster, without a Secret and without a change of the template", func() {
		existing()
		st := e.get().Status
		Expect(st.ClusterToken).To(Equal(&v1alpha1.ClusterTokenStatus{Source: sourceDerived}))
		Expect(e.secret(generatedName())).To(BeNil())
		Expect(tokenMount(e.sts().Spec.Template.Spec)).To(BeEmpty())
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(BeEmpty())
		Expect(e.sts().Generation).To(Equal(int64(1)))
	})

	It("takes the token of extraArgs for a new cluster and generates nothing", func() {
		running(withArg(argA))
		Expect(e.get().Status.ClusterToken).To(Equal(&v1alpha1.ClusterTokenStatus{Source: sourceExtraArgs}))
		Expect(e.secret(generatedName())).To(BeNil())
		expectPodsMount("", []string{argA})
		expectHidden(argTokenA)
	})

	It("takes the token of the named Secret for a new cluster", func() {
		setUserToken("  " + userTokenA + "\n")
		running(withUserSecret)
		st := e.get().Status
		Expect(st.ClusterToken.Source).To(Equal(sourceSecret))
		Expect(e.secret(generatedName())).To(BeNil())
		Expect(strings.TrimSpace(tokenOf(st.ClusterToken.SecretName))).To(Equal(userTokenA))
		expectPodsMount(st.ClusterToken.SecretName, []string{tokenPathArg})
		expectHidden(userTokenA)
	})

	DescribeTable("a change of the token on a running cluster waits for the annotation with the token in use, then is a full restart",
		func(start func(), change func(c *v1alpha1.ArcadeDBCluster), source string, args []string, mounts bool) {
			start()
			before := e.sts().Spec.Template.Spec
			e.edit(change)
			for range 3 {
				e.tick()
			}
			expectProgressing("RestartRequired", allowFullRestart)
			Expect(e.condition("Progressing").Message).To(ContainSubstring("token"))
			Expect(e.events()).To(ContainSubstring("Warning RestartRequired"))
			Expect(e.deletes()).To(BeEmpty())
			spec := e.sts().Spec.Template.Spec
			Expect(tokenArgs(spec)).To(Equal(tokenArgs(before)), "the template keeps the token in use")
			Expect(tokenMount(spec)).To(Equal(tokenMount(before)))
			Expect(e.get().Status.FullRestart).To(BeNil())

			By("a pod that restarts by itself comes back with the token in use")
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(1)])).To(Succeed())
			e.tick()
			e.tick()
			Expect(tokenArgs(e.pods()[e.pod(1)].Spec)).To(Equal(tokenArgs(before)))
			Expect(tokenMount(e.pods()[e.pod(1)].Spec)).To(Equal(tokenMount(before)))

			e.annotate(allowFullRestart)
			e.settle()
			st := e.get().Status
			Expect(st.FullRestart).To(BeNil())
			Expect(e.deletes()).To(ConsistOf("X-0", "X-1", "X-2"))
			Expect(st.ClusterToken.Source).To(Equal(source))
			spec = e.sts().Spec.Template.Spec
			Expect(tokenArgs(spec)).To(Equal(args))
			if mounts {
				Expect(tokenMount(spec)).NotTo(BeEmpty())
			}
			Expect(tokenMount(spec)).To(Equal(st.ClusterToken.SecretName))
			expectPodsMount(st.ClusterToken.SecretName, args)
			Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
			Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
			e.expectAvailable()
			expectHidden(userTokenA, argTokenA, argTokenB)
			if mounts {
				expectHidden(tokenOf(st.ClusterToken.SecretName))
			}
		},
		Entry("clusterToken: {} on an existing cluster", func() { existing() }, withGenerated, sourceGenerated, []string{tokenPathArg}, true),
		Entry("secretName on an existing cluster", func() { setUserToken(userTokenA); existing() }, withUserSecret, sourceSecret, []string{tokenPathArg}, true),
		Entry("a token argument added", func() { existing() }, withArg(argA), sourceExtraArgs, []string{argA}, false),
		Entry("a token argument changed", func() { running(withArg(argA)) }, withArg(argB), sourceExtraArgs, []string{argB}, false),
		Entry("a token argument removed", func() { running(withArg(argA)) }, withArg(""), sourceDerived, nil, false),
		Entry("from a token argument to ha.clusterToken in one edit", func() { running(withArg(argA)) },
			func(c *v1alpha1.ArcadeDBCluster) { withArg("")(c); withGenerated(c) }, sourceGenerated, []string{tokenPathArg}, true),
	)

	It("reports a change of the token on Progressing, not on TLSReady", func() {
		e.running(3, e.withTLS)
		reset()
		setUserToken(userTokenA)
		e.edit(withUserSecret)
		for range 3 {
			e.tick()
		}
		expectProgressing("RestartRequired", allowFullRestart)
		e.expectTLSReady("AsExpected", "")
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.deletes()).To(HaveLen(3), "%v", e.writes)
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceSecret))
		expectPodsMount(e.get().Status.ClusterToken.SecretName, []string{tokenPathArg})
		Expect(tokenOf(e.get().Status.ClusterToken.SecretName)).To(Equal(userTokenA))
		e.expectTLSReady("AsExpected", "in use")
		expectHidden(userTokenA)
	})

	It("keeps the annotation while a change of the token waits for the cluster to be Available", func() {
		existing()
		for _, i := range []int{1, 2} {
			e.down[i] = true
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(i)])).To(Succeed())
		}
		e.tick()
		Expect(e.condition("Available").Status).NotTo(Equal(metav1.ConditionTrue))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withGenerated(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		for range 3 {
			e.tick()
		}
		Expect(e.get().Annotations).To(HaveKey(allowFullRestart))
		expectProgressing("RestartRequired", "Available")
		Expect(e.get().Status.FullRestart).To(BeNil())

		e.down[1], e.down[2] = false, false
		e.settle()
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceGenerated))
		Expect(e.deletes()).To(HaveLen(3))
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
	})

	It("keeps the copy when the named Secret is edited in place, and asks for a restart", func() {
		setUserToken(userTokenA)
		running(withUserSecret)
		copyName := e.get().Status.ClusterToken.SecretName
		setUserToken(userTokenB)
		for range 3 {
			e.tick()
		}
		expectProgressing("RestartRequired", allowFullRestart)
		Expect(tokenOf(copyName)).To(Equal(userTokenA))
		Expect(e.get().Status.ClusterToken.SecretName).To(Equal(copyName))
		expectPodsMount(copyName, []string{tokenPathArg})
		Expect(e.deletes()).To(BeEmpty())
		expectHidden(userTokenA, userTokenB)

		By("the restart moves every member to a new copy, and the old one goes")
		e.annotate(allowFullRestart)
		e.settle()
		next := e.get().Status.ClusterToken.SecretName
		Expect(next).NotTo(Equal(copyName))
		Expect(tokenOf(next)).To(Equal(userTokenB))
		expectPodsMount(next, []string{tokenPathArg})
		Expect(e.secret(copyName)).To(BeNil())
	})

	It("restores the generated Secret with the same value", func() {
		running()
		token := tokenOf(generatedName())
		Expect(k8sClient.Delete(ctx, e.secret(generatedName()))).To(Succeed())
		e.tick()
		Expect(tokenOf(generatedName())).To(Equal(token))
		Expect(metav1.IsControlledBy(e.secret(generatedName()), e.get())).To(BeTrue())
		e.settle()
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
	})

	DescribeTable("refuses a token that cannot be used: a new cluster waits, a running one does not change", func(bad map[string][]byte, reason string) {
		By("new")
		if bad != nil {
			e.setSecret(userName(), bad)
		}
		e.create(3, withUserSecret)
		for range 3 {
			e.tick()
		}
		Expect(e.sts()).To(BeNil())
		expectProgressing(reason, userName())
		Expect(e.get().Status.ClusterToken).To(BeNil())
		Expect(e.get().Status.InitialPeers).To(BeZero(), "a cluster with initial peers and without a token is an existing one")
		Expect(e.events()).To(ContainSubstring("Warning " + reason))

		setUserToken(userTokenA)
		e.settle()
		e.expectAvailable()
		copyName := e.get().Status.ClusterToken.SecretName
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
		reset()

		By("running")
		if bad == nil {
			Expect(k8sClient.Delete(ctx, e.secret(userName()))).To(Succeed())
		} else {
			e.setSecret(userName(), bad)
		}
		for range 3 {
			e.tick()
		}
		expectProgressing(reason, userName())
		Expect(e.condition("Progressing").Message).To(ContainSubstring("keep the token they have"))
		Expect(e.get().Status.ClusterToken.SecretName).To(Equal(copyName))
		expectPodsMount(copyName, []string{tokenPathArg})
		Expect(e.deletes()).To(BeEmpty())
		expectHidden(userTokenA)
	},
		Entry("a token under 32 characters after trimming", map[string][]byte{tokenKey: []byte("   " + strings.Repeat("x", 31) + "   \n")}, "TokenInvalid"),
		Entry("a missing Secret", nil, "TokenSecretMissing"),
		Entry("a Secret without the key", map[string][]byte{"other": []byte(userTokenB)}, "TokenSecretMissing"),
	)

	It("neither uses nor overwrites a Secret of the generated name that the cluster does not own", func() {
		const foreign = "foreign-token-eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
		e.setSecret(generatedName(), map[string][]byte{tokenKey: []byte(foreign)})
		e.create(3)
		for range 3 {
			e.tick()
		}
		Expect(e.sts()).To(BeNil())
		expectProgressing("TokenSecretConflict", generatedName())
		s := e.secret(generatedName())
		Expect(string(s.Data[tokenKey])).To(Equal(foreign))
		Expect(s.OwnerReferences).To(BeEmpty())
		expectHidden(foreign)

		By("on a running cluster")
		Expect(k8sClient.Delete(ctx, e.get())).To(Succeed())
		e = newTLSEnv()
		e.setSecret(generatedName(), map[string][]byte{tokenKey: []byte(foreign)})
		existing()
		e.edit(withGenerated)
		for range 3 {
			e.tick()
		}
		expectProgressing("TokenSecretConflict", generatedName())
		Expect(string(e.secret(generatedName()).Data[tokenKey])).To(Equal(foreign))
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceDerived))
		expectHidden(foreign)
	})

	It("changes nothing when ha.clusterToken is removed after the restart succeeded", func() {
		existing(withGenerated)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Annotations[allowFullRestart] = annotationOn })
		e.settle()
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceGenerated))
		template := e.sts().Spec.Template
		reset()

		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.HA.ClusterToken = nil })
		e.settle()
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceGenerated))
		Expect(e.sts().Spec.Template).To(Equal(template))
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Progressing").Reason).To(Equal("AsExpected"))
	})

	It("undoes the change when ha.clusterToken is removed after the restart failed", func() {
		existing()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withGenerated(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		setDown(true)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		e.tick()
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		f := e.get().Status.FullRestart
		Expect(f.Failed).To(BeTrue())
		Expect(f.Kind).To(Equal("Token"))
		Expect(f.PreviousToken).To(Equal(&v1alpha1.ClusterTokenStatus{Source: sourceDerived}))

		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		setDown(false)
		e.settle()
		st := e.get().Status
		Expect(st.FullRestart).To(BeNil())
		Expect(st.ClusterToken).To(Equal(&v1alpha1.ClusterTokenStatus{Source: sourceDerived}))
		expectPodsMount("", nil)
		e.expectAvailable()
	})

	It("neither completes nor stops anybody when somebody else takes the template back to the token argument of before", func() {
		running(withArg(argA))
		before := *e.sts().Spec.Template.DeepCopy()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg(argB)(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.while(func() bool { f := e.get().Status.FullRestart; return f == nil || f.Step != stepStarting }, e.tick)
		Expect(e.deletes()).To(HaveLen(3))

		// What kubectl rollout undo does.
		Eventually(func() error {
			sts := e.sts()
			sts.Spec.Template = before
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
		for range 5 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart).NotTo(BeNil(), "not complete")
		Expect(e.deletes()).To(HaveLen(3), "nobody stopped")
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartTemplateChanged"))
	})
})
