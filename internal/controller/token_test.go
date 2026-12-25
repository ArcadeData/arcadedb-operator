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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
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

var (
	statefulSets    = appsv1.Resource("statefulsets")
	statefulSetKind = appsv1.SchemeGroupVersion.WithKind("StatefulSet").GroupKind()
)

// refusalOf is the answer of the API server that an error carries.
func refusalOf(err error) metav1.Status {
	GinkgoHelper()
	var refusal *apierrors.StatusError
	Expect(errors.As(err, &refusal)).To(BeTrue(), "%v", err)
	return refusal.ErrStatus
}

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

	It("keeps the annotation while a change of the token waits for the cluster to be Available, also with a renewal pending", func() {
		e.running(3, e.withTLS)
		reset()
		used := e.get().Status.TLS.SecretName
		for _, i := range []int{1, 2} {
			e.down[i] = true
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(i)])).To(Succeed())
		}
		e.tick()
		Expect(e.condition("Available").Status).NotTo(Equal(metav1.ConditionTrue))
		// A running backup holds the renewal back, so that it stays pending.
		b := &v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: e.name + "-run", Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: e.name}}
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
		b.Status.Phase = v1alpha1.PhaseRunning
		Expect(k8sClient.Status().Update(ctx, b)).To(Succeed())
		setRun := func(run *v1alpha1.RunRef) {
			c := e.get()
			c.Status.ActiveRun = run
			Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		}
		setRun(&v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID})
		next := e.issue(e.ca, 3)
		e.setSource(next)
		Expect(copyName(e, next)).NotTo(Equal(used))
		setUserToken(userTokenA)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withUserSecret(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		for range 3 {
			e.tick()
		}
		e.expectTLSReady("AsExpected", "the renewal of the certificate waits for")
		Expect(e.get().Annotations).To(HaveKey(allowFullRestart))
		Expect(e.get().Status.FullRestart).To(BeNil())

		setRun(nil)
		e.down[1], e.down[2] = false, false
		e.settle()
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceSecret))
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
		Expect(e.get().Status.TLS.SecretName).To(Equal(copyName(e, next)))
		e.expectAvailable()
	})

	It("keeps a token of extraArgs that the API server quotes out of the error of the template comparison", func() {
		invalid := apierrors.NewInvalid(statefulSetKind, e.name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "template", "spec", "containers").Index(0).Child("command"), []string{argA}, "bad "+argA),
		})
		Expect(invalid.Error()).To(ContainSubstring(argTokenA), "the API server quotes it")
		err := apiErrorSummary(invalid)
		Expect(err.Error()).NotTo(ContainSubstring(argTokenA))
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "the kind of the error stays")
		Expect(err.Error()).To(ContainSubstring("Invalid"))

		conflict := apierrors.NewConflict(statefulSets, e.name, errors.New(argA))
		Expect(apierrors.IsConflict(apiErrorSummary(conflict))).To(BeTrue())
		Expect(apiErrorSummary(conflict).Error()).NotTo(ContainSubstring(argTokenA))

		plain := errors.New("connection refused")
		Expect(apiErrorSummary(plain)).To(MatchError(plain))

		terminating := apierrors.NewForbidden(statefulSets, e.name, errors.New(argA))
		terminating.ErrStatus.Details.Causes = []metav1.StatusCause{{Type: corev1.NamespaceTerminatingCause, Message: argA, Field: argA}}
		err = apiErrorSummary(terminating)
		Expect(apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause)).To(BeTrue())
		Expect(refusalOf(err).Details).To(Equal(&metav1.StatusDetails{Causes: []metav1.StatusCause{{Type: corev1.NamespaceTerminatingCause}}}),
			"the type of a cause and nothing else")
	})

	const applying = "apply StatefulSet"
	DescribeTable("keeps a token of extraArgs that the API server quotes out of the error of a write of the StatefulSet, and its kind in",
		func(doing string, change func(c *v1alpha1.ArcadeDBCluster)) {
			if change != nil {
				running(withArg(argA))
				e.edit(change)
			} else {
				e.create(3, withArg(argA))
			}
			var refusal *apierrors.StatusError
			refused := func(obj client.Object) error {
				if _, ok := obj.(*appsv1.StatefulSet); ok {
					return refusal
				}
				return nil
			}
			e.r.Client = interceptor.NewClient(watchClient(), interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if err := refused(obj); err != nil {
						return err
					}
					return cl.Create(ctx, obj, opts...)
				},
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					// It comes before every patch.
					if err := refused(obj); err != nil && doing == applying {
						return err
					}
					return cl.Update(ctx, obj, opts...)
				},
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if err := refused(obj); err != nil {
						return err
					}
					return cl.Patch(ctx, obj, patch, opts...)
				},
			})

			refusal = apierrors.NewInvalid(statefulSetKind, e.name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "template", "spec", "containers").Index(0).Child("command"), []string{argA}, "bad "+argA),
			})
			Expect(refusal.Error()).To(ContainSubstring(argTokenA), "the API server quotes it")
			_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			// What a structured log would show, and not only the text.
			raw, jsonErr := json.Marshal(refusalOf(err))
			Expect(jsonErr).NotTo(HaveOccurred())
			Expect(err.Error() + string(raw)).NotTo(ContainSubstring(argTokenA))
			Expect(err.Error()).To(And(ContainSubstring(doing), ContainSubstring("Invalid (422)"), Not(ContainSubstring("dry run"))))
			expectHidden(argTokenA)
			if doing != applying {
				return
			}

			By("a conflict is tried again")
			refusal = apierrors.NewConflict(statefulSets, e.name, errors.New(argA))
			res, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeueConflict))

			By("a namespace that is terminating ends it")
			refusal = apierrors.NewForbidden(statefulSets, e.name, errors.New(argA))
			refusal.ErrStatus.Details.Causes = []metav1.StatusCause{{Type: corev1.NamespaceTerminatingCause, Message: argA, Field: argA}}
			res, err = e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(BeZero())
		},
		Entry("the first one", applying, nil),
		Entry("an update", applying, func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage }),
		Entry("a scale-up", "replicas to 5", func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 }),
	)

	It("says why the API server refuses the StatefulSet when there is no argument of the user to hide", func() {
		e.create(3, func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Resources = corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
				Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
			}
		})
		_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err.Error()).To(ContainSubstring("must be less than or equal to memory limit"))
	})

	It("hides the arguments that a pod template still has after they left the spec", func() {
		c := &v1alpha1.ArcadeDBCluster{}
		c.Name = e.name
		quoting := apierrors.NewConflict(statefulSets, e.name, errors.New(argA))
		clean := resources.StatefulSet(c, resources.Settings{})
		old := resources.StatefulSet(c, resources.Settings{TokenArgs: []string{argA}})
		Expect(statefulSetError(c, quoting, clean)).To(BeIdenticalTo(error(quoting)))
		Expect(statefulSetError(c, quoting, clean, old).Error()).NotTo(ContainSubstring(argTokenA))
		c.Spec.HA.ExtraArgs = []string{"-Dother=1"}
		Expect(statefulSetError(c, quoting, clean).Error()).NotTo(ContainSubstring(argTokenA))
	})

	// withTLSGone runs a cluster with TLS whose source Secret is then deleted, and returns the copy in use.
	withTLSGone := func(members int32) string {
		GinkgoHelper()
		e.running(members, e.withTLS)
		reset()
		used := e.get().Status.TLS.SecretName
		Expect(k8sClient.Delete(ctx, e.secret(e.sourceName()))).To(Succeed())
		e.tick()
		e.expectTLSReady("SecretMissing", e.sourceName())
		return used
	}
	expectKept := func(used string, members int) {
		GinkgoHelper()
		Expect(e.get().Status.TLS.SecretName).To(Equal(used))
		Expect(mounted(e.sts().Spec.Template.Spec)).To(Equal(used))
		Expect(e.pods()).To(HaveLen(members))
		for name, p := range e.pods() {
			Expect(mounted(p.Spec)).To(Equal(used), name)
			Expect(tokenArgs(p.Spec)).To(Equal([]string{tokenPathArg}), name)
		}
	}

	DescribeTable("changes the token by a full restart that keeps the certificate in use while the TLS source is missing",
		func(members int32, annotate bool) {
			used := withTLSGone(members)
			setUserToken(userTokenA)
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				withUserSecret(c)
				if annotate {
					c.Annotations[allowFullRestart] = annotationOn
				}
			})
			e.tick()
			f := e.get().Status.FullRestart
			Expect(f).NotTo(BeNil(), "%v", e.writes)
			Expect(f.Kind).To(Equal("Token"))
			Expect(f.PreviousTLS.SecretName).To(Equal(used))
			Expect(e.get().Status.TLS.SecretName).To(Equal(used))
			Expect(mounted(e.sts().Spec.Template.Spec)).To(Equal(used))

			e.settle()
			Expect(e.get().Status.FullRestart).To(BeNil())
			Expect(e.deletes()).To(HaveLen(int(members)))
			Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceSecret))
			expectKept(used, int(members))
			Expect(e.secret(used)).NotTo(BeNil())
			e.expectTLSReady("SecretMissing", "keep the certificate they have")
			Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
			e.expectAvailable()
			expectHidden(userTokenA)
		},
		Entry("three members with the annotation", int32(3), true),
		Entry("one member without it", int32(1), false),
	)

	It("recovers from a failed full restart by another one while the TLS source is missing", func() {
		used := withTLSGone(3)
		setUserToken(userTokenA)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withUserSecret(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		setDown(true)
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())

		By("the documented way out: a change of the template with the annotation")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Image = otherImage
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.tick()
		f := e.get().Status.FullRestart
		Expect(f).NotTo(BeNil())
		Expect(f.Failed).To(BeFalse(), "%v", e.writes)
		Expect(f.Kind).To(Equal("Template"))
		Expect(templateImage(e.sts())).To(Equal(otherImage))
		setDown(false)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.LastCompletedImage).To(Equal(otherImage))
		expectKept(used, 3)
		e.expectAvailable()
	})

	It("records no certificate copy that the members do not use or that cannot be read", func() {
		used := withTLSGone(3)
		c := e.get()
		s := &securityState{known: map[string]*tlsmaterial.Material{}, copies: map[string]*tlsmaterial.Material{used: nil}}
		_, err := e.r.recordSettings(ctx, c, s, resources.Settings{TLSSecret: used, HTTPS: true})
		Expect(err).To(MatchError(ContainSubstring("is not known")), "the copy in use cannot be read")
		s.copies[used] = e.material(used)
		_, err = e.r.recordSettings(ctx, c.DeepCopy(), s, resources.Settings{TLSSecret: e.name + "-tls-other", HTTPS: true})
		Expect(err).To(MatchError(ContainSubstring("is not known")), "not the copy in use")
		to, err := e.r.recordSettings(ctx, c, s, resources.Settings{TLSSecret: used, HTTPS: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(to).To(BeIdenticalTo(s.copies[used]))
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

	// failUnobserved lets a full restart from argA to argB fail before its revision is recorded, and returns the template of before.
	failUnobserved := func() corev1.PodTemplateSpec {
		GinkgoHelper()
		running(withArg(argA))
		before := *e.sts().Spec.Template.DeepCopy()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg(argB)(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.reconcile()
		e.reconcile()
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		f := e.get().Status.FullRestart
		Expect(f.Failed).To(BeTrue())
		Expect(f.Revision).To(BeEmpty())
		return before
	}
	setTemplate := func(t corev1.PodTemplateSpec) {
		GinkgoHelper()
		Eventually(func() error {
			sts := e.sts()
			sts.Spec.Template = t
			return k8sClient.Update(ctx, sts)
		}).Should(Succeed())
	}

	It("names the token arguments of the spec when they change after a restart failed before its revision was recorded", func() {
		failUnobserved()
		e.edit(withArg(argA))
		for range 4 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.deletes()).To(BeEmpty())
		for _, t := range []string{v1alpha1.ConditionUpgrading, v1alpha1.ConditionDegraded} {
			cond := e.condition(t)
			Expect(cond.Reason).To(Equal("FullRestartFailed"), t)
			Expect(cond.Message).To(And(ContainSubstring("ha.extraArgs"), ContainSubstring(allowFullRestart),
				ContainSubstring("both those that this restart was started with"), Not(ContainSubstring("ha.clusterToken")),
				Not(ContainSubstring("the pod template was changed"))), t)
			Expect(cond.Message).NotTo(Or(ContainSubstring(argA), ContainSubstring(argB)), t)
		}

		By("the arguments of the restart set back: it goes on without the annotation")
		e.edit(withArg(argB))
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
	})

	It("starts another restart with the annotation when the token was set back after such a failure, and stops nobody", func() {
		failUnobserved()
		e.edit(withArg(argA))
		for range 2 {
			e.tick()
		}
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(BeEmpty(), "every member still runs the token of before")
		expectPodsMount("", []string{argA})
		Expect(e.condition("Degraded").Status).To(Equal(metav1.ConditionFalse))
	})

	It("points to Progressing when the token that replaces the arguments after such a failure cannot be used", func() {
		failUnobserved()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
		})
		for range 3 {
			e.tick()
		}
		expectProgressing("TokenSecretMissing", userName())
		for _, t := range []string{v1alpha1.ConditionUpgrading, v1alpha1.ConditionDegraded} {
			cond := e.condition(t)
			Expect(cond.Reason).To(Equal("FullRestartFailed"), t)
			Expect(cond.Message).To(And(ContainSubstring("Progressing"), ContainSubstring("TokenSecretMissing"),
				ContainSubstring("remove ha.clusterToken")), t)
		}

		By("the annotation set too early starts nothing")
		e.annotate(allowFullRestart)
		for range 3 {
			e.tick()
		}
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.deletes()).To(BeEmpty())

		By("the Secret made: the message asks for the annotation, which works")
		setUserToken(userTokenA)
		for range 2 {
			e.tick()
		}
		Expect(e.condition("Upgrading").Message).To(And(ContainSubstring(allowFullRestart), Not(ContainSubstring("Progressing"))))
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceSecret))
		Expect(e.deletes()).To(HaveLen(3))
		expectHidden(userTokenA, argA, argB)
	})

	It("goes on when the token arguments that somebody else changed in the template after such a failure are put back", func() {
		before := failUnobserved()
		restart := *e.sts().Spec.Template.DeepCopy()
		setTemplate(before)
		for range 3 {
			e.tick()
		}
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartFailed"))
		Expect(e.condition("Degraded").Message).To(ContainSubstring("and in the pod template both"))
		Expect(e.deletes()).To(BeEmpty())

		setTemplate(restart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", []string{argB})
	})

	It("keeps the token of the pod template in another restart after such a failure while the new token cannot be used", func() {
		failUnobserved()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
			c.Spec.HA.ExtraArgs = append(c.Spec.HA.ExtraArgs, "-Dother=1")
		})
		for range 3 {
			e.tick()
		}
		Expect(e.condition("Upgrading").Reason).To(Equal("RestartRequired"))
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", []string{argB})
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceExtraArgs))
		expectProgressing("TokenSecretMissing", userName())

		By("the Secret made: the token changes by a restart of its own")
		setUserToken(userTokenA)
		for range 2 {
			e.tick()
		}
		expectProgressing("RestartRequired", allowFullRestart)
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceSecret))
		expectPodsMount(e.get().Status.ClusterToken.SecretName, []string{tokenPathArg})
	})

	It("keeps the token of the pod template in a full restart for TLS while the new token cannot be used", func() {
		e.running(3, func(c *v1alpha1.ArcadeDBCluster) {
			e.withHTTPSOnly(c)
			withArg(argA)(c)
		})
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
			e.withTLS(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.TLS.Replication).To(BeTrue())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", []string{argA})
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceExtraArgs))
		expectProgressing("TokenSecretMissing", userName())
	})

	It("finishes a restart on its token argument when that leaves the spec before the revision is recorded", func() {
		running(withArg(argA))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg(argB)(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.reconcile()
		e.reconcile()
		f := e.get().Status.FullRestart
		Expect(f.Revision).To(BeEmpty())
		Expect(f.Failed).To(BeFalse())
		e.edit(withArg(""))
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", []string{argB})
		expectProgressing("RestartRequired", allowFullRestart)
	})

	It("does not go on without a token argument that somebody took out of the template, once it left the spec too", func() {
		running(withArg(argA))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg(argB)(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.while(func() bool { f := e.get().Status.FullRestart; return f == nil || f.Step != stepStarting }, e.tick)
		Expect(e.deletes()).To(HaveLen(3))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
		})
		restart := *e.sts().Spec.Template.DeepCopy()
		bare := *restart.DeepCopy()
		cmd := bare.Spec.Containers[0].Command
		bare.Spec.Containers[0].Command = slices.DeleteFunc(cmd, func(a string) bool { return a == argB })
		setTemplate(bare)
		for range 4 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart).NotTo(BeNil(), "not complete")
		Expect(e.deletes()).To(HaveLen(3), "nobody stopped")
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartTokenMissing"))
		Expect(e.condition("Degraded").Message).To(ContainSubstring("into both ha.extraArgs and the pod template"))

		By("the advice followed")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			withArg(argB)(c)
		})
		setTemplate(restart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", []string{argB})
	})

	It("starts another restart to the derived token when the argument is removed after such a failure", func() {
		failUnobserved()
		e.edit(withArg(""))
		for range 3 {
			e.tick()
		}
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartFailed"))
		Expect(e.condition("Degraded").Message).To(And(ContainSubstring("the token that the spec asks for"),
			ContainSubstring("in ha.extraArgs and in the pod template both those that this restart was started with")))
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", nil)
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceDerived))
	})

	// failKept lets a full restart for TLS fail before its revision is recorded, which keeps argA in the template: it left the
	// spec for a Secret that does not exist.
	failKept := func() {
		GinkgoHelper()
		e.running(3, func(c *v1alpha1.ArcadeDBCluster) {
			e.withHTTPSOnly(c)
			withArg(argA)(c)
		})
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
			e.withTLS(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.reconcile()
		e.reconcile()
		Expect(e.get().Status.FullRestart).NotTo(BeNil())
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		f := e.get().Status.FullRestart
		Expect(f.Failed).To(BeTrue())
		Expect(f.Revision).To(BeEmpty())
	}
	// setTokenArg replaces the token argument in the pod template, and "" takes it out.
	setTokenArg := func(arg string) {
		GinkgoHelper()
		t := *e.sts().Spec.Template.DeepCopy()
		cmd := slices.DeleteFunc(t.Spec.Containers[0].Command, func(a string) bool { return a == argA || a == argB })
		if arg != "" {
			cmd = append(cmd, arg)
		}
		t.Spec.Containers[0].Command = cmd
		setTemplate(t)
	}

	It("goes on when the StatefulSet controller is late with a restart that kept the token of the pod template", func() {
		failKept()
		By("edits that are not about the template, and an operator that stops after its first write")
		for _, policy := range []string{"Delete", "Retain"} {
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.PVCRetention = policy })
			e.stopAfterWrite = true
			e.reconcile()
			e.stopAfterWrite = false
			e.reconcile()
			Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
			Expect(string(e.sts().Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted)).To(Equal(policy), "at once: the cluster may be deleted next")
		}
		e.kube()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", []string{argA})
		Expect(e.sts().Annotations).NotTo(HaveKey("arcadedb.com/kept-token-generation"))
	})

	It("does not go on with a token argument that somebody put into the template after such a restart failed", func() {
		failKept()
		setTokenArg(argB)
		for range 4 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartFailed"))
	})

	It("does not move the members to the derived token without the annotation when the argument is gone everywhere", func() {
		failUnobserved()
		setTokenArg("")
		e.edit(withArg(""))
		for range 4 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceExtraArgs))
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartTokenMissing"))
		Expect(e.condition("Degraded").Message).To(ContainSubstring(allowFullRestart))

		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceDerived))
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", nil)
	})

	It("does not replace an expired certificate by a restart without a token", func() {
		e.running(3, func(c *v1alpha1.ArcadeDBCluster) {
			e.withTLS(c)
			withArg(argA)(c)
		})
		expiry := e.get().Status.TLS.NotAfter.Time
		e.now = expiry.Add(time.Hour)
		e.setSource(e.issue(e.ca, 3, func(o *tlstest.Options) { o.NotAfter = expiry.Add(90 * 24 * time.Hour) }))
		e.fake.Lock()
		for i := range 3 {
			e.fake.Errors[e.pod(i)] = errors.New("certificate has expired")
		}
		e.fake.Unlock()
		whole := *e.sts().Spec.Template.DeepCopy()
		setTokenArg("")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.reconcile()
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal(tokenArgs(whole.Spec)))
		e.while(func() bool { return len(e.deletes()) < 3 }, e.tick)
		e.fake.Lock()
		clear(e.fake.Errors)
		e.fake.Unlock()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsMount("", []string{argA})
	})

	// startUnwritten starts a restart from the generated token to argB, whose template is not written: the operator stopped, or
	// the write was refused. It returns the template that is still there.
	startUnwritten := func() corev1.PodTemplateSpec {
		GinkgoHelper()
		running(withGenerated)
		before := *e.sts().Spec.Template.DeepCopy()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			withArg(argB)(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		for e.get().Status.FullRestart == nil {
			e.reconcile()
		}
		setTemplate(before)
		return *e.sts().Spec.Template.DeepCopy()
	}

	It("does not replace the template by one without a token when the argument of a restart left the spec before it was written", func() {
		before := startUnwritten()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withGenerated(c)
		})
		for range 4 {
			e.tick()
			Expect(e.sts().Spec.Template).To(Equal(before))
		}
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartTokenMissing"))
		Expect(e.condition("Degraded").Message).To(And(ContainSubstring("ha.extraArgs"), ContainSubstring("step timeout"),
			Not(ContainSubstring("was changed"))))

		By("after the step timeout another restart uses the token of the spec")
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.condition("Degraded").Message).To(ContainSubstring(allowFullRestart))
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceGenerated))
		expectPodsMount(tokenMount(before.Spec), []string{tokenPathArg})
	})

	It("goes on when the argument that left the spec before the template was written is put back", func() {
		startUnwritten()
		e.edit(withArg(""))
		for range 2 {
			e.tick()
		}
		e.edit(withArg(argB))
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.deletes()).To(HaveLen(3))
		expectPodsMount("", []string{argB})
	})

	It("does not blame the backup before an upgrade for a restart that waits for a token", func() {
		failUnobserved()
		setTokenArg("")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
			withGate(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		for range 4 {
			e.tick()
		}
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Upgrading").Message).To(And(ContainSubstring("waits for a token"), ContainSubstring("ha.extraArgs"),
			Not(ContainSubstring("preUpgradeBackup"))))
	})

	It("starts no restart without a token for a new image while the token of the spec cannot be used", func() {
		failUnobserved()
		bare := *e.sts().Spec.Template.DeepCopy()
		bare.Spec.Containers[0].Command = slices.DeleteFunc(bare.Spec.Containers[0].Command, func(a string) bool { return a == argB })
		setTemplate(bare)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
			c.Spec.Image = otherImage
			c.Annotations[allowFullRestart] = annotationOn
		})
		for range 4 {
			e.tick()
		}
		Expect(templateImage(e.sts())).To(Equal(testImage))
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		Expect(e.condition("Degraded").Reason).To(Equal("FullRestartTokenMissing"))
		for _, t := range []string{v1alpha1.ConditionUpgrading, v1alpha1.ConditionDegraded} {
			Expect(e.condition(t).Message).To(And(ContainSubstring("ha.extraArgs"), ContainSubstring("Progressing")), t)
		}

		By("the Secret made: one restart for the token and the image")
		setUserToken(userTokenA)
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceSecret))
		Expect(templateImage(e.sts())).To(Equal(otherImage))
		expectPodsMount(e.get().Status.ClusterToken.SecretName, []string{tokenPathArg})
	})

	// deleteStatefulSet deletes the StatefulSet, as kubectl delete --cascade=orphan does, or with its pods.
	deleteStatefulSet := func(pods bool) {
		GinkgoHelper()
		Expect(k8sClient.Delete(ctx, e.sts())).To(Succeed())
		Expect(e.sts()).To(BeNil())
		if pods {
			for _, p := range e.pods() {
				Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
			}
		}
	}

	for _, tls := range []bool{false, true} {
		runningWithArg := func() {
			GinkgoHelper()
			if tls {
				e.running(3, func(c *v1alpha1.ArcadeDBCluster) {
					e.withTLS(c)
					withArg(argA)(c)
				})
				return
			}
			running(withArg(argA))
		}
		Context(fmt.Sprintf("with the token argument gone from the spec, TLS %t", tls), func() {
			It("does not create a deleted StatefulSet again without a token", func() {
				runningWithArg()
				e.edit(func(c *v1alpha1.ArcadeDBCluster) {
					withArg("")(c)
					withUserSecret(c)
				})
				e.tick()
				deleteStatefulSet(true)
				for range 3 {
					e.tick()
					Expect(e.sts()).To(BeNil())
				}
				Expect(e.condition("Degraded").Reason).To(Equal("ClusterTokenMissing"))
				Expect(e.condition("Degraded").Message).To(And(ContainSubstring("ha.extraArgs"), ContainSubstring(userName())))
				Expect(e.condition("Available").Status).To(Equal(metav1.ConditionFalse))
				Expect(e.get().Status.Members).To(HaveLen(3))
				expectHidden(argA)

				By("the replicas edited meanwhile: the volumes still have the peers of before")
				e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
				e.tick()
				Expect(e.get().Status.InitialPeers).To(Equal(int32(3)))
				e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 3 })

				By("a Secret that cannot be used")
				for _, bad := range []map[string][]byte{{"wrong": []byte(userTokenA)}, {tokenKey: []byte("tiny-secret")}} {
					e.setSecret(userName(), bad)
					e.tick()
					Expect(e.sts()).To(BeNil())
					Expect(e.condition("Degraded").Reason).To(Equal("ClusterTokenMissing"))
					Expect(e.condition("Degraded").Message).To(ContainSubstring(userName()))
				}
				expectHidden("tiny-secret")

				By("the Secret made: every member starts on it, without a full restart")
				setUserToken(userTokenA)
				e.settle()
				Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceSecret))
				Expect(e.get().Status.FullRestart).To(BeNil())
				expectPodsMount(e.get().Status.ClusterToken.SecretName, []string{tokenPathArg})
				Expect(e.condition("Degraded").Reason).To(Equal("AsExpected"))
				Expect(e.deletes()).To(BeEmpty())
			})

			It("creates a deleted StatefulSet with the argument once it is back", func() {
				runningWithArg()
				e.edit(func(c *v1alpha1.ArcadeDBCluster) {
					withArg("")(c)
					withUserSecret(c)
				})
				deleteStatefulSet(true)
				e.tick()
				Expect(e.sts()).To(BeNil())
				e.edit(func(c *v1alpha1.ArcadeDBCluster) {
					c.Spec.HA.ClusterToken = nil
					withArg(argA)(c)
				})
				e.settle()
				expectPodsMount("", []string{argA})
				Expect(e.condition("Degraded").Reason).To(Equal("AsExpected"))
			})

			It("creates a deleted StatefulSet with the token of the pods that still run", func() {
				runningWithArg()
				setUserToken(userTokenA)
				e.edit(func(c *v1alpha1.ArcadeDBCluster) {
					withArg("")(c)
					withUserSecret(c)
				})
				e.tick()
				whole := *e.sts().Spec.Template.DeepCopy()
				deleteStatefulSet(false)
				e.settle()
				Expect(e.sts().Spec.Template).To(Equal(whole))
				Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceExtraArgs))
				Expect(e.deletes()).To(BeEmpty())
				expectPodsMount("", []string{argA})

				By("the token of the spec still takes the annotation")
				e.annotate(allowFullRestart)
				e.settle()
				expectPodsMount(e.get().Status.ClusterToken.SecretName, []string{tokenPathArg})
			})

			It("puts the argument back into a pod template that somebody took it out of", func() {
				runningWithArg()
				whole := *e.sts().Spec.Template.DeepCopy()
				e.edit(withArg(""))
				e.tick()
				setTokenArg("")
				e.reconcile()
				Expect(e.sts().Spec.Template).To(Equal(whole))
				Expect(e.events()).To(ContainSubstring("ClusterTokenRestored"))
				e.settle()
				Expect(e.deletes()).To(BeEmpty())
				Expect(e.get().Status.Upgrade).To(BeNil())
				Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceExtraArgs))
				expectPodsMount("", []string{argA})
			})
		})
	}

	It("puts back the argument that somebody replaced in the template, also when a member has restarted on it", func() {
		running(withArg(argA))
		whole := *e.sts().Spec.Template.DeepCopy()
		setTokenArg(argB)
		Expect(k8sClient.Delete(ctx, e.pods()[e.pod(0)], client.GracePeriodSeconds(0))).To(Succeed())
		e.kube()
		Expect(tokenArgs(e.pods()[e.pod(0)].Spec)).To(Equal([]string{argB}))
		e.reconcile()
		Expect(e.sts().Spec.Template).To(Equal(whole))
		Expect(e.events()).To(ContainSubstring("ClusterTokenRestored"))
		e.kube()
		e.settle()
		expectPodsMount("", []string{argA})
		Expect(e.deletes()).To(HaveLen(1), "only the member on the other argument")
		expectHidden(argA, argB)
	})

	It("takes an argument out that somebody put into the template of a cluster with a generated token", func() {
		running(withGenerated)
		whole := *e.sts().Spec.Template.DeepCopy()
		setTokenArg(argB)
		e.settle()
		Expect(e.sts().Spec.Template).To(Equal(whole))
		Expect(e.deletes()).To(BeEmpty())
	})

	It("takes an added argument out of the template also when one of two members has restarted on it", func() {
		e.create(2, withGenerated)
		e.settle()
		e.expectAvailable()
		e.events()
		whole := *e.sts().Spec.Template.DeepCopy()
		setTokenArg(argB)
		Expect(k8sClient.Delete(ctx, e.pods()[e.pod(1)], client.GracePeriodSeconds(0))).To(Succeed())
		e.kube()
		Expect(tokenArgs(e.pods()[e.pod(1)].Spec)).To(ContainElement(argB))
		e.reconcile()
		Expect(e.sts().Spec.Template).To(Equal(whole))
		Expect(e.events()).To(ContainSubstring("ClusterTokenRestored"))
	})

	for _, arg := range []string{"", argB} {
		for _, repaired := range []bool{false, true} {
			It(fmt.Sprintf("goes back to the argument of the spec after most members restarted on another template, replaced %t, repaired %t",
				arg != "", repaired), func() {
				running(withArg(argA))
				whole := *e.sts().Spec.Template.DeepCopy()
				time.Sleep(1100 * time.Millisecond) // the time of creation has seconds only
				setTokenArg(arg)
				for i := range 2 {
					Expect(k8sClient.Delete(ctx, e.pods()[e.pod(i)], client.GracePeriodSeconds(0))).To(Succeed())
				}
				e.kube()
				Expect(tokenArgs(e.pods()[e.pod(0)].Spec)).NotTo(ContainElement(argA))
				if repaired {
					setTemplate(whole)
				}
				e.reconcile()
				Expect(e.sts().Spec.Template).To(Equal(whole))
				e.kube()
				e.settle()
				expectPodsMount("", []string{argA})
				Expect(e.deletes()).To(ConsistOf(HaveSuffix("-0"), HaveSuffix("-1")), "not the one that kept the argument")
			})
		}
	}

	It("puts the argument back behind the gate of a backup before an upgrade, and changes nothing else", func() {
		running(withArg(argA))
		whole := *e.sts().Spec.Template.DeepCopy()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withGate(c)
		})
		e.tick()
		setTokenArg("")
		for range 3 {
			e.tick()
		}
		Expect(e.sts().Spec.Template).To(Equal(whole))
		Expect(e.deletes()).To(BeEmpty())
	})

	It("puts the argument back in its place behind the gate, as another order would restart the members", func() {
		const other = "-Dfoo=1"
		running(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.HA.ExtraArgs = []string{argA, other} })
		whole := *e.sts().Spec.Template.DeepCopy()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ExtraArgs = []string{other}
			withGate(c)
		})
		e.tick()
		setTokenArg("")
		for range 3 {
			e.tick()
			Expect(e.sts().Spec.Template).To(Equal(whole))
		}
		Expect(e.deletes()).To(BeEmpty())
	})

	It("keeps the arguments out of the error when the API server refuses to put them back, and tries again after a conflict", func() {
		running(withArg(argA))
		setTokenArg("")
		var refuse error
		e.r.Client = interceptor.NewClient(watchClient(), interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*appsv1.StatefulSet); ok && refuse != nil {
					return refuse
				}
				return cl.Update(ctx, obj, opts...)
			},
		})
		refuse = apierrors.NewInvalid(statefulSetKind, e.name, field.ErrorList{field.Invalid(field.NewPath("spec"), argA, "bad "+argA)})
		_, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
		Expect(err).To(MatchError(ContainSubstring("put the token arguments back")))
		Expect(err.Error()).NotTo(ContainSubstring(argTokenA))

		refuse = apierrors.NewConflict(statefulSets, e.name, errors.New("changed"))
		res, err := e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueConflict))
		refuse = nil
		_, err = e.r.Reconcile(ctx, reconcile.Request{NamespacedName: e.key})
		Expect(err).NotTo(HaveOccurred())
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{argA}))
	})

	It("replaces a template that is changed too much to put the argument back into, and says so", func() {
		running(withArg(argA))
		t := *e.sts().Spec.Template.DeepCopy()
		t.Spec.Containers[0].Command = []string{"bin/server.sh"}
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withGate(c)
		})
		e.tick()
		setTemplate(t)
		e.events()
		e.reconcile()
		Expect(e.events()).To(And(ContainSubstring("ClusterTokenRestored"), ContainSubstring("PodTemplateReplaced")))
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{argA}))
		Expect(templateImage(e.sts())).To(Equal(testImage), "the image waits for the backup")
	})

	It("says of a cluster that never started only that its token cannot be used", func() {
		e.create(3, func(c *v1alpha1.ArcadeDBCluster) {
			e.withTLS(c)
			withArg(argA)(c)
		})
		e.tick()
		Expect(e.sts()).To(BeNil(), "it waits for its certificate")
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
		})
		e.tick()
		expectProgressing("TokenSecretMissing", "the members start once the token is good")
		Expect(e.events()).NotTo(ContainSubstring("ClusterTokenMissing"))
		setUserToken(userTokenA)
		e.setSource(e.issue(e.ca, 3))
		e.settle()
		expectPodsMount(e.get().Status.ClusterToken.SecretName, []string{tokenPathArg})
	})

	It("creates a deleted StatefulSet with the running token and not with another argument of the spec", func() {
		running(withArg(argA))
		e.edit(withArg(argB))
		e.tick()
		deleteStatefulSet(false)
		e.settle()
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{argA}))
		Expect(e.deletes()).To(BeEmpty())
		expectProgressing("RestartRequired", allowFullRestart)
	})

	It("starts every member on the derived token when nothing of the token argument is left and the spec asks for none", func() {
		running(withArg(argA))
		e.edit(withArg(""))
		deleteStatefulSet(true)
		e.settle()
		Expect(e.get().Status.ClusterToken.Source).To(Equal(sourceDerived))
		expectPodsMount("", nil)
	})

	It("does not create a StatefulSet that was deleted during a full restart without the token argument", func() {
		startUnwritten()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withGenerated(c)
		})
		deleteStatefulSet(false)
		for range 3 {
			e.tick()
			Expect(e.sts()).To(BeNil())
		}
		Expect(e.condition("Degraded").Reason).To(Equal("ClusterTokenMissing"))
		Expect(e.condition("Available").Status).To(Equal(metav1.ConditionTrue), "the members still run")
		expectHidden(argB)

		By("the step timeout: the restart has failed, and backups may run")
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.sts()).To(BeNil())
		Expect(restartRuns(e.get())).To(BeFalse())
		Expect(e.condition("Upgrading").Reason).To(Equal("FullRestartFailed"))
		reason, _ := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: "b", UID: "u"})
		Expect(reason).To(BeEmpty())
		Expect(e.condition("Degraded").Message).To(ContainSubstring(allowFullRestart))

		By("the argument put back a day later: nobody stops without the annotation")
		e.now = e.now.Add(24 * time.Hour)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			withArg(argB)(c)
		})
		for range 4 {
			e.tick()
		}
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Degraded").Reason).To(Equal("ClusterTokenMissing"))
		Expect(e.condition("Degraded").Message).To(And(ContainSubstring(allowFullRestart), ContainSubstring("every member stops")))
		expectHidden(argB)
		e.annotate(allowFullRestart)
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsMount("", []string{argB})
	})

	It("goes on with a rolling upgrade after the argument that was taken out of the template is back", func() {
		running(withArg(argA))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		e.while(func() bool { return len(e.deletes()) < 1 }, e.tick)
		setTokenArg("")
		e.edit(withArg(""))
		e.settle()
		Expect(templateImage(e.sts())).To(Equal(otherImage))
		expectPodsMount("", []string{argA})
		for name, p := range e.pods() {
			Expect(p.Spec.Containers[0].Image).To(Equal(otherImage), name)
		}
	})

	// lose deletes the StatefulSet and its pods, once the token argument has left the spec for a Secret that does not exist.
	lose := func() {
		GinkgoHelper()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
		})
		deleteStatefulSet(true)
		for range 2 {
			e.tick()
		}
		Expect(e.sts()).To(BeNil())
		Expect(e.condition("Degraded").Reason).To(Equal("ClusterTokenMissing"))
	}
	var run v1alpha1.RunRef
	// claim is what a run does that starts, and withArgA what the user does then.
	claim := func() {
		GinkgoHelper()
		b := &v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: e.name + "-run", Namespace: testNamespace},
			Spec: v1alpha1.ArcadeDBBackupSpec{ClusterRef: e.name}}
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
		b.Status.Phase = v1alpha1.PhaseRunning
		Expect(k8sClient.Status().Update(ctx, b)).To(Succeed())
		run = v1alpha1.RunRef{Kind: kindBackup, Name: b.Name, UID: b.UID}
		c := e.get()
		reason, _ := runBlocked(c, run)
		Expect(reason).To(BeEmpty())
		c.Status.ActiveRun = &run
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
	}
	withArgA := func(c *v1alpha1.ArcadeDBCluster) {
		c.Spec.HA.ClusterToken = nil
		withArg(argA)(c)
	}

	It("lets a run start while the StatefulSet waits during an upgrade, which then waits for the run", func() {
		running(withArg(argA))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Image = otherImage })
		e.while(func() bool { return len(e.deletes()) < 1 }, e.tick)
		deletes := len(e.deletes())
		lose()
		Expect(e.get().Status.Upgrade).NotTo(BeNil())
		e.now = e.now.Add(24 * time.Hour)
		e.tick()
		claim()
		e.edit(withArgA)
		e.reconcile()
		Expect(e.sts()).NotTo(BeNil())
		reason, _ := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: e.name + "-next", UID: "n"})
		Expect(reason).NotTo(BeEmpty())
		reason, _ = runBlocked(e.get(), run)
		Expect(reason).To(BeEmpty(), "it keeps the claim")
		for range 3 {
			e.tick()
		}
		Expect(e.condition("Upgrading").Reason).To(Equal("WaitingForRun"))
		Expect(e.deletes()).To(HaveLen(deletes))

		By("the run over: the wait does not count for the step timeout")
		e.now = e.now.Add(time.Hour)
		c := e.get()
		c.Status.ActiveRun = nil
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		// The pods are new, and the one that the upgrade waits for is not Ready yet.
		Expect(c.Status.Upgrade.CurrentPod).NotTo(BeEmpty())
		ready := func(is corev1.ConditionStatus) {
			GinkgoHelper()
			p := e.pods()[c.Status.Upgrade.CurrentPod]
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: is}}
			Expect(k8sClient.Status().Update(ctx, p)).To(Succeed())
		}
		ready(corev1.ConditionFalse)
		for range 2 {
			e.reconcile()
			Expect(e.condition("Upgrading").Reason).To(Equal("UpgradingPod"))
		}
		ready(corev1.ConditionTrue)
		e.settle()
		Expect(e.get().Status.Upgrade).To(BeNil())
		Expect(templateImage(e.sts())).To(Equal(otherImage))
	})

	It("lets a run start while the StatefulSet waits, also when a scale-down and an upgrade waited for the run before", func() {
		running(withArg(argA))
		claim()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Replicas = 2
			c.Spec.Image = otherImage
		})
		for range 3 {
			e.tick()
		}
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForRun"))
		lose()
		c := e.get()
		Expect(c.Status.ActiveRun).NotTo(BeNil())
		c.Status.ActiveRun = nil
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		e.tick()
		reason, _ := runBlocked(e.get(), v1alpha1.RunRef{Kind: kindBackup, Name: e.name + "-next", UID: "n"})
		Expect(reason).To(BeEmpty())
	})

	It("lets a run start while the StatefulSet waits during a scale-down, which then waits for the run", func() {
		running(withArg(argA))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
		e.reconcile()
		Expect(e.get().Status.ScaleDown).NotTo(BeNil())
		lose()
		Expect(e.get().Status.ScaleDown).NotTo(BeNil())

		By("the argument back: no run can start any more before the scale-down goes on")
		e.edit(withArgA)
		e.reconcile()
		reason, _ := runBlocked(e.get(), run)
		Expect(reason).To(Equal("WaitingForScaleDown"))
		Expect(e.get().Status.ScaleDown.StartedAt.IsZero()).To(BeTrue())
		lose()

		claim()
		e.edit(withArgA)
		for range 4 {
			e.reconcile()
			e.kube()
		}
		Expect(e.get().Status.ScaleDown.Removing).To(Equal(e.pod(2)))
		Expect(e.get().Status.ScaleDown.StartedAt.IsZero()).To(BeTrue(), "no peer was removed")
		Expect(*e.sts().Spec.Replicas).To(Equal(int32(3)))
		Expect(e.condition("Progressing").Reason).To(Equal("WaitingForRun"))
	})

	for _, pods := range []bool{false, true} {
		It(fmt.Sprintf("creates a deleted StatefulSet with the members of before and scales from there, pods deleted %t", pods), func() {
			running(withArg(argA))

			By("a scale-down below the majority: refused as always")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 1 })
			deleteStatefulSet(pods)
			for range 4 {
				e.tick()
			}
			Expect(*e.sts().Spec.Replicas).To(Equal(int32(3)))
			Expect(e.pods()).To(HaveLen(3))
			Expect(e.condition("Degraded").Reason).To(Equal("BelowMajority"))

			By("a scale-up")
			e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
			deleteStatefulSet(pods)
			e.reconcile()
			e.kube()
			e.settle()
			Expect(*e.sts().Spec.Replicas).To(Equal(int32(5)))
			Expect(e.pods()).To(HaveLen(5))
		})
	}

	It("creates a StatefulSet that was deleted right after a scale-up with the new members", func() {
		running(withArg(argA))
		before := e.get().Status.Members
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 5 })
		e.settle()
		Expect(e.pods()).To(HaveLen(5))
		c := e.get()
		c.Status.Members = before
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		deleteStatefulSet(false)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 3 })
		e.reconcile()
		Expect(*e.sts().Spec.Replicas).To(Equal(int32(5)))
	})

	It("creates a StatefulSet that was deleted while the members start with the token of the restart, not a later one", func() {
		running(withArg(argA))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg(argB)(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.while(func() bool { f := e.get().Status.FullRestart; return f == nil || f.Step != stepStarting }, e.tick)
		Expect(e.deletes()).To(HaveLen(3))
		whole := *e.sts().Spec.Template.DeepCopy()
		e.edit(withArg(argA))
		deleteStatefulSet(false)
		e.reconcile()
		Expect(e.sts().Spec.Template).To(Equal(whole))
		e.kube()
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsMount("", []string{argB})
		Expect(e.deletes()).To(HaveLen(3))
	})

	It("needs the annotation also when nobody was there to record that the restart failed", func() {
		startUnwritten()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withGenerated(c)
		})
		deleteStatefulSet(false)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		e.now = e.now.Add(24 * time.Hour)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			withArg(argB)(c)
		})
		for range 4 {
			e.tick()
		}
		Expect(e.sts()).To(BeNil())
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Degraded").Message).To(ContainSubstring(allowFullRestart))
	})

	It("needs the annotation for a failed restart also when one member is left and the replicas were lowered", func() {
		failUnobserved()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
		})
		deleteStatefulSet(false)
		for i := 1; i < 3; i++ {
			Expect(k8sClient.Delete(ctx, e.pods()[e.pod(i)], client.GracePeriodSeconds(0))).To(Succeed())
		}
		e.tick()
		Expect(e.sts()).To(BeNil())
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			withArg(argB)(c)
			c.Spec.Replicas = 1
		})
		for range 3 {
			e.tick()
		}
		Expect(e.sts()).To(BeNil())
		Expect(e.deletes()).To(BeEmpty())
		Expect(e.condition("Degraded").Message).To(ContainSubstring(allowFullRestart))
	})

	// holdDeletion keeps the pods in their deletion until the end of the spec, as on a lost node.
	holdDeletion := func(ordinals ...int) (release func()) {
		GinkgoHelper()
		set := func(finalizers ...string) {
			for _, i := range ordinals {
				if p := e.pods()[e.pod(i)]; p != nil {
					p.Finalizers = finalizers
					Expect(k8sClient.Update(ctx, p)).To(Succeed())
				}
			}
		}
		set("arcadedb.com/test")
		DeferCleanup(func() { set() })
		return func() { set() }
	}
	// leaveBehind is a cluster of one member after a full restart from argA to another token, with a pod of the scale-down before it.
	leaveBehind := func(to func(c *v1alpha1.ArcadeDBCluster)) (release func()) {
		GinkgoHelper()
		e.create(2, withArg(argA))
		e.settle()
		e.expectAvailable()
		release = holdDeletion(1)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Replicas = 1
			c.Annotations["arcadedb.com/force-scale-down"] = annotationOn
		})
		e.settle()
		Expect(*e.sts().Spec.Replicas).To(Equal(int32(1)))
		Expect(e.pods()[e.pod(1)].DeletionTimestamp).NotTo(BeNil())

		time.Sleep(1100 * time.Millisecond) // the time of creation has seconds only
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			to(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		for range 12 {
			e.tick()
		}
		Expect(e.get().Status.FullRestart).To(BeNil())
		Expect(tokenArgs(e.pods()[e.pod(1)].Spec)).To(Equal([]string{argA}))
		return release
	}

	It("does not count a pod that a scale-down left behind on the token of before", func() {
		leaveBehind(withArg(argB))
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{argB}))
		Expect(tokenArgs(e.pods()[e.pod(0)].Spec)).To(Equal([]string{argB}))
		Expect(e.events()).NotTo(ContainSubstring("ClusterTokenRestored"))

		By("the StatefulSet deleted: it comes back with the token of the member")
		deleteStatefulSet(false)
		e.reconcile()
		Expect(*e.sts().Spec.Replicas).To(Equal(int32(1)))
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{argB}))
	})

	It("does not scale up over a pod that a scale-down left behind on the token of before", func() {
		release := leaveBehind(withArg(argB))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
		for range 3 {
			e.tick()
			Expect(*e.sts().Spec.Replicas).To(Equal(int32(1)))
			Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{argB}))
		}
		Expect(e.condition("Progressing").Message).To(ContainSubstring(e.pod(1) + " is gone"))
		Expect(e.condition("Available").Status).To(Equal(metav1.ConditionTrue))
		release()
		e.settle()
		Expect(e.pods()).To(HaveLen(2))
		for _, p := range e.pods() {
			Expect(tokenArgs(p.Spec)).To(Equal([]string{argB}), p.Name)
		}
		Expect(e.events()).NotTo(ContainSubstring("ClusterTokenRestored"))
	})

	It("does not count a pod that a scale-down left behind when somebody raises the replicas of the StatefulSet", func() {
		leaveBehind(withArg(argB))
		sts := e.sts()
		two := int32(2)
		sts.Spec.Replicas = &two
		Expect(k8sClient.Update(ctx, sts)).To(Succeed())
		e.reconcile()
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{argB}))
		Expect(e.events()).NotTo(ContainSubstring("ClusterTokenRestored"))
	})

	It("scales up over a pod that is still being deleted with the token in use", func() {
		e.create(2, withArg(argA))
		e.settle()
		e.expectAvailable()
		holdDeletion(1)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.Replicas = 1
			c.Annotations["arcadedb.com/force-scale-down"] = annotationOn
		})
		e.settle()
		Expect(*e.sts().Spec.Replicas).To(Equal(int32(1)))

		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 2 })
		for range 3 {
			e.tick()
		}
		Expect(*e.sts().Spec.Replicas).To(Equal(int32(2)))
		Expect(e.pods()[e.pod(1)].DeletionTimestamp).NotTo(BeNil())
	})

	It("puts the argument back also when the replicas of the StatefulSet were edited with it", func() {
		running(withArg(argA))
		whole := *e.sts().Spec.Template.DeepCopy()
		sts := e.sts()
		sts.Spec.Replicas = new(int32)
		Expect(k8sClient.Update(ctx, sts)).To(Succeed())
		setTokenArg(argB)
		e.reconcile()
		Expect(e.sts().Spec.Template).To(Equal(whole))
		Expect(e.events()).To(ContainSubstring("ClusterTokenRestored"))
	})

	It("does not take the argument of a pod that a scale-down left behind next to a generated token", func() {
		leaveBehind(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withGenerated(c)
		})
		Expect(tokenArgs(e.pods()[e.pod(0)].Spec)).To(Equal([]string{tokenPathArg}))
		deleteStatefulSet(false)
		Expect(k8sClient.Delete(ctx, e.pods()[e.pod(0)], client.GracePeriodSeconds(0))).To(Succeed())
		e.reconcile()
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).To(Equal([]string{tokenPathArg}))
	})

	It("puts the argument back also when every member that has it is being deleted", func() {
		running(withArg(argA))
		whole := *e.sts().Spec.Template.DeepCopy()
		holdDeletion(0, 1, 2)
		for _, p := range e.pods() {
			Expect(k8sClient.Delete(ctx, p, client.GracePeriodSeconds(0))).To(Succeed())
			Expect(e.pods()[p.Name].DeletionTimestamp).NotTo(BeNil())
		}
		setTokenArg(argB)
		e.reconcile()
		Expect(e.sts().Spec.Template).To(Equal(whole))
		Expect(e.events()).To(ContainSubstring("ClusterTokenRestored"))
	})

	It("does not keep an annotation that was set before the restart failed for when the argument is back", func() {
		startUnwritten()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withGenerated(c)
		})
		deleteStatefulSet(false)
		e.tick()
		Expect(e.condition("Degraded").Message).To(ContainSubstring("one that is set earlier is removed"))
		e.annotate(allowFullRestart)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeFalse())
		Expect(e.get().Annotations).NotTo(HaveKey(allowFullRestart))
		e.now = e.now.Add(11 * time.Minute)
		e.tick()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		e.now = e.now.Add(24 * time.Hour)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			withArg(argB)(c)
		})
		for range 4 {
			e.tick()
		}
		Expect(e.sts()).To(BeNil())
		Expect(e.deletes()).To(BeEmpty())

		By("set after the failure, it stays until the argument is back")
		e.edit(withArg(""))
		e.annotate(allowFullRestart)
		e.tick()
		Expect(e.get().Annotations).To(HaveKey(allowFullRestart))
		e.edit(withArg(argB))
		e.settle()
		Expect(e.get().Status.FullRestart).To(BeNil())
		expectPodsMount("", []string{argB})
	})

	It("tells a run about every member that may still run while the StatefulSet waits", func() {
		running(withArg(argA))
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withArg("")(c)
			withUserSecret(c)
			c.Spec.Replicas = 2
		})
		deleteStatefulSet(false)
		// The pods still have the arguments, so the StatefulSet comes back; what counts here is the time without it.
		runs := &RunReconciler{APIReader: k8sClient, Endpoint: func(c *v1alpha1.ArcadeDBCluster, ordinal int32, _ bool) string { return podName(c, ordinal) }}
		members, err := runs.members(ctx, e.get())
		Expect(err).NotTo(HaveOccurred())
		Expect(members).To(HaveLen(3))
	})

	for _, pods := range []bool{false, true} {
		It(fmt.Sprintf("does not create a deleted StatefulSet with an argument that waits for the annotation, pods deleted %t", pods), func() {
			running(withGenerated)
			whole := *e.sts().Spec.Template.DeepCopy()
			e.edit(func(c *v1alpha1.ArcadeDBCluster) {
				c.Spec.HA.ClusterToken = nil
				withArg(argB)(c)
			})
			e.tick()
			deleteStatefulSet(pods)
			e.reconcile()
			Expect(e.sts().Spec.Template).To(Equal(whole))
			e.kube()
			e.settle()
			Expect(e.sts().Spec.Template).To(Equal(whole))
			Expect(e.deletes()).To(BeEmpty())
			expectProgressing("RestartRequired", allowFullRestart)
		})
	}

	It("does not create a deleted StatefulSet with an argument that came after a failed restart to another token", func() {
		running(withGenerated)
		setUserToken(userTokenA)
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			withUserSecret(c)
			c.Annotations[allowFullRestart] = annotationOn
		})
		e.while(func() bool { return e.get().Status.FullRestart == nil }, e.reconcile)
		e.now = e.now.Add(11 * time.Minute)
		e.reconcile()
		Expect(e.get().Status.FullRestart.Failed).To(BeTrue())
		e.edit(func(c *v1alpha1.ArcadeDBCluster) {
			c.Spec.HA.ClusterToken = nil
			withArg(argB)(c)
		})
		deleteStatefulSet(false)
		e.reconcile()
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).NotTo(ContainElement(argB))
		for range 4 {
			e.tick()
		}
		Expect(tokenArgs(e.sts().Spec.Template.Spec)).NotTo(ContainElement(argB))
		for name, p := range e.pods() {
			Expect(tokenArgs(p.Spec)).NotTo(ContainElement(argB), name)
		}
	})

	It("keeps other runs away from the backup before an upgrade while the StatefulSet waits", func() {
		running(withArg(argA))
		lose()
		c := e.get()
		own := v1alpha1.RunRef{Kind: kindBackup, Name: "own", UID: "o"}
		other := v1alpha1.RunRef{Kind: kindRestore, Name: e.name + "-restore", UID: "r"}
		Expect(first(runBlocked(c, other))).To(BeEmpty())
		c.Status.PreUpgrade = &v1alpha1.PreUpgradeState{Image: otherImage, BackupName: own.Name, BackupUID: own.UID, Phase: v1alpha1.PreUpgradeBackup}
		Expect(first(runBlocked(c, own))).To(BeEmpty())
		Expect(first(runBlocked(c, other))).To(Equal("WaitingForUpgrade"))
		c.Status.PreUpgrade.Phase = v1alpha1.PreUpgradeReady
		Expect(first(runBlocked(c, other))).To(Equal("WaitingForUpgrade"))
		c.Status.PreUpgrade.Phase = v1alpha1.PreUpgradePaused
		Expect(first(runBlocked(c, other))).To(BeEmpty())
	})

	It("keeps a template that was repaired to the argument of the spec when the only member runs another", func() {
		e.create(1, withArg(argA))
		e.settle()
		e.expectAvailable()
		whole := *e.sts().Spec.Template.DeepCopy()
		setTokenArg(argB)
		Expect(k8sClient.Delete(ctx, e.pods()[e.pod(0)], client.GracePeriodSeconds(0))).To(Succeed())
		e.kube()
		setTemplate(whole)
		e.events()
		e.reconcile()
		Expect(e.sts().Spec.Template).To(Equal(whole))
		Expect(e.events()).NotTo(ContainSubstring("ClusterTokenRestored"))
		e.kube()
		e.settle()
		Expect(tokenArgs(e.pods()[e.pod(0)].Spec)).To(Equal([]string{argA}))
	})

	It("keeps the size while the StatefulSet waits for its token, and scales once it is back", func() {
		running(withArg(argA))
		lose()
		e.edit(func(c *v1alpha1.ArcadeDBCluster) { c.Spec.Replicas = 1 })
		e.tick()
		e.edit(withArgA)
		for range 4 {
			e.tick()
		}
		Expect(*e.sts().Spec.Replicas).To(Equal(int32(3)))
		Expect(e.condition("Degraded").Reason).To(Equal("BelowMajority"))
	})
})

func TestCreatedReplicas(t *testing.T) {
	const last = "db-2"
	for _, tc := range []struct {
		members  int
		pods     int
		stops    bool // the last pod is being deleted
		step     string
		removing string
		want     int32
	}{
		{members: 0, want: 2},
		{members: 3, want: 3},
		{members: 3, removing: last, want: 3},
		{members: 3, step: stepTransferLeader, removing: last, want: 3},
		{members: 3, step: stepRemovePeer, removing: last, want: 3},
		{members: 3, step: stepShrinkStatefulSet, removing: last, want: 2},
		{members: 3, step: stepHandlePVC, removing: last, want: 2},
		{members: 2, step: stepHandlePVC, removing: last, want: 2},
		{members: 3, pods: 1, want: 3},
		{members: 1, pods: 3, want: 3},
		{members: 2, pods: 3, stops: true, want: 2},
		{members: 3, pods: 3, step: stepHandlePVC, removing: last, want: 2},
	} {
		c := &v1alpha1.ArcadeDBCluster{Spec: v1alpha1.ArcadeDBClusterSpec{Replicas: 2}}
		c.Status.Members = make([]v1alpha1.MemberStatus, tc.members)
		if tc.removing != "" {
			c.Status.ScaleDown = &v1alpha1.ScaleDownState{TargetReplicas: 2, Removing: tc.removing, Step: tc.step}
		}
		pods := make([]corev1.Pod, 0, tc.pods)
		for i := range tc.pods {
			pods = append(pods, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("db-%d", i)}})
		}
		if tc.stops {
			pods[len(pods)-1].DeletionTimestamp = &metav1.Time{Time: time.Now()}
		}
		if got := createdReplicas(c, pods); got != tc.want {
			t.Errorf("%d members, %d pods, removing %q at step %q: got %d, want %d", tc.members, tc.pods, tc.removing, tc.step, got, tc.want)
		}
	}
}

// first is the reason of runBlocked.
func first(reason, _ string) string { return reason }

func TestPodTokenArgs(t *testing.T) {
	now := time.Now()
	pod := func(ordinal, age int, args ...string) corev1.Pod {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("db-%d", ordinal), CreationTimestamp: metav1.NewTime(now.Add(-time.Duration(age) * time.Minute))},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: resources.ContainerName, Command: append([]string{"bin/server.sh"}, args...)}}},
		}
	}
	const a, b = "-Darcadedb.ha.clusterToken=a", "-Darcadedb.ha.clusterToken=b"
	argA, argB := []string{a}, []string{b}
	for name, tc := range map[string]struct {
		pods  []corev1.Pod
		spec  []string
		other bool // the token is not one of ha.extraArgs
		want  []string
	}{
		"no pod":                          {spec: argA},
		"none has any":                    {pods: []corev1.Pod{pod(0, 1), pod(1, 1)}, spec: argA},
		"the most":                        {pods: []corev1.Pod{pod(0, 9, b), pod(1, 1, a), pod(2, 1, a)}, want: argA},
		"a tie, the lower one restarted":  {pods: []corev1.Pod{pod(0, 1, b), pod(1, 9, a)}, want: argA},
		"a tie, the higher one restarted": {pods: []corev1.Pod{pod(0, 9, a), pod(1, 1, b)}, want: argA},
		"a tie of the same age":           {pods: []corev1.Pod{pod(1, 1, b), pod(0, 1, a)}, want: argA},
		"most restarted without":          {pods: []corev1.Pod{pod(0, 1), pod(1, 1), pod(2, 9, a)}, want: argA},
		"most restarted on others, the oldest has those of the spec": {pods: []corev1.Pod{pod(0, 1, b), pod(1, 1, b), pod(2, 9, a)}, spec: argA, want: argA},
		"most restarted on others, which the spec has too":           {pods: []corev1.Pod{pod(0, 1, b), pod(1, 9, a), pod(2, 9, a)}, spec: argB, want: argA},
		"all have others than the spec":                              {pods: []corev1.Pod{pod(0, 1, b), pod(1, 1, b)}, spec: argA, want: argB},
		"another token, one is left without":                         {pods: []corev1.Pod{pod(0, 9, a), pod(1, 9, a), pod(2, 1)}, other: true},
		"another token, all have some":                               {pods: []corev1.Pod{pod(0, 9, a), pod(1, 1, a)}, other: true, want: argA},
	} {
		if got := podTokenArgs(tc.pods, !tc.other, tc.spec); !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %v, want %v", name, got, tc.want)
		}
	}
}
