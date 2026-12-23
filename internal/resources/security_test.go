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

package resources

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

const (
	tokenArg     = "-Darcadedb.ha.clusterToken=from-extra-args"
	tokenPathArg = "-Darcadedb.ha.clusterTokenPath=/somewhere/token"
	extraArg     = "-Dfoo=bar"
	argA         = "-Da"
	argB         = "-Db"
	tlsSecret    = "db-tls-1"
	tokenSecret  = "db-cluster-token-1"
	ownTokenArg  = "-Darcadedb.ha.clusterTokenPath=/etc/arcadedb/token/clusterToken"
)

var (
	httpsArgs = []string{
		"-Darcadedb.ssl.enabled=true",
		"-Darcadedb.ssl.keyStore=/etc/arcadedb/tls/keystore.p12",
		"-Darcadedb.ssl.trustStore=/etc/arcadedb/tls/truststore.p12",
		"-Djavax.net.ssl.keyStoreType=PKCS12",
		"-Djavax.net.ssl.trustStoreType=PKCS12",
		"-Darcadedb.server.httpsIncomingPort=2490",
	}
	replicationArgs = []string{
		"-Darcadedb.ha.tls.enabled=true",
		"-Darcadedb.ha.tls.mutualAuth=true",
		"-Darcadedb.ha.tls.certChainFile=/etc/arcadedb/tls/tls.crt",
		"-Darcadedb.ha.tls.privateKeyFile=/etc/arcadedb/tls/tls.key",
		"-Darcadedb.ha.tls.trustCertCollectionFile=/etc/arcadedb/tls/ca.crt",
	}
)

// plainCluster has a token argument between two other extra arguments.
func plainCluster() *v1alpha1.ArcadeDBCluster {
	c := cluster(3)
	c.Spec.HA.ExtraArgs = []string{extraArg, tokenArg, "-Xmx2g"}
	return c
}

func plainSettings() Settings { return Settings{TokenArgs: []string{tokenArg}} }

func template(c *v1alpha1.ArcadeDBCluster, s Settings) corev1.PodTemplateSpec {
	return StatefulSet(c, s).Spec.Template
}

// secretVolume is a read-only mount of a Secret that only its owner can read.
func secretVolume(name, secret, dir string) (corev1.Volume, corev1.VolumeMount) {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{
		Secret: &corev1.SecretVolumeSource{SecretName: secret, DefaultMode: new(int32(0o400))},
	}}, corev1.VolumeMount{Name: name, MountPath: dir, ReadOnly: true}
}

// The fixture was written by the release before TLS. A different template restarts every cluster when the operator is
// upgraded, so the fixture must never be written again to make this test pass.
func TestPlainTemplateIsUnchanged(t *testing.T) {
	g := NewWithT(t)
	want, err := os.ReadFile("testdata/template-plain.json")
	g.Expect(err).NotTo(HaveOccurred())
	got, err := json.MarshalIndent(template(plainCluster(), plainSettings()), "", "  ")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(got) + "\n").To(Equal(string(want)))
}

// Every case compares the whole template, so that nothing else may change: probes, server list and the rest.
func TestSettingsAddToTheTemplate(t *testing.T) {
	tlsVolume, tlsMount := secretVolume("tls", tlsSecret, "/etc/arcadedb/tls")
	tokenVolume, tokenMount := secretVolume("cluster-token", tokenSecret, "/etc/arcadedb/token")
	password := func(name string) corev1.EnvVar {
		return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: tlsSecret}, Key: "password",
		}}}
	}
	passwords := []corev1.EnvVar{password("arcadedb.ssl.keyStorePassword"), password("arcadedb.ssl.trustStorePassword")}
	httpsPort := corev1.ContainerPort{Name: "https", ContainerPort: 2490, Protocol: corev1.ProtocolTCP}

	for name, tc := range map[string]struct {
		settings Settings
		args     []string
		env      []corev1.EnvVar
		ports    []corev1.ContainerPort
		volumes  []corev1.Volume
		mounts   []corev1.VolumeMount
	}{
		"https": {
			settings: Settings{TLSSecret: tlsSecret, HTTPS: true},
			args:     httpsArgs, env: passwords, ports: []corev1.ContainerPort{httpsPort},
			volumes: []corev1.Volume{tlsVolume}, mounts: []corev1.VolumeMount{tlsMount},
		},
		"replication": {
			settings: Settings{TLSSecret: tlsSecret, Replication: true},
			args:     replicationArgs,
			volumes:  []corev1.Volume{tlsVolume}, mounts: []corev1.VolumeMount{tlsMount},
		},
		"token": {
			settings: Settings{TokenSecret: tokenSecret},
			args:     []string{ownTokenArg},
			volumes:  []corev1.Volume{tokenVolume}, mounts: []corev1.VolumeMount{tokenMount},
		},
		"all": {
			settings: Settings{TLSSecret: tlsSecret, HTTPS: true, Replication: true, TokenSecret: tokenSecret},
			args:     append(append(append([]string{}, httpsArgs...), replicationArgs...), ownTokenArg),
			env:      passwords, ports: []corev1.ContainerPort{httpsPort},
			volumes: []corev1.Volume{tlsVolume, tokenVolume}, mounts: []corev1.VolumeMount{tlsMount, tokenMount},
		},
		"a copy nothing uses": {settings: Settings{TLSSecret: tlsSecret}},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			c := cluster(3)
			want := template(c, Settings{})
			// Extra arguments stay last.
			c.Spec.HA.ExtraArgs = []string{extraArg}
			container := &want.Spec.Containers[0]
			container.Command = append(append(container.Command, tc.args...), extraArg)
			container.Env = append(container.Env, tc.env...)
			container.Ports = append(container.Ports, tc.ports...)
			container.VolumeMounts = append(container.VolumeMounts, tc.mounts...)
			want.Spec.Volumes = append(want.Spec.Volumes, tc.volumes...)

			g.Expect(template(c, tc.settings)).To(Equal(want))

			// And back. A copy that nothing mounts is not in the template.
			back := tc.settings
			if !back.UsesTLS() {
				back.TLSSecret = ""
			}
			g.Expect(TemplateSettings(&want.Spec)).To(Equal(back))
		})
	}
}

// A full restart tells a template of its own from one that somebody else changed by these, the token arguments included.
func TestTemplateSettingsHaveTheTokenArguments(t *testing.T) {
	g := NewWithT(t)
	plain := template(plainCluster(), plainSettings())
	g.Expect(TemplateSettings(&plain.Spec)).To(Equal(plainSettings()))
	own := Settings{TokenSecret: tokenSecret}
	mounted := template(cluster(3), own)
	g.Expect(TemplateSettings(&mounted.Spec)).To(Equal(own), "the argument of the copy is not one of extraArgs")
}

func TestTokenArgsOfTheSettingsReplaceTheExtraArgs(t *testing.T) {
	g := NewWithT(t)
	g.Expect(TokenArgs([]string{extraArg, tokenArg, "-Darcadedb.ha.clusterName=x", tokenPathArg})).To(Equal([]string{tokenArg, tokenPathArg}))
	g.Expect(TokenArgs([]string{extraArg})).To(BeEmpty())

	for name, tc := range map[string]struct {
		extra, token, want []string
	}{
		"equal, also apart from each other": {
			[]string{tokenArg, argA, tokenPathArg, argB}, []string{tokenArg, tokenPathArg}, []string{tokenArg, argA, tokenPathArg, argB},
		},
		"another value, in the place of the first": {
			[]string{argA, tokenArg, argB, tokenPathArg}, []string{"-Darcadedb.ha.clusterToken=in-use"}, []string{argA, "-Darcadedb.ha.clusterToken=in-use", argB},
		},
		"more than there were":  {[]string{tokenArg, argA}, []string{tokenPathArg, tokenArg}, []string{tokenPathArg, tokenArg, argA}},
		"removed from the spec": {[]string{argA, argB}, []string{tokenArg}, []string{argA, argB, tokenArg}},
		"added to the spec":     {[]string{argA, tokenArg, argB}, nil, []string{argA, argB}},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			c := cluster(3)
			base := len(args(c))
			c.Spec.HA.ExtraArgs = append([]string{}, tc.extra...)
			got := template(c, Settings{TokenArgs: tc.token}).Spec.Containers[0].Command
			g.Expect(got[base:]).To(Equal(tc.want))
			g.Expect(c.Spec.HA.ExtraArgs).To(Equal(tc.extra), "the spec is not the place to change")
		})
	}
}

func TestInUse(t *testing.T) {
	g := NewWithT(t)
	live := StatefulSet(plainCluster(), plainSettings())

	c := cluster(3)
	g.Expect(InUse(c, live)).To(Equal(plainSettings()), "the spec has no token arguments any more")

	c.Status.TLS = &v1alpha1.TLSStatus{SecretName: tlsSecret, HTTPS: true, Replication: true}
	c.Status.ClusterToken = &v1alpha1.ClusterTokenStatus{Source: v1alpha1.TokenGenerated, SecretName: tokenSecret}
	want := Settings{TLSSecret: tlsSecret, HTTPS: true, Replication: true, TokenSecret: tokenSecret}
	live = StatefulSet(c, want)
	got := InUse(c, live)
	g.Expect(got).To(Equal(want), "the argument of the copy is not one of extraArgs")
	g.Expect(StatefulSet(c, got)).To(Equal(live))
}

// Somebody deleted the StatefulSet: the new one must not lose the token of the spec.
func TestInUseWithoutStatefulSet(t *testing.T) {
	NewWithT(t).Expect(InUse(plainCluster(), nil)).To(Equal(plainSettings()))
}

func TestServesHTTPS(t *testing.T) {
	g := NewWithT(t)
	pod := func(s Settings) *corev1.Pod { return &corev1.Pod{Spec: template(cluster(1), s).Spec} }
	g.Expect(ServesHTTPS(pod(Settings{TLSSecret: tlsSecret, HTTPS: true}))).To(BeTrue())
	g.Expect(ServesHTTPS(pod(Settings{TLSSecret: tlsSecret, Replication: true}))).To(BeFalse())
	g.Expect(ServesHTTPS(&corev1.Pod{})).To(BeFalse())

	// An injected proxy can have a port of that name, and comes first or last.
	proxy := corev1.Container{Name: "proxy", Ports: []corev1.ContainerPort{{Name: httpsPortName, ContainerPort: 8443}}}
	plain, secure := pod(Settings{}), pod(Settings{TLSSecret: tlsSecret, HTTPS: true})
	for _, p := range []*corev1.Pod{plain, secure} {
		p.Spec.Containers = append(append([]corev1.Container{proxy}, p.Spec.Containers...), proxy)
	}
	g.Expect(ServesHTTPS(plain)).To(BeFalse())
	g.Expect(ServesHTTPS(secure)).To(BeTrue())
}

func TestServicesHaveHTTPSOnlyWithHTTPS(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	https := corev1.ServicePort{Name: httpsPortName, Port: 2490, TargetPort: intstr.FromString(httpsPortName), Protocol: corev1.ProtocolTCP}
	for _, render := range []func(*v1alpha1.ArcadeDBCluster, Settings) *corev1.Service{HeadlessService, ClientService} {
		plain := render(c, Settings{TLSSecret: tlsSecret, Replication: true})
		g.Expect(plain.Spec.Ports).NotTo(ContainElement(HaveField("Name", httpsPortName)))
		with := render(c, Settings{TLSSecret: tlsSecret, HTTPS: true})
		g.Expect(with.Spec.Ports).To(Equal(append(plain.Spec.Ports, https)))
	}
}

func TestPodNamesAreTheHostsOfTheEndpointAndTheServerList(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	names := PodNames(c, 1)
	g.Expect(names).To(Equal([]string{"db-1.db-headless.ns.svc", "db-1.db-headless.ns.svc.cluster.local"}))
	g.Expect(PodEndpoint(c, 1, false)).To(Equal("http://" + names[0] + ":2480"))
	g.Expect(PodEndpoint(c, 1, true)).To(Equal("https://" + names[0] + ":2490"))
	g.Expect(serverListOf(c)[1]).To(Equal(names[1] + ":2434:2480"))
}

func certificateCluster() *v1alpha1.ArcadeDBCluster {
	c := cluster(3)
	c.Spec.TLS = &v1alpha1.TLSSpec{
		IssuerRef:     &v1alpha1.IssuerRef{Name: "my-ca", Kind: "ClusterIssuer", Group: "cert-manager.io"},
		ExtraDNSNames: []string{"db.example.com"},
	}
	return c
}

func TestCertificate(t *testing.T) {
	g := NewWithT(t)
	c := certificateCluster()
	cert := Certificate(c)
	g.Expect(cert.GetAPIVersion()).To(Equal("cert-manager.io/v1"))
	g.Expect(cert.GetKind()).To(Equal("Certificate"))
	g.Expect(cert.GetName()).To(Equal("db"))
	g.Expect(cert.GetNamespace()).To(Equal("ns"))
	g.Expect(cert.GetLabels()).To(Equal(Labels(c)))
	// The whole spec: no commonName, which is limited to 64 characters, and no duration.
	g.Expect(cert.Object["spec"]).To(Equal(map[string]any{
		"secretName": "db-tls-source",
		"issuerRef":  map[string]any{"name": "my-ca", "kind": "ClusterIssuer", "group": "cert-manager.io"},
		"privateKey": map[string]any{"algorithm": "ECDSA", "size": int64(256), "encoding": "PKCS8"},
		"usages":     []any{"digital signature", "server auth", "client auth"},
		"dnsNames": []any{
			"db", "db.ns", "db.ns.svc", "db.ns.svc.cluster.local",
			"*.db-headless.ns.svc", "*.db-headless.ns.svc.cluster.local",
			"localhost", "db.example.com",
		},
	}))
	// Unstructured content that is not JSON panics here.
	g.Expect(cert.DeepCopy()).To(Equal(cert))
}

// The names asked for must satisfy the operator's own check of the certificate.
func TestCertificateNamesCoverEveryMember(t *testing.T) {
	g := NewWithT(t)
	c := certificateCluster()
	pair := tlstest.NewCA(t, "ca").Issue(tlstest.Options{DNSNames: CertificateNames(c)})
	m, err := tlsmaterial.Parse(pair.CertPEM, pair.KeyPEM, tlstest.NewCA(t, "other").PEM())
	g.Expect(err).NotTo(HaveOccurred())
	for _, ordinal := range []int32{0, 1, 12} {
		for _, name := range PodNames(c, ordinal) {
			g.Expect(m.Chain[0].VerifyHostname(name)).To(Succeed())
		}
	}
}

func testMaterial(t *testing.T) *tlsmaterial.Material {
	t.Helper()
	ca := tlstest.NewCA(t, "ca")
	pair := ca.Issue(tlstest.Options{})
	m, err := tlsmaterial.Parse(pair.CertPEM, pair.KeyPEM, ca.PEM())
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestTLSCopy(t *testing.T) {
	g := NewWithT(t)
	c, m := cluster(3), testMaterial(t)
	s, err := TLSCopy(c, m, "store-password")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(s.Name).To(Equal("db-tls-" + m.Hash()))
	g.Expect(s.Namespace).To(Equal("ns"))
	g.Expect(s.Labels).To(Equal(Labels(c)))
	g.Expect(s.Immutable).To(HaveValue(BeTrue()))
	g.Expect(s.Data).To(HaveKeyWithValue("password", []byte("store-password")))

	// Every file the server is told to read is in the copy.
	files := 0
	for _, arg := range template(c, Settings{TLSSecret: s.Name, HTTPS: true, Replication: true}).Spec.Containers[0].Command {
		if _, file, ok := strings.Cut(arg, "=/etc/arcadedb/tls/"); ok {
			g.Expect(s.Data).To(HaveKey(file))
			files++
		}
	}
	g.Expect(files).To(Equal(5))
}

func TestTheCopyIsFoundInTheTemplate(t *testing.T) {
	g := NewWithT(t)
	c, m := plainCluster(), testMaterial(t)
	secret, err := TLSCopy(c, m, "password")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(secret.Name).To(Equal(TLSCopyName(c, m)))

	for _, s := range []Settings{{TLSSecret: secret.Name, HTTPS: true}, {TLSSecret: secret.Name, Replication: true}} {
		g.Expect(s.UsesTLS()).To(BeTrue())
		s.TokenSecret = tokenSecret
		pod := template(c, s).Spec
		g.Expect(TLSSecretOf(&pod)).To(Equal(secret.Name))
		g.Expect(MountsSecret(&pod, secret.Name)).To(BeTrue())
		g.Expect(MountsSecret(&pod, tokenSecret)).To(BeTrue())
		g.Expect(MountsSecret(&pod, "other")).To(BeFalse())
	}

	// After HTTPS off the status still names the copy, but a new pod has nothing of it.
	off := Settings{TLSSecret: secret.Name}
	g.Expect(off.UsesTLS()).To(BeFalse())
	pod := template(c, off).Spec
	g.Expect(TLSSecretOf(&pod)).To(BeEmpty())
	g.Expect(MountsSecret(&pod, secret.Name)).To(BeFalse())
}

func TestTokenCopy(t *testing.T) {
	g := NewWithT(t)
	c := cluster(3)
	s := TokenCopy(c, "a-token", "x7k2p")
	g.Expect(s.Name).To(Equal("db-cluster-token-x7k2p"))
	g.Expect(s.Namespace).To(Equal("ns"))
	g.Expect(s.Labels).To(Equal(Labels(c)))
	g.Expect(s.Immutable).To(HaveValue(BeTrue()))
	g.Expect(s.Data).To(Equal(map[string][]byte{"clusterToken": []byte("a-token")}))
}

// The headless Service allows a cluster name of 54 characters. Nothing added for TLS may allow less.
func TestNamesFitTheLongestClusterName(t *testing.T) {
	g := NewWithT(t)
	c := certificateCluster()
	c.Name, c.Namespace = strings.Repeat("n", 54), strings.Repeat("s", 63)
	g.Expect(validation.IsDNS1035Label(HeadlessName(c))).To(BeEmpty())
	tls, err := TLSCopy(c, testMaterial(t), "store-password")
	g.Expect(err).NotTo(HaveOccurred())
	source := Certificate(c).Object["spec"].(map[string]any)["secretName"].(string)
	for _, name := range []string{tls.Name, TokenCopy(c, "a-token", "x7k2p").Name, source} {
		g.Expect(validation.IsDNS1123Subdomain(name)).To(BeEmpty(), name)
	}
	for _, name := range CertificateNames(c) {
		if strings.HasPrefix(name, "*.") {
			g.Expect(validation.IsWildcardDNS1123Subdomain(name)).To(BeEmpty(), name)
		} else {
			g.Expect(validation.IsDNS1123Subdomain(name)).To(BeEmpty(), name)
		}
	}
}

// Whatever the settings before and after, the result is the template that is rendered with the new ones.
func TestWithSettingsChangesOnlyTheSettings(t *testing.T) {
	const copyA, copyB = "tls-a", "tls-b"
	const argA, argB = "-Darcadedb.ha.clusterToken=a", "-Darcadedb.ha.clusterToken=b"
	all := map[string]Settings{
		"plain":          plainSettings(),
		"HTTPS":          {TLSSecret: copyA, HTTPS: true},
		"replication":    {TLSSecret: copyA, Replication: true},
		"both":           {TLSSecret: copyA, HTTPS: true, Replication: true},
		"another copy":   {TLSSecret: copyB, HTTPS: true, Replication: true},
		"token":          {TokenSecret: "token-a"},
		"everything":     {TLSSecret: copyB, HTTPS: true, Replication: true, TokenSecret: "token-b"},
		"token argument": {TokenArgs: []string{argA}},
		"another one":    {TokenArgs: []string{argB}, TLSSecret: copyA, HTTPS: true},
	}
	for from, before := range all {
		for to, after := range all {
			t.Run(from+" to "+to, func(t *testing.T) {
				g := NewWithT(t)
				c := plainCluster()
				c.Spec.HA.ExtraArgs = []string{"-Dfirst=1", "-Dlast=2"}
				live := StatefulSet(c, before).Spec.Template
				unchanged := *live.DeepCopy()
				got, ok := WithSettings(live, after)
				g.Expect(ok).To(BeTrue())
				g.Expect(got).To(Equal(StatefulSet(c, after).Spec.Template))
				g.Expect(live).To(Equal(unchanged), "the input stays")
			})
		}
	}
	t.Run("a template of somebody else", func(t *testing.T) {
		live := StatefulSet(plainCluster(), plainSettings()).Spec.Template
		live.Spec.Containers[0].Command = []string{"sleep"}
		if _, ok := WithSettings(live, plainSettings()); ok {
			t.Error("accepted")
		}
	})
}
