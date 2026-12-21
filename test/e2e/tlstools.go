//go:build e2e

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

package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

const (
	httpsPort = 2490
	raftPort  = 2434
	// tlsSource is the Secret cert-manager writes the certificate of the cluster to.
	tlsSource = clusterName + "-tls-source"
	// selfSigned is the Issuer that signs the test CAs.
	selfSigned = "self-signed"
	// h2Preface is what an HTTP/2 client, gRPC included, sends first: the preface and an empty SETTINGS frame.
	h2Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00"
	// h2Settings is the type of a SETTINGS frame, which a server answers the preface with.
	h2Settings = 0x04
)

// testCA is a CA of cert-manager in the namespace of a test, with an Issuer of the same name.
type testCA struct {
	name string
	cert *x509.Certificate
}

// newCA creates a self-signed CA and an Issuer that signs with it, and waits until the Issuer is ready.
func newCA(t *testing.T, ns, name string) *testCA {
	t.Helper()
	ctx := context.Background()
	signer := certManagerObject("Issuer", ns, selfSigned, map[string]any{"selfSigned": map[string]any{}})
	if err := k8s.Create(ctx, signer); client.IgnoreAlreadyExists(err) != nil {
		t.Fatalf("create Issuer %s: %v", selfSigned, err)
	}
	root := name + "-root"
	err := k8s.Create(ctx, certManagerObject("Certificate", ns, root, map[string]any{
		"isCA": true, "commonName": "e2e " + name, "secretName": root, "duration": "8760h",
		"privateKey": map[string]any{"algorithm": "ECDSA", "size": int64(256)},
		"issuerRef":  map[string]any{"name": selfSigned, "kind": "Issuer", "group": "cert-manager.io"},
	}))
	if err != nil {
		t.Fatalf("create the CA Certificate %s: %v", root, err)
	}
	issuer := certManagerObject("Issuer", ns, name, map[string]any{"ca": map[string]any{"secretName": root}})
	if err := k8s.Create(ctx, issuer); err != nil {
		t.Fatalf("create Issuer %s: %v", name, err)
	}
	waitFor(t, 2*time.Minute, "Issuer "+name+" ready", func() (bool, string) {
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(issuer), issuer); err != nil {
			return false, err.Error()
		}
		conditions, _, _ := unstructured.NestedSlice(issuer.Object, "status", "conditions")
		for _, c := range conditions {
			if m, ok := c.(map[string]any); ok && m["type"] == "Ready" && m["status"] == "True" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("conditions %v", conditions)
	})
	secret := &corev1.Secret{}
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: root}, secret); err != nil {
		t.Fatalf("read the CA %s: %v", root, err)
	}
	return &testCA{name: name, cert: firstCertificate(t, secret.Data["tls.crt"])}
}

func certManagerObject(kind, ns, name string, spec map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{}}
	if spec != nil {
		u.Object["spec"] = spec
	}
	u.SetAPIVersion("cert-manager.io/v1")
	u.SetKind(kind)
	u.SetNamespace(ns)
	u.SetName(name)
	return u
}

// withIssuer sets spec.tls to the Issuer of ca.
func withIssuer(ca *testCA) func(*v1alpha1.ArcadeDBClusterSpec) {
	return func(spec *v1alpha1.ArcadeDBClusterSpec) {
		spec.TLS = &v1alpha1.TLSSpec{IssuerRef: &v1alpha1.IssuerRef{Name: ca.name}}
	}
}

func firstCertificate(t *testing.T, data []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatal("no PEM certificate")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func pool(cas ...*testCA) *x509.CertPool {
	p := x509.NewCertPool()
	for _, ca := range cas {
		p.AddCert(ca.cert)
	}
	return p
}

// signedBy reports whether ca signed cert.
func signedBy(cert *x509.Certificate, ca *testCA) bool {
	return cert.CheckSignatureFrom(ca.cert) == nil
}

// httpsClient verifies the server by name with the CAs of roots.
func httpsClient(roots *x509.CertPool, serverName string, timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: serverName, MinVersion: tls.VersionTLS12},
	}}
}

// memberName is the DNS name the operator reaches a member by, which its certificate covers.
func memberName(ns, pod string) string {
	return fmt.Sprintf("%s.%s-headless.%s.svc", pod, clusterName, ns)
}

// servedCertificate connects to the HTTPS port of pod, verifies it by the name of the member with the CAs of roots, and
// returns the certificate it served after an answer to GET /api/v1/ready.
func servedCertificate(t *testing.T, ns, pod string, roots *x509.CertPool) *x509.Certificate {
	t.Helper()
	pf := startPortForwardTo(t, ns, "pod/"+pod, httpsPort)
	defer pf.stop()
	hc := httpsClient(roots, memberName(ns, pod), 10*time.Second)
	var served *x509.Certificate
	err := retry(time.Minute, func() error {
		resp, err := hc.Get(pf.httpsURL() + "/api/v1/ready")
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		served = resp.TLS.PeerCertificates[0]
		return nil
	})
	if err != nil {
		t.Fatalf("HTTPS on %s: %v", pod, err)
	}
	return served
}

// memberTLS is the client side of the Raft port of a member: the certificate and the CAs of the copy that pod mounts,
// which is what another member presents.
func memberTLS(t *testing.T, ns, pod string) *tls.Config {
	t.Helper()
	p := &corev1.Pod{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pod}, p); err != nil {
		t.Fatal(err)
	}
	name := resources.TLSSecretOf(&p.Spec)
	secret := &corev1.Secret{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, secret); err != nil {
		t.Fatalf("read the copy %q that %s mounts: %v", name, pod, err)
	}
	pair, err := tls.X509KeyPair(secret.Data["tls.crt"], secret.Data["tls.key"])
	if err != nil {
		t.Fatalf("the copy %q: %v", name, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(secret.Data[resources.CABundleKey]) {
		t.Fatalf("the copy %q has no CA", name)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{pair}, RootCAs: roots, ServerName: memberName(ns, pod) + ".cluster.local",
		NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS12,
	}
}

// raftAnswers sends the HTTP/2 preface to the Raft port of pod, in clear when config is nil, and reports whether the
// server answered it with SETTINGS, as gRPC does. A server that expects TLS closes a connection in clear.
func raftAnswers(t *testing.T, ns, pod string, config *tls.Config) (bool, string) {
	t.Helper()
	pf := startPortForwardTo(t, ns, "pod/"+pod, raftPort)
	defer pf.stop()
	var answered bool
	var said string
	// A port-forward may drop the first connection; a server that answers once has answered.
	for range 3 {
		answered, said = h2Answer(pf.addr(), config)
		if answered {
			break
		}
		time.Sleep(time.Second)
	}
	return answered, said
}

func h2Answer(addr string, config *tls.Config) (bool, string) {
	raw, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return false, err.Error()
	}
	conn := raw
	defer func() { _ = conn.Close() }()
	_ = raw.SetDeadline(time.Now().Add(10 * time.Second))
	if config != nil {
		tc := tls.Client(raw, config)
		if err := tc.Handshake(); err != nil {
			return false, "handshake: " + err.Error()
		}
		conn = tc
	}
	if _, err := io.WriteString(conn, h2Preface); err != nil {
		return false, "write: " + err.Error()
	}
	frame := make([]byte, 9)
	n, err := io.ReadFull(conn, frame)
	if err != nil {
		return false, fmt.Sprintf("read %d bytes %x: %v", n, frame[:n], err)
	}
	return frame[3] == h2Settings, fmt.Sprintf("frame header %x", frame)
}

// readiness watches the member pods and remembers the most that were not Ready at once, a missing one included.
type readiness struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	worst  int
	when   string
}

func watchReadiness(t *testing.T, ns string, members int) *readiness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &readiness{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		for ctx.Err() == nil {
			pods := &corev1.PodList{}
			labels := client.MatchingLabels{"app.kubernetes.io/name": "arcadedb", "app.kubernetes.io/instance": clusterName}
			if err := k8s.List(ctx, pods, client.InNamespace(ns), labels); err == nil {
				ready, states := 0, ""
				for i := range pods.Items {
					p := &pods.Items[i]
					if podReady(p) && p.DeletionTimestamp == nil {
						ready++
					}
					states += fmt.Sprintf(" %s ready=%v deleting=%v", p.Name, podReady(p), p.DeletionTimestamp != nil)
				}
				w.mu.Lock()
				if notReady := members - ready; notReady > w.worst {
					w.worst, w.when = notReady, time.Now().Format(time.TimeOnly)+":"+states
				}
				w.mu.Unlock()
			}
			select {
			case <-ctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	return w
}

// stop ends the watch and returns the most members that were not Ready at once, and when.
func (w *readiness) stop() (int, string) {
	w.cancel()
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.worst, w.when
}

// waitTLS waits, for up to upgradeTimeout, until the cluster is Available with n Ready members, no roll or full restart
// is open, every member mounts the copy the status names, and done holds.
func waitTLS(
	t *testing.T, ns string, n int, what string, done func(*v1alpha1.ArcadeDBCluster) bool,
) *v1alpha1.ArcadeDBCluster {
	t.Helper()
	var c *v1alpha1.ArcadeDBCluster
	start := time.Now()
	waitFor(t, upgradeTimeout, what, func() (bool, string) {
		c = getCluster(t, ns)
		msg := describeTLS(c)
		ready := 0
		for _, m := range c.Status.Members {
			if m.Ready {
				ready++
			}
		}
		if c.Status.ObservedGeneration != c.Generation ||
			!meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) ||
			len(c.Status.Members) != n || ready != n || c.Status.Upgrade != nil || c.Status.SecurityRoll != nil ||
			c.Status.FullRestart != nil || c.Status.TLS == nil {
			return false, msg
		}
		pods := memberPods(t, ns)
		if len(pods) != n {
			return false, msg
		}
		for i := range pods {
			if got := resources.TLSSecretOf(&pods[i].Spec); got != c.Status.TLS.SecretName || !podReady(&pods[i]) {
				return false, fmt.Sprintf("%s mounts %q, ready=%v; %s", pods[i].Name, got, podReady(&pods[i]), msg)
			}
		}
		return done(c), msg
	})
	t.Logf("%s after %s: %s", what, time.Since(start).Round(time.Second), describeTLS(c))
	return c
}

// copyCertificate returns the certificate in the copy that the status names.
func copyCertificate(t *testing.T, ns string, c *v1alpha1.ArcadeDBCluster) *x509.Certificate {
	t.Helper()
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: ns, Name: c.Status.TLS.SecretName}
	if err := k8s.Get(context.Background(), key, secret); err != nil {
		t.Fatalf("read the copy %q: %v", c.Status.TLS.SecretName, err)
	}
	return firstCertificate(t, secret.Data["tls.crt"])
}

func describeTLS(c *v1alpha1.ArcadeDBCluster) string {
	var b bytes.Buffer
	b.WriteString(describe(c))
	if s := c.Status.TLS; s != nil {
		fmt.Fprintf(&b, " tls={secret=%s https=%v replication=%v notAfter=%s}",
			s.SecretName, s.HTTPS, s.Replication, s.NotAfter.Format(time.RFC3339))
	}
	if s := c.Status.ClusterToken; s != nil {
		fmt.Fprintf(&b, " token={source=%s secret=%s}", s.Source, s.SecretName)
	}
	if s := c.Status.SecurityRoll; s != nil {
		fmt.Fprintf(&b, " securityRoll={kind=%s}", s.Kind)
	}
	if s := c.Status.FullRestart; s != nil {
		fmt.Fprintf(&b, " fullRestart={kind=%s step=%s failed=%v}", s.Kind, s.Step, s.Failed)
	}
	return b.String()
}

// closePlainHTTP keeps the operator off the HTTP port of the members with a NetworkPolicy, and returns what removes it.
// Everything else stays open: the HTTPS and Raft ports for anybody, and the HTTP port for the nodes (the probes of the
// kubelet) and every pod outside the namespace of the operator, such as the workers of a backup.
func closePlainHTTP(t *testing.T, ns string) (open func()) {
	t.Helper()
	ctx := context.Background()
	nodes := &corev1.NodeList{}
	if err := k8s.List(ctx, nodes); err != nil {
		t.Fatal(err)
	}
	notOperator := &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
		Key: corev1.LabelMetadataName, Operator: metav1.LabelSelectorOpNotIn, Values: []string{operatorNS},
	}}}
	plain := []networkingv1.NetworkPolicyPeer{{NamespaceSelector: notOperator}}
	for _, n := range nodes.Items {
		for _, a := range n.Status.Addresses {
			if a.Type != corev1.NodeInternalIP {
				continue
			}
			bits := "/32"
			if strings.Contains(a.Address, ":") {
				bits = "/128"
			}
			plain = append(plain, networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: a.Address + bits}})
		}
	}
	policy := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "e2e-close-plain-http-to-the-operator"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{
				"app.kubernetes.io/name": "arcadedb", "app.kubernetes.io/instance": clusterName,
			}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{Ports: tcpPorts(httpsPort, raftPort)},
				{Ports: tcpPorts(resources.HTTPPort), From: plain},
			},
		},
	}
	if err := k8s.Create(ctx, policy); err != nil {
		t.Fatalf("create the NetworkPolicy: %v", err)
	}
	t.Logf("the operator can no longer reach port %d of the members", resources.HTTPPort)
	return func() {
		t.Helper()
		if err := k8s.Delete(ctx, policy); client.IgnoreNotFound(err) != nil {
			t.Fatalf("delete the NetworkPolicy: %v", err)
		}
	}
}

func tcpPorts(numbers ...int32) []networkingv1.NetworkPolicyPort {
	tcp := corev1.ProtocolTCP
	ports := make([]networkingv1.NetworkPolicyPort, len(numbers))
	for i, n := range numbers {
		port := intstr.FromInt32(n)
		ports[i] = networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &port}
	}
	return ports
}

// generatedToken returns the token the operator generated for the cluster.
func generatedToken(t *testing.T, ns string) string {
	t.Helper()
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: ns, Name: clusterName + "-cluster-token"}
	if err := k8s.Get(context.Background(), key, secret); err != nil {
		t.Fatalf("read the generated token: %v", err)
	}
	token := strings.TrimSpace(string(secret.Data[resources.ClusterTokenKey]))
	if len(token) < 32 {
		t.Fatalf("the generated token has %d characters", len(token))
	}
	return token
}

// deleteSource deletes the Secret cert-manager wrote, so that it issues the certificate again, and returns when.
func deleteSource(t *testing.T, ns string) time.Time {
	t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: tlsSource}}
	if err := k8s.Delete(context.Background(), secret); err != nil {
		t.Fatalf("delete %s: %v", tlsSource, err)
	}
	return time.Now()
}
