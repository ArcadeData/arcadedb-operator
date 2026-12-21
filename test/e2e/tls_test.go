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
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/security"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

// replicationTLSImage runs the tests with encrypted replication. It cannot be 26.12.1 (startImage): on amd64 that
// image hangs when Raft loads its TLS library (netty-tcnative 2.0.84), elects no leader and is never Ready. The fix is
// in 27.1.1 (netty-tcnative 2.0.85).
// TODO: use arcadedata/arcadedb:27.1.1 once it is released.
var replicationTLSImage = backupImage

// TestTLSFromCertManager: a new three-member cluster with a certificate of cert-manager serves HTTPS on every member
// and refuses Raft in clear. A fourth member is covered by the same certificate. A backup and a restore reach the
// members over HTTPS only.
func TestTLSFromCertManager(t *testing.T) {
	s3 := openStore(t)
	ns := newNamespace(t, "e2e-tls")
	ca := newCA(t, ns, "ca-a")
	newClusterIn(t, ns, backupImage, 3, withIssuer(ca), fetchesLocalURLs)
	c := waitTLS(t, ns, 3, "a cluster with TLS", func(c *v1alpha1.ArcadeDBCluster) bool {
		return c.Status.TLS.HTTPS && c.Status.TLS.Replication &&
			meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionTLSReady)
	})
	if s := c.Status.ClusterToken; s == nil || s.Source != v1alpha1.TokenGenerated {
		t.Errorf("a new cluster runs on the token %+v, want a generated one", s)
	}
	inCopy := copyCertificate(t, ns, c)
	for _, pod := range podNames(3) {
		checkMemberTLS(t, ns, pod, ca, inCopy.SerialNumber.String())
	}

	setReplicas(t, ns, 4)
	waitTLS(t, ns, 4, "four members", func(*v1alpha1.ArcadeDBCluster) bool { return true })
	checkMemberTLS(t, ns, podNames(4)[3], ca, inCopy.SerialNumber.String())
	if peers := clusterPeers(t, ns, getCluster(t, ns).Status.Leader); len(peers) != 4 {
		t.Errorf("the leader lists %d peers, want 4: %v", len(peers), peers)
	}

	createDatabase(t, ns, orders, 200, 100)
	setS3Secret(t, ns, s3OperatorSecret)
	dest := destination()
	b := createBackup(t, ns, "over-https", &dest)
	st := wantPhase(t, b, v1alpha1.PhaseSucceeded, "1 databases")
	s3.holds(st)
	checkWorkerConfig(t, b, 4)
	r := createRestore(t, ns, "over-https", v1alpha1.RestoreSource{BackupRef: b.Name},
		v1alpha1.RestoreDatabase{Name: orders, TargetName: "restored"})
	wantPhase(t, r, v1alpha1.PhaseSucceeded, "1 databases")
	checkWorkerConfig(t, r, 4)
	checkRecords(t, ns, podNames(4), map[string]int{orders: 200, "restored": 200})
	noSecretShown(t, ns, generatedToken(t, ns))
}

// TestRenewalAndNewCA: under the write load over HTTPS, cert-manager issues the certificate again, and then the cluster
// moves to another CA. Every acknowledged write is there, and never were two members not Ready at once. The operator
// cannot reach the HTTP port of the members, so it does the three rolls over HTTPS.
func TestRenewalAndNewCA(t *testing.T) {
	ns := newNamespace(t, "e2e-renewal")
	a, b := newCA(t, ns, "ca-a"), newCA(t, ns, "ca-b")
	newClusterIn(t, ns, replicationTLSImage, 3, withIssuer(a))
	c := waitTLS(t, ns, 3, "a cluster with TLS", func(c *v1alpha1.ArcadeDBCluster) bool {
		return c.Status.TLS.HTTPS && c.Status.TLS.Replication
	})
	first, firstCopy := copyCertificate(t, ns, c), c.Status.TLS.SecretName
	defer closePlainHTTP(t, ns)()

	load := StartWriteLoadHTTPS(t, ns, clusterName, rootPassword, pool(a, b))
	defer func() {
		if load != nil {
			load.Stop()
		}
	}()
	waitWrites(t, load, 20)
	watch := watchReadiness(t, ns, 3)
	defer watch.stop()

	since := deleteSource(t, ns)
	c = waitTLS(t, ns, 3, "the renewed certificate on every member", func(c *v1alpha1.ArcadeDBCluster) bool {
		return c.Status.TLS.SecretName != firstCopy
	})
	renewed := copyCertificate(t, ns, c)
	if renewed.SerialNumber.Cmp(first.SerialNumber) == 0 || !signedBy(renewed, a) {
		t.Fatalf("the renewed certificate is serial %s of %s, before it was %s",
			renewed.SerialNumber, renewed.Issuer, first.SerialNumber)
	}
	if n := eventCount(t, ns, since, "SecurityRollStarted"); n != 1 {
		t.Errorf("%d rolling restarts for the renewal, want 1", n)
	}
	waitWrites(t, load, load.Acked()+20)

	since = time.Now()
	patchCluster(t, ns, fmt.Sprintf(`{"spec":{"tls":{"issuerRef":{"name":%q}}}}`, b.name))
	waitTLS(t, ns, 3, "the certificate of the new CA on every member", func(c *v1alpha1.ArcadeDBCluster) bool {
		return signedBy(copyCertificate(t, ns, c), b)
	})
	// First every member trusts both CAs, then every member gets the new certificate.
	if n := eventCount(t, ns, since, "SecurityRollStarted"); n != 2 {
		t.Errorf("%d rolling restarts for the new CA, want 2", n)
	}
	for _, pod := range podNames(3) {
		if served := servedCertificate(t, ns, pod, pool(b)); !signedBy(served, b) {
			t.Errorf("%s serves a certificate of %s", pod, served.Issuer)
		}
	}
	waitWrites(t, load, load.Acked()+20)
	acked := load.Stop()
	load = nil
	VerifyAcked(t, ns, podNames(3), rootPassword, acked)
	worst, when := watch.stop()
	if worst > 1 {
		t.Errorf("%d members were not Ready at once, at %s", worst, when)
	}
	t.Logf("at most %d member was not Ready at once", worst)
	noSecretShown(t, ns, generatedToken(t, ns))
}

// TestTurnOnTLSAndToken: a plain cluster with data and the derived token, as the operator before this one made it,
// gets TLS. HTTPS rolls on by itself; replication waits for the annotation, which then also takes the cluster token of
// its own in one full restart. The data is there, and a follower forwards a write to the leader over HTTPS with the
// new token.
func TestTurnOnTLSAndToken(t *testing.T) {
	ns := newNamespace(t, "e2e-turn-on")
	ca := newCA(t, ns, "ca-a")
	// The operator before this one gave no cluster a token: its status has the initial peers and no clusterToken.
	startOperator := stopOperator(t)
	newClusterIn(t, ns, replicationTLSImage, 3)
	mustKubectl(t, "-n", ns, "patch", "arcadedbcluster", clusterName, "--subresource=status", "--type=merge",
		"-p", `{"status":{"initialPeers":3}}`)
	startOperator()
	waitAvailable(t, ns, 3)
	createDatabase(t, ns, orders, 100, 100)
	if err := tokenSecret(ns); !apierrors.IsNotFound(err) {
		t.Fatalf("a cluster of before has the generated token Secret (error %v)", err)
	}
	if ok, said := raftAnswers(t, ns, podNames(3)[0], nil); !ok {
		t.Fatalf("the Raft port of a plain cluster does not answer in clear: %s", said)
	}
	// The control of the NetworkPolicy below: without HTTPS it locks the operator out.
	open := closePlainHTTP(t, ns)
	waitFor(t, 3*time.Minute, "the operator locked out of the members in clear", func() (bool, string) {
		c := getCluster(t, ns)
		return meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionAvailable), describe(c)
	})
	open()
	waitAvailable(t, ns, 3)

	since := time.Now()
	patchCluster(t, ns, fmt.Sprintf(`{"spec":{"tls":{"issuerRef":{"name":%q}}}}`, ca.name))
	c := waitTLS(t, ns, 3, "HTTPS on every member", func(c *v1alpha1.ArcadeDBCluster) bool {
		ready := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionTLSReady)
		return c.Status.TLS.HTTPS && ready != nil && ready.Reason == "RestartRequired"
	})
	if c.Status.TLS.Replication {
		t.Error("the replication was encrypted without the annotation")
	}
	if s := c.Status.ClusterToken; s == nil || s.Source != v1alpha1.TokenDerived {
		t.Errorf("the cluster runs on the token %+v, want the derived one", s)
	}
	if n := eventCount(t, ns, since, "FullRestartStarted"); n != 0 {
		t.Errorf("%d full restarts without the annotation", n)
	}
	for _, pod := range podNames(3) {
		if served := servedCertificate(t, ns, pod, pool(ca)); !signedBy(served, ca) {
			t.Errorf("%s serves a certificate of %s", pod, served.Issuer)
		}
	}
	if ok, said := raftAnswers(t, ns, podNames(3)[0], nil); !ok {
		t.Errorf("the replication is no longer in clear before the full restart: %s", said)
	}

	// From here on the operator has HTTPS only: the full restart starts from an Available cluster, and its end needs
	// every member to answer the operator.
	defer closePlainHTTP(t, ns)()
	since, before := time.Now(), podIdentities(t, ns)
	patchCluster(t, ns, fmt.Sprintf(`{"metadata":{"annotations":{%q:"true"}},"spec":{"ha":{"clusterToken":{}}}}`,
		security.AnnotationAllowFullRestart))
	c = waitTLS(t, ns, 3, "encrypted replication and the token on every member", func(c *v1alpha1.ArcadeDBCluster) bool {
		token := c.Status.ClusterToken
		return c.Status.TLS.Replication && token != nil && token.Source == v1alpha1.TokenGenerated
	})
	if n := eventCount(t, ns, since, "FullRestartStarted"); n != 1 {
		t.Errorf("%d full restarts, want 1", n)
	}
	if _, ok := c.Annotations[security.AnnotationAllowFullRestart]; ok {
		t.Error("the annotation is still there after the full restart")
	}
	after := podIdentities(t, ns)
	for pod, id := range before {
		if after[pod] == id {
			t.Errorf("%s did not restart: %s", pod, id)
		}
	}
	if err := tokenSecret(ns); err != nil {
		t.Errorf("the generated token: %v", err)
	}
	for _, pod := range podNames(3) {
		checkMemberTLS(t, ns, pod, ca, "")
	}
	checkRecords(t, ns, podNames(3), map[string]int{orders: 100})

	follower := ""
	for _, m := range c.Status.Members {
		if m.Pod != c.Status.Leader {
			follower = m.Pod
			break
		}
	}
	// The member says itself that it is a follower, right before the write that it has to forward.
	for _, p := range clusterPeers(t, ns, follower) {
		if strings.HasPrefix(p.ID, follower+".") && p.Role == "LEADER" {
			t.Fatalf("%s is the leader now: the write would not be forwarded", follower)
		}
	}
	insertOverHTTPS(t, ns, follower, ca, orders, "CREATE VERTEX "+recordType+" SET n = 100")
	checkRecords(t, ns, podNames(3), map[string]int{orders: 101})
	noSecretShown(t, ns, generatedToken(t, ns))
}

// TestOneMemberRenews: a one-member cluster restarts for a renewal by itself, without the annotation.
func TestOneMemberRenews(t *testing.T) {
	ns := newNamespace(t, "e2e-one-renews")
	ca := newCA(t, ns, "ca-a")
	newClusterIn(t, ns, replicationTLSImage, 1, withIssuer(ca))
	c := waitTLS(t, ns, 1, "a member with TLS", func(c *v1alpha1.ArcadeDBCluster) bool { return c.Status.TLS.HTTPS })
	firstCopy, before := c.Status.TLS.SecretName, podIdentities(t, ns)
	createDatabase(t, ns, orders, 50, 100)
	defer closePlainHTTP(t, ns)()

	since := deleteSource(t, ns)
	c = waitTLS(t, ns, 1, "the renewed certificate", func(c *v1alpha1.ArcadeDBCluster) bool {
		return c.Status.TLS.SecretName != firstCopy
	})
	if after := podIdentities(t, ns); maps.Equal(before, after) {
		t.Errorf("the member did not restart: %v", after)
	}
	// A restart that waited for the annotation says so with an Event.
	if n := eventCount(t, ns, since, "RestartRequired"); n != 0 {
		t.Errorf("the renewal waited %d times for the annotation", n)
	}
	renewed := copyCertificate(t, ns, c)
	checkMemberTLS(t, ns, podNames(1)[0], ca, renewed.SerialNumber.String())
	checkRecords(t, ns, podNames(1), map[string]int{orders: 50})
	noSecretShown(t, ns, generatedToken(t, ns))
}

// checkMemberTLS checks that pod serves HTTPS with a certificate of ca, the one with serial unless that is empty, and
// that its Raft port refuses a peer in clear and answers one with the certificate of a member.
func checkMemberTLS(t *testing.T, ns, pod string, ca *testCA, serial string) {
	t.Helper()
	served := servedCertificate(t, ns, pod, pool(ca))
	if serial != "" && served.SerialNumber.String() != serial {
		t.Errorf("%s serves the certificate %s, the copy has %s", pod, served.SerialNumber, serial)
	}
	if ok, said := raftAnswers(t, ns, pod, nil); ok {
		t.Errorf("the Raft port of %s answers in clear: %s", pod, said)
	}
	if ok, said := raftAnswers(t, ns, pod, memberTLS(t, ns, pod)); !ok {
		t.Errorf("the Raft port of %s does not answer a member over TLS: %s", pod, said)
	}
}

// checkWorkerConfig checks that the workers of a run reach every member over HTTPS, with the CA bundle.
func checkWorkerConfig(t *testing.T, run client.Object, members int) {
	t.Helper()
	list := &corev1.ConfigMapList{}
	if err := k8s.List(context.Background(), list, client.InNamespace(run.GetNamespace()), ofRun(run)); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) == 0 {
		t.Fatalf("%s has no worker configuration", run.GetName())
	}
	for _, cm := range list.Items {
		var cfg worker.Config
		if err := json.Unmarshal([]byte(cm.Data["config.json"]), &cfg); err != nil {
			t.Fatalf("the configuration %s: %v", cm.Name, err)
		}
		if len(cfg.Members) != members || cfg.CA == "" {
			t.Errorf("the configuration %s has %d members and a CA of %d bytes", cm.Name, len(cfg.Members), len(cfg.CA))
		}
		for pod, url := range cfg.Members {
			if !strings.HasPrefix(url, "https://") {
				t.Errorf("the configuration %s reaches %s at %s", cm.Name, pod, url)
			}
		}
	}
}

// insertOverHTTPS sends a command to pod over HTTPS, verified with ca.
func insertOverHTTPS(t *testing.T, ns, pod string, ca *testCA, db, command string) {
	t.Helper()
	pf := startPortForwardTo(t, ns, "pod/"+pod, httpsPort)
	defer pf.stop()
	hc := httpsClient(pool(ca), memberName(ns, pod), time.Minute)
	body, err := json.Marshal(map[string]any{"language": "sql", commandKey: command})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, pf.httpsURL()+"/api/v1/command/"+db, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("root", rootPassword)
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("%s on %s: %v", command, pod, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if answer, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK {
		t.Fatalf("%s on %s: HTTP %d: %s", command, pod, resp.StatusCode, answer)
	}
}

// tokenSecret reads the Secret of the generated token, and returns the error.
func tokenSecret(ns string) error {
	key := client.ObjectKey{Namespace: ns, Name: clusterName + "-cluster-token"}
	return k8s.Get(context.Background(), key, &corev1.Secret{})
}
