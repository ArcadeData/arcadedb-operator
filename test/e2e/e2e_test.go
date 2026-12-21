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

// Package e2e runs the operator against real ArcadeDB servers on a kind
// cluster prepared by hack/e2e-setup.sh (make test-e2e).
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	clusterName  = "db"
	rootPassword = "e2e-root-password"
	secretName   = "arcadedb-root"
	operatorNS   = "arcadedb-operator-system"
	// stepTimeout bounds the creation and each scale step.
	stepTimeout      = 5 * time.Minute
	upgradeTimeout   = 15 * time.Minute
	quorumLostWithin = 3 * time.Minute
	pollInterval     = 2 * time.Second
	kubectlGet       = "get"
)

var (
	kubeconfig string
	k8s        client.Client
	startImage = envOr("E2E_START_IMAGE", "arcadedata/arcadedb:26.12.1")
	// TODO: pin the upgrade target to arcadedata/arcadedb:27.1.1 once it is released.
	upgradeImage = envOr("E2E_UPGRADE_IMAGE", "arcadedata/arcadedb:27.1.1-SNAPSHOT")
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func TestMain(m *testing.M) {
	kubeconfig = os.Getenv("KUBECONFIG")
	if kubeconfig == "" || strings.Contains(kubeconfig, string(os.PathListSeparator)) {
		fmt.Fprintln(os.Stderr, "KUBECONFIG must name the kubeconfig of the e2e kind cluster")
		os.Exit(2)
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load kubeconfig:", err)
		os.Exit(2)
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	k8s, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "kubernetes client:", err)
		os.Exit(2)
	}
	os.Exit(m.Run())
}

// TestCreateThreeMembers: a new three-member cluster becomes Available with one leader.
func TestCreateThreeMembers(t *testing.T) {
	ns := newCluster(t, "e2e-create", startImage)
	c := waitAvailable(t, ns, 3)

	if len(c.Status.Members) != 3 {
		t.Fatalf("members = %d, want 3", len(c.Status.Members))
	}
	leader := memberByPod(c, c.Status.Leader)
	if leader == nil || leader.PeerID == "" {
		t.Fatalf("leader %q is not a member with a peer id: %+v", c.Status.Leader, c.Status.Members)
	}
	for _, m := range c.Status.Members {
		if !m.Ready || m.LeaderID != leader.PeerID {
			t.Errorf("member %s: ready=%v leaderId=%q, want ready and leader %q", m.Pod, m.Ready, m.LeaderID, leader.PeerID)
		}
	}
	peers := clusterPeers(t, ns, c.Status.Leader)
	if len(peers) != 3 {
		t.Errorf("the leader lists %d peers, want 3: %v", len(peers), peers)
	}
	leaders := 0
	for _, p := range peers {
		if p.Role == "LEADER" {
			leaders++
		}
	}
	if leaders != 1 {
		t.Errorf("%d peers have role LEADER, want 1: %v", leaders, peers)
	}

	t.Run("a backup says that the server is too old", func(t *testing.T) {
		dest := destination()
		st := wantPhase(t, createBackup(t, ns, "too-old", &dest), v1alpha1.PhaseFailed, "ServerTooOld")
		if st.Jobs != 0 {
			t.Errorf("the backup started %d Jobs", st.Jobs)
		}
		noArchiveLeft(t, ns, 3)
	})
}

// TestScaleUpAndDown: 3 -> 5 -> 3 under write load. No existing pod restarts
// on scale-up, three peers remain, and every acknowledged write is readable.
func TestScaleUpAndDown(t *testing.T) {
	ns := newCluster(t, "e2e-scale", startImage)
	waitAvailable(t, ns, 3)
	before := podIdentities(t, ns)

	load := StartWriteLoad(t, ns, clusterName, rootPassword)
	defer func() {
		if load != nil {
			load.Stop()
		}
	}()
	waitWrites(t, load, 20)

	start := time.Now()
	setReplicas(t, ns, 5)
	waitAvailable(t, ns, 5)
	t.Logf("scale-up 3 -> 5 took %s", time.Since(start).Round(time.Second))

	after := podIdentities(t, ns)
	for pod, id := range before {
		if after[pod] != id {
			t.Errorf("pod %s restarted on scale-up: %s -> %s", pod, id, after[pod])
		}
	}
	peers := clusterPeers(t, ns, getCluster(t, ns).Status.Leader)
	if len(peers) != 5 {
		t.Errorf("after scale-up the leader lists %d peers, want 5: %v", len(peers), peers)
	}

	start = time.Now()
	setReplicas(t, ns, 3)
	c := waitAvailable(t, ns, 3)
	t.Logf("scale-down 5 -> 3 took %s", time.Since(start).Round(time.Second))
	waitWrites(t, load, load.Acked()+20)

	peers = clusterPeers(t, ns, c.Status.Leader)
	if len(peers) != 3 {
		t.Errorf("after scale-down the leader lists %d peers, want 3: %v", len(peers), peers)
	}
	for _, pod := range podNames(3) {
		if !slices.ContainsFunc(peers, func(p peer) bool { return strings.HasPrefix(p.ID, pod+".") }) {
			t.Errorf("after scale-down no peer id names %s: %v", pod, peers)
		}
	}
	acked := load.Stop()
	load = nil
	VerifyAcked(t, ns, podNames(3), rootPassword, acked)
}

// TestUpgrade: 26.12.1 -> the nightly image under write load. Every member is
// upgraded, the leadership changes exactly once, no acknowledged write is lost.
func TestUpgrade(t *testing.T) {
	ns := newCluster(t, "e2e-upgrade", startImage)
	c := waitAvailable(t, ns, 3)

	load := StartWriteLoad(t, ns, clusterName, rootPassword)
	defer func() {
		if load != nil {
			load.Stop()
		}
	}()
	waitWrites(t, load, 20)

	// Every transition counts: A -> B -> A is two changes, not two distinct leaders.
	leaders := []string{c.Status.Leader}
	changes := 0
	start := time.Now()
	patchCluster(t, ns, fmt.Sprintf(`{"spec":{"image":%q}}`, upgradeImage))

	deadline := start.Add(upgradeTimeout)
	for {
		c = getCluster(t, ns)
		if l := c.Status.Leader; l != "" && l != leaders[len(leaders)-1] {
			leaders = append(leaders, l)
			changes++
			t.Logf("%s: leader is now %s", time.Since(start).Round(time.Second), l)
		}
		if upgradeFinished(t, ns, c, upgradeImage) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("upgrade not finished after %s: %s", upgradeTimeout, describe(c))
		}
		time.Sleep(pollInterval)
	}
	t.Logf("upgrade took %s; leader sequence: %v", time.Since(start).Round(time.Second), leaders)

	if changes != 1 {
		t.Errorf("observed %d leader changes %v during the upgrade, want exactly 1", changes, leaders)
	}
	if n := eventCount(t, ns, start, "TransferLeader"); n != 1 {
		t.Errorf("%d TransferLeader events during the upgrade, want 1", n)
	}
	if n := eventCount(t, ns, start, "UpgradePod"); n != 3 {
		t.Errorf("%d UpgradePod events, want 3", n)
	}
	if eventCount(t, ns, start, "UpgradeComplete") == 0 {
		t.Error("no UpgradeComplete event")
	}
	waitWrites(t, load, load.Acked()+20)
	acked := load.Stop()
	load = nil
	VerifyAcked(t, ns, podNames(3), rootPassword, acked)
}

// TestKillTwoOfThree: two members are force-deleted and cannot come back
// (their nodes are cordoned and their volumes are node-local). The cluster
// reports QuorumLost and the operator takes no membership or upgrade action.
func TestKillTwoOfThree(t *testing.T) {
	ns := newCluster(t, "e2e-kill", startImage)
	c := waitAvailable(t, ns, 3)

	// Kill the leader and one follower, so the survivor is a follower.
	victims := []string{c.Status.Leader}
	for _, m := range c.Status.Members {
		if m.Pod != c.Status.Leader {
			victims = append(victims, m.Pod)
			break
		}
	}
	nodes := make([]string, 0, len(victims))
	for _, pod := range victims {
		p := &corev1.Pod{}
		if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pod}, p); err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, p.Spec.NodeName)
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			if out, err := kubectl("uncordon", n); err != nil {
				t.Logf("uncordon %s: %v: %s", n, err, out)
			}
		}
	})
	for _, n := range nodes {
		mustKubectl(t, "cordon", n)
	}
	killedAt := time.Now()
	del := append([]string{"-n", ns, "delete", "pod", "--grace-period=0", "--force", "--wait=false"}, victims...)
	mustKubectl(t, del...)
	t.Logf("killed %v on nodes %v", victims, nodes)

	var lostAt time.Time
	waitFor(t, quorumLostWithin, "QuorumLost=True", func() (bool, string) {
		c = getCluster(t, ns)
		if meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionQuorumLost) {
			lostAt = time.Now()
			return true, ""
		}
		return false, describe(c)
	})
	t.Logf("QuorumLost=True %s after the kill: %s", lostAt.Sub(killedAt).Round(time.Second), describe(c))
	if meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) {
		t.Error("Available is True while the quorum is lost")
	}

	// Several reconciles (15s apart while not Available) must pass without an action.
	time.Sleep(60 * time.Second)
	actions := []string{"RemovePeer", "UpgradePod", "TransferLeader", "ShrinkStatefulSet", "ScaleUp", "DeletePVC"}
	for _, reason := range actions {
		if n := eventCount(t, ns, killedAt, reason); n > 0 {
			t.Errorf("operator emitted %d %s events after the kill", n, reason)
		}
	}
	sts := &appsv1.StatefulSet{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: clusterName}, sts); err != nil {
		t.Fatal(err)
	}
	if *sts.Spec.Replicas != 3 {
		t.Errorf("StatefulSet replicas = %d, want 3", *sts.Spec.Replicas)
	}
	for _, pod := range victims {
		p := &corev1.Pod{}
		err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pod}, p)
		if err == nil && podReady(p) {
			t.Errorf("%s came back Ready on %s: the kill was not blocked", pod, p.Spec.NodeName)
		}
	}
	c = getCluster(t, ns)
	if !meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionQuorumLost) {
		t.Errorf("QuorumLost no longer True: %s", describe(c))
	}
}

// TestUsersSurviveRestart: a user created through the API can still log in on
// every member after all the pods were deleted at once. With every pod gone no
// member is left to hand the users to the others: they must be on the volumes.
func TestUsersSurviveRestart(t *testing.T) {
	const user, password = "appuser", "app-password-1"
	for _, n := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d members", n), func(t *testing.T) {
			ns := newClusterOf(t, fmt.Sprintf("e2e-users-%d", n), startImage, int32(n))
			c := waitAvailable(t, ns, n)

			command := fmt.Sprintf(`create user {"name":%q,"password":%q,"databases":{"*":["admin"]}}`, user, password)
			body, err := json.Marshal(map[string]string{"command": command})
			if err != nil {
				t.Fatal(err)
			}
			leader := c.Status.Leader
			if err := callServer(t, ns, leader, http.MethodPost, "/api/v1/server", "root", rootPassword, body); err != nil {
				t.Fatalf("create user: %v", err)
			}
			for _, pod := range podNames(n) {
				if err := callServer(t, ns, pod, http.MethodGet, "/api/v1/databases", user, password, nil); err != nil {
					t.Fatalf("login on %s before the restart: %v", pod, err)
				}
			}

			before := podIdentities(t, ns)
			mustKubectl(t, append([]string{"-n", ns, "delete", "pod", "--wait=true"}, podNames(n)...)...)
			waitFor(t, stepTimeout, "every pod replaced", func() (bool, string) {
				after := podIdentities(t, ns)
				for pod, id := range before {
					if after[pod] == "" || after[pod] == id {
						return false, fmt.Sprintf("pods %v, before %v", after, before)
					}
				}
				return true, ""
			})
			waitAvailable(t, ns, n)

			for _, pod := range podNames(n) {
				if err := callServer(t, ns, pod, http.MethodGet, "/api/v1/databases", user, password, nil); err != nil {
					t.Errorf("login on %s after the restart: %v", pod, err)
				}
			}
		})
	}
}

// callServer sends one request to pod as user, retrying for a minute until it answers 200.
func callServer(t *testing.T, ns, pod, method, path, user, password string, body []byte) error {
	t.Helper()
	pf := startPortForward(t, ns, "pod/"+pod)
	defer pf.stop()
	return retry(time.Minute, func() error {
		req, err := http.NewRequest(method, pf.url()+path, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.SetBasicAuth(user, password)
		req.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			answer, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, answer)
		}
		return nil
	})
}

// newCluster creates namespace ns with the credentials Secret and a
// three-member ArcadeDBCluster, and deletes the namespace when the test ends.
func newCluster(t *testing.T, ns, image string) string {
	t.Helper()
	return newClusterOf(t, ns, image, 3)
}

// newClusterOf is newCluster with the given number of members, and with the changes of the spec that edits make.
func newClusterOf(t *testing.T, ns, image string, replicas int32, edits ...func(*v1alpha1.ArcadeDBClusterSpec)) string {
	t.Helper()
	newNamespace(t, ns)
	return newClusterIn(t, ns, image, replicas, edits...)
}

// newNamespace creates namespace ns, and deletes it when the test ends.
func newNamespace(t *testing.T, ns string) string {
	t.Helper()
	if err := k8s.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatalf("create namespace %s: %v", ns, err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			dumpDiagnostics(t, ns)
		}
		if os.Getenv("E2E_KEEP_NAMESPACES") == "true" {
			return
		}
		deleteNamespace(t, ns)
	})
	return ns
}

// newClusterIn is newClusterOf in a namespace that exists.
func newClusterIn(t *testing.T, ns, image string, replicas int32, edits ...func(*v1alpha1.ArcadeDBClusterSpec)) string {
	t.Helper()
	ctx := context.Background()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: secretName},
		StringData: map[string]string{"rootPassword": rootPassword},
	}
	if err := k8s.Create(ctx, secret); err != nil {
		t.Fatal(err)
	}
	c := &v1alpha1.ArcadeDBCluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: clusterName},
		Spec: v1alpha1.ArcadeDBClusterSpec{
			Image:             image,
			Replicas:          replicas,
			CredentialsSecret: secretName,
			Storage:           v1alpha1.StorageSpec{Size: resource.MustParse("1Gi")},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
				Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
			},
			// The image sizes the heap from the container limit; keep it well inside.
			HA: v1alpha1.HASpec{ExtraArgs: []string{"-Xms256m", "-Xmx512m"}},
		},
	}
	for _, edit := range edits {
		edit(&c.Spec)
	}
	if err := k8s.Create(ctx, c); err != nil {
		t.Fatalf("create ArcadeDBCluster: %v", err)
	}
	return ns
}

// deleteNamespace deletes ns and waits until it is gone, so that the next test has the memory of its pods. Nothing in
// it may hold it up: a backup or a restore that is still there has a finalizer, which the operator removes.
func deleteNamespace(t *testing.T, ns string) {
	t.Helper()
	obj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
	if err := k8s.Delete(context.Background(), obj); client.IgnoreNotFound(err) != nil {
		t.Errorf("delete namespace %s: %v", ns, err)
		return
	}
	err := retry(stepTimeout, func() error {
		err := k8s.Get(context.Background(), client.ObjectKeyFromObject(obj), obj)
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("it is still there (error %w): %v", err, obj.Status.Conditions)
	})
	if err != nil {
		t.Errorf("namespace %s was not removed within %s: %v", ns, stepTimeout, err)
	}
}

// memberPods lists the pods of the cluster in ns, without those of the backup and restore Jobs.
func memberPods(t *testing.T, ns string) []corev1.Pod {
	t.Helper()
	pods := &corev1.PodList{}
	labels := client.MatchingLabels{"app.kubernetes.io/name": "arcadedb", "app.kubernetes.io/instance": clusterName}
	if err := k8s.List(context.Background(), pods, client.InNamespace(ns), labels); err != nil {
		t.Fatal(err)
	}
	return pods.Items
}

func getCluster(t *testing.T, ns string) *v1alpha1.ArcadeDBCluster {
	t.Helper()
	c := &v1alpha1.ArcadeDBCluster{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: clusterName}, c); err != nil {
		t.Fatalf("get ArcadeDBCluster: %v", err)
	}
	return c
}

func patchCluster(t *testing.T, ns, patch string) {
	t.Helper()
	c := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: clusterName}}
	if err := k8s.Patch(context.Background(), c, client.RawPatch(types.MergePatchType, []byte(patch))); err != nil {
		t.Fatalf("patch ArcadeDBCluster %s: %v", patch, err)
	}
}

func setReplicas(t *testing.T, ns string, n int32) {
	t.Helper()
	patchCluster(t, ns, fmt.Sprintf(`{"spec":{"replicas":%d}}`, n))
}

// waitFor polls cond every pollInterval until it holds, failing with its last message after timeout.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, msg := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not reached within %s: %s", what, timeout, msg)
		}
		time.Sleep(pollInterval)
	}
}

// waitAvailable waits for the cluster to be Available with exactly n Ready
// members, a leader, and no scale or upgrade in progress, within stepTimeout.
func waitAvailable(t *testing.T, ns string, n int) *v1alpha1.ArcadeDBCluster {
	t.Helper()
	var c *v1alpha1.ArcadeDBCluster
	start := time.Now()
	waitFor(t, stepTimeout, fmt.Sprintf("Available with %d members", n), func() (bool, string) {
		c = getCluster(t, ns)
		ready := 0
		for _, m := range c.Status.Members {
			if m.Ready {
				ready++
			}
		}
		ok := c.Status.ObservedGeneration == c.Generation &&
			meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) &&
			meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionProgressing) &&
			c.Status.Leader != "" && len(c.Status.Members) == n && ready == n &&
			c.Status.ScaleDown == nil && c.Status.Upgrade == nil
		return ok, describe(c)
	})
	t.Logf("Available with %d members after %s, leader %s", n, time.Since(start).Round(time.Second), c.Status.Leader)
	return c
}

// upgradeFinished reports whether the upgrade to image is over: no upgrade state, every
// pod on that image and Ready, and the cluster Available.
func upgradeFinished(t *testing.T, ns string, c *v1alpha1.ArcadeDBCluster, image string) bool {
	t.Helper()
	if c.Status.ObservedGeneration != c.Generation || c.Status.Upgrade != nil ||
		!meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionAvailable) ||
		!meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionUpgrading) {
		return false
	}
	pods := memberPods(t, ns)
	if len(pods) != 3 {
		return false
	}
	for _, p := range pods {
		if p.Spec.Containers[0].Image != image || !podReady(&p) {
			return false
		}
	}
	for _, m := range c.Status.Members {
		if !m.Ready || m.Version != imageTag(image) {
			return false
		}
	}
	return true
}

func imageTag(image string) string { return image[strings.LastIndex(image, ":")+1:] }

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func memberByPod(c *v1alpha1.ArcadeDBCluster, pod string) *v1alpha1.MemberStatus {
	for i := range c.Status.Members {
		if c.Status.Members[i].Pod == pod {
			return &c.Status.Members[i]
		}
	}
	return nil
}

func podNames(n int) []string {
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("%s-%d", clusterName, i)
	}
	return names
}

// podIdentities maps each pod to its UID and container restart count.
func podIdentities(t *testing.T, ns string) map[string]string {
	t.Helper()
	ids := map[string]string{}
	for _, p := range memberPods(t, ns) {
		restarts := int32(0)
		for _, cs := range p.Status.ContainerStatuses {
			restarts += cs.RestartCount
		}
		ids[p.Name] = fmt.Sprintf("uid=%s restarts=%d", p.UID, restarts)
	}
	return ids
}

func waitWrites(t *testing.T, load *WriteLoad, n int) {
	t.Helper()
	waitFor(t, 2*time.Minute, fmt.Sprintf("%d acknowledged writes", n), func() (bool, string) {
		return load.Acked() >= n, fmt.Sprintf("%d acknowledged", load.Acked())
	})
}

type peer struct {
	ID   string `json:"id"`
	Role string `json:"role"`
}

// clusterPeers reads the peers from GET /api/v1/cluster on pod.
func clusterPeers(t *testing.T, ns, pod string) []peer {
	t.Helper()
	pf := startPortForward(t, ns, "pod/"+pod)
	defer pf.stop()
	var peers []peer
	err := retry(30*time.Second, func() error {
		req, err := http.NewRequest(http.MethodGet, pf.url()+"/api/v1/cluster", nil)
		if err != nil {
			return err
		}
		req.SetBasicAuth("root", rootPassword)
		resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		}
		var s struct {
			Peers []peer `json:"peers"`
		}
		if err := json.Unmarshal(body, &s); err != nil {
			return err
		}
		peers = s.Peers
		return nil
	})
	if err != nil {
		t.Fatalf("GET /api/v1/cluster on %s: %v", pod, err)
	}
	return peers
}

// clusterEvents returns the Events with reason on the ArcadeDBCluster last seen at or after since.
func clusterEvents(t *testing.T, ns string, since time.Time, reason string) []corev1.Event {
	t.Helper()
	list := &corev1.EventList{}
	if err := k8s.List(context.Background(), list, client.InNamespace(ns)); err != nil {
		t.Fatal(err)
	}
	cutoff := since.Truncate(time.Second)
	var out []corev1.Event
	for _, e := range list.Items {
		if e.InvolvedObject.Kind != "ArcadeDBCluster" || e.Reason != reason {
			continue
		}
		last := e.LastTimestamp.Time
		if last.IsZero() {
			last = e.EventTime.Time
		}
		if !last.Before(cutoff) {
			out = append(out, e)
		}
	}
	return out
}

// eventCount sums the occurrences of the Events clusterEvents returns: the
// event correlator merges identical repeats into one Event with Count > 1.
func eventCount(t *testing.T, ns string, since time.Time, reason string) int {
	t.Helper()
	n := 0
	for _, e := range clusterEvents(t, ns, since, reason) {
		n += int(max(e.Count, 1))
	}
	return n
}

func describe(c *v1alpha1.ArcadeDBCluster) string {
	var b strings.Builder
	fmt.Fprintf(&b, "phase=%s leader=%q gen=%d/%d",
		c.Status.Phase, c.Status.Leader, c.Status.ObservedGeneration, c.Generation)
	for _, cd := range c.Status.Conditions {
		fmt.Fprintf(&b, " %s=%s(%s: %s)", cd.Type, cd.Status, cd.Reason, cd.Message)
	}
	for _, m := range c.Status.Members {
		fmt.Fprintf(&b, " [%s ready=%v version=%s]", m.Pod, m.Ready, m.Version)
	}
	if u := c.Status.Upgrade; u != nil {
		fmt.Fprintf(&b, " upgrade={step=%s pod=%s}", u.Step, u.CurrentPod)
	}
	if s := c.Status.ScaleDown; s != nil {
		fmt.Fprintf(&b, " scaleDown={target=%d removing=%s step=%s}", s.TargetReplicas, s.Removing, s.Step)
	}
	return b.String()
}

func kubectl(args ...string) (string, error) {
	out, err := exec.Command("kubectl", append([]string{"--kubeconfig", kubeconfig}, args...)...).CombinedOutput()
	return string(out), err
}

func mustKubectl(t *testing.T, args ...string) {
	t.Helper()
	if out, err := kubectl(args...); err != nil {
		t.Fatalf("kubectl %v: %v: %s", args, err, out)
	}
}

// dumpDiagnostics logs the cluster, its pods, the Events, the log tails of the members and the operator, and the log
// tail of a member container before its last restart.
func dumpDiagnostics(t *testing.T, ns string) {
	const logs, tail = "logs", "--tail=200"
	for _, args := range [][]string{
		{"-n", ns, kubectlGet, "arcadedbcluster", "-o", "yaml"},
		{"-n", ns, kubectlGet, "arcadedbbackups,arcadedbrestores,arcadedbbackupschedules", "-o", "yaml"},
		{"-n", ns, logs, "-l", workerSelector, tail, "--prefix"},
		{"-n", ns, kubectlGet, "pods", "-o", "wide"},
		{"-n", ns, kubectlGet, "events", "--sort-by=.lastTimestamp"},
		{"-n", ns, logs, "-l", memberSelector, tail, "--prefix"},
		{"-n", operatorNS, logs, "deploy/arcadedb-operator", tail},
	} {
		out, err := kubectl(args...)
		t.Logf("kubectl %s (err=%v):\n%s", strings.Join(args, " "), err, strings.Join(lines(out), "\n"))
	}
	// One pod at a time: a member that never restarted has no previous log, and kubectl fails for it.
	pods, _ := kubectl("-n", ns, kubectlGet, "pods", "-l", memberSelector, "-o", "name")
	for _, pod := range lines(pods) {
		args := []string{"-n", ns, logs, pod, "--previous", tail}
		if out, err := kubectl(args...); err == nil {
			t.Logf("kubectl %s:\n%s", strings.Join(args, " "), strings.Join(lines(out), "\n"))
		}
	}
}
