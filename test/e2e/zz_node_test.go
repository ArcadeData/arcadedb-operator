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
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

// replacedWithin bounds the replacement of a member from the moment its node stops: the time until Kubernetes removes
// the pods of the deleted Node, the grace period, and the resync.
const replacedWithin = 10 * time.Minute

// TestReplaceMemberOfADeadNode: the machine of member 0 stops and its Node object is deleted, under write load. The
// member gets a new volume on another node, the others do not restart, and no acknowledged write is lost. The file is
// named so that this test runs last, as it stops a node.
func TestReplaceMemberOfADeadNode(t *testing.T) {
	const pod, big, records = clusterName + "-0", "big", 20000
	ns := newClusterOf(t, "e2e-node", startImage, 3, func(spec *v1alpha1.ArcadeDBClusterSpec) {
		grace := metav1.Duration{Duration: time.Minute}
		spec.NodeReplacement = &v1alpha1.NodeReplacementSpec{Enabled: true, GracePeriod: grace}
	})
	waitAvailable(t, ns, 3)
	// About 40 MB, so that the new member takes a while to get the data.
	createDatabase(t, ns, big, records, 2000)
	load := StartWriteLoad(t, ns, clusterName, rootPassword)
	defer func() {
		if load != nil {
			load.Stop()
		}
	}()
	waitWrites(t, load, 20)

	before := podIdentities(t, ns)
	oldClaim, node := dataClaimUID(t, ns, pod), nodeOf(t, ns, pod)
	if oldClaim == "" || node == "" {
		t.Fatalf("%s has the claim %q and the node %q", pod, oldClaim, node)
	}
	zone := zoneOf(t, node)
	t.Cleanup(func() { bringBack(t, node, zone) })
	acked := load.AckedNumbers()
	start := time.Now()
	docker(t, "stop", node)
	mustKubectl(t, "delete", "node", node)
	t.Logf("stopped %s, the node of %s, and deleted its Node object after %s, with leader %s",
		node, pod, time.Since(start).Round(time.Second), getCluster(t, ns).Status.Leader)

	last := ""
	waitFor(t, replacedWithin-time.Since(start), "a new member "+pod, func() (bool, string) {
		c := getCluster(t, ns)
		if now := describeReplacement(c); now != last {
			last = now
			t.Logf("%s: %s", time.Since(start).Round(time.Second), now)
		}
		claim := dataClaimUID(t, ns, pod)
		return claim != "" && claim != oldClaim && c.Status.NodeReplacement == nil && len(c.Status.LostMembers) == 0,
			describe(c) + " " + last
	})
	// Asked only once: a replacement that ends before the member has the data would leave the cluster without a spare.
	pf := startPortForward(t, ns, "pod/"+pod)
	if err := holdsRecords(pf.url(), big, records); err != nil {
		t.Errorf("%s does not have database %q at the end of its replacement: %v", pod, big, err)
	}
	srv := newArcadeServer(t, pf.url(), rootPassword)
	if err := holdsAcked(srv, acked); err != nil {
		t.Errorf("%s does not have the writes of before at the end of its replacement: %v", pod, err)
	}
	_ = srv.Close()
	pf.stop()
	t.Logf("replaced after %s", time.Since(start).Round(time.Second))

	c := waitAvailable(t, ns, 3)
	if !meta.IsStatusConditionFalse(c.Status.Conditions, v1alpha1.ConditionDegraded) {
		t.Errorf("Degraded is not False after the replacement: %s", describe(c))
	}
	if now := nodeOf(t, ns, pod); now == "" || now == node {
		t.Errorf("%s is on node %q, want another one than %s", pod, now, node)
	}
	after := podIdentities(t, ns)
	for _, other := range podNames(3)[1:] {
		if after[other] != before[other] {
			t.Errorf("pod %s restarted during the replacement: %s -> %s", other, before[other], after[other])
		}
	}
	for _, reason := range []string{"NodeLost", "NodeReplacementStarted", "DeletePVC", "MemberReplaced"} {
		if n := eventCount(t, ns, start, reason); n != 1 {
			t.Errorf("%d %s Events, want 1", n, reason)
		}
	}
	if peers := clusterPeers(t, ns, c.Status.Leader); len(peers) != 3 {
		t.Errorf("the leader lists %d peers, want 3: %v", len(peers), peers)
	}

	waitWrites(t, load, load.Acked()+20)
	acked = load.Stop()
	load = nil
	VerifyAcked(t, ns, podNames(3), rootPassword, acked)
	checkRecords(t, ns, podNames(3), map[string]int{big: records})
}

// bringBack starts the machine of a node whose Node object was deleted, and waits until the cluster is as it was
// before. The kubelet makes the Node object anew, and whether that has the label of its zone is up to kind.
func bringBack(t *testing.T, node, zone string) {
	t.Helper()
	// A Node that was not deleted may still say Ready from before the stop: only a report of the kubelet since counts.
	before, _, err := nodeReport(node)
	if client.IgnoreNotFound(err) != nil {
		t.Errorf("read node %s before its start: %v", node, err)
	}
	docker(t, "start", node)
	// A kubelet that never stopped reports every 5 minutes.
	err = retry(6*time.Minute, func() error {
		now, ready, err := nodeReport(node)
		if err == nil && (!ready || now == before) {
			err = fmt.Errorf("it is not Ready since its start: ready=%v, last report %s", ready, now)
		}
		return err
	})
	if err != nil {
		t.Errorf("node %s did not come back: %v", node, err)
		return
	}
	mustKubectl(t, "label", "--overwrite", "node", node, corev1.LabelTopologyZone+"="+zone)
	mustKubectl(t, "wait", "deployment", "--all", "--all-namespaces", "--for=condition=Available", "--timeout=5m")
}

// nodeReport identifies the last report of the kubelet about the node, and says whether the node is Ready by it.
func nodeReport(node string) (report string, ready bool, err error) {
	n := &corev1.Node{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Name: node}, n); err != nil {
		return "", false, err
	}
	for _, cond := range n.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return fmt.Sprintf("%s of %s", cond.LastHeartbeatTime.UTC().Format(time.RFC3339), n.UID),
				cond.Status == corev1.ConditionTrue, nil
		}
	}
	return "", false, nil
}

// docker runs a command on the container of a kind node, which has the name of the node.
func docker(t *testing.T, command, node string) {
	t.Helper()
	if out, err := exec.Command("docker", command, node).CombinedOutput(); err != nil {
		t.Fatalf("docker %s %s: %v: %s", command, node, err, out)
	}
}

func zoneOf(t *testing.T, node string) string {
	t.Helper()
	n := &corev1.Node{}
	if err := k8s.Get(context.Background(), client.ObjectKey{Name: node}, n); err != nil {
		t.Fatal(err)
	}
	zone := n.Labels[corev1.LabelTopologyZone]
	if zone == "" {
		t.Fatalf("node %s has no zone", node)
	}
	return zone
}

// nodeOf returns the node of a pod, "" while it has none or is gone.
func nodeOf(t *testing.T, ns, pod string) string {
	t.Helper()
	p := &corev1.Pod{}
	err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pod}, p)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	return p.Spec.NodeName
}

// dataClaimUID returns the uid of the claim for the data of a pod, "" while there is none.
func dataClaimUID(t *testing.T, ns, pod string) types.UID {
	t.Helper()
	claim := &corev1.PersistentVolumeClaim{}
	err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: "data-" + pod}, claim)
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	return claim.UID
}

func describeReplacement(c *v1alpha1.ArcadeDBCluster) string {
	lost := make([]string, 0, len(c.Status.LostMembers))
	for _, m := range c.Status.LostMembers {
		lost = append(lost, m.Pod)
	}
	step := "none"
	if n := c.Status.NodeReplacement; n != nil {
		step = n.Step
	}
	return fmt.Sprintf("lost members %v, step of the replacement: %s", lost, step)
}
