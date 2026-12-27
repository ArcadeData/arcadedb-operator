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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/status"
)

// peerRemoval is how far the removal of a peer got in this reconcile. With all of it empty, only startedAt was set.
type peerRemoval struct {
	gone    bool   // the leader answered and does not list the peer
	asked   bool   // this reconcile asked for the removal
	waits   string // why it could not be asked for, or is not confirmed
	problem string // set with an unresolved peer id: PeerUnresolved
	peerID  string // the id of the peer, when it is known; for the messages of the caller
}

// removeFromGroup asks the leader to drop the peer of pod, never with force. startedAt is that of the caller's record: while
// it is zero it is only set, and the caller stores it; the removal is asked for in a later reconcile. So a stored status
// without it proves that nothing was asked for. The caller checks the majority first, with listedReady.
func (r *ArcadeDBClusterReconciler) removeFromGroup(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, pod string, startedAt *metav1.Time) (peerRemoval, error) {
	leader := c.Status.Leader
	if !available(c) || leader == pod {
		return peerRemoval{waits: "the cluster is not Available with another leader"}, nil
	}
	peers, err := r.leaderPeers(ctx, c, cl)
	if err != nil {
		return peersUnread(c, pod, err), nil
	}
	peerID, listed := resolvePeerID(c, peers, pod)
	if !listed {
		return peerRemoval{gone: true}, nil
	}
	if startedAt.IsZero() {
		*startedAt = r.metaNow()
		return peerRemoval{peerID: peerID}, nil
	}

	cctx, cancel := context.WithTimeout(ctx, actionTimeout)
	defer cancel()
	// A 404 or a success is not taken on trust: the leader must stop listing the peer.
	removeErr := cl.RemovePeer(cctx, memberEndpoint(r.Endpoint, c, ordinalOf(leader)), peerID)
	if err := ctx.Err(); err != nil {
		// The operator stops: that says nothing about the leader.
		return peerRemoval{}, err
	}
	removal := peerRemoval{asked: true, peerID: peerID}
	if removeErr != nil && !errors.Is(removeErr, arcade.ErrNotFound) {
		removal.waits = fmt.Sprintf("the removal through %s failed: %v", leader, removeErr)
		return removal, nil
	}
	peers, err = r.leaderPeers(ctx, c, cl)
	if err != nil {
		removal.waits = peersUnreadable(leader, err)
		return removal, nil
	}
	// The leader may list the pod twice, under the id that was removed and the one that the member reports.
	if _, listed = resolvePeerID(c, peers, pod); listed || peerListed(peers, pod, peerID) {
		removal.waits = fmt.Sprintf("leader %s still lists it", leader)
	} else {
		removal.gone = true
	}
	return removal, nil
}

// listedReady counts the Ready members other than pod and behind that the leader lists, and the majority of all members. behind is
// that of memberBehind.
func (r *ArcadeDBClusterReconciler) listedReady(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient, pod, behind string) (ready, need int, err error) {
	peers, err := r.leaderPeers(ctx, c, cl)
	if err != nil {
		return 0, 0, err
	}
	for _, m := range c.Status.Members {
		if m.Pod != pod && m.Pod != behind && m.Ready && peerListed(peers, m.Pod, m.PeerID) {
			ready++
		}
	}
	return ready, len(c.Status.Members)/2 + 1, nil
}

// noteUnlisted remembers which members the leader does not list, by the rule of listedReady and from the answer that the leader gave
// to this reconcile. So detectLoss, which asks no server, can count like removePeer. Without such an answer, or before the first one
// after a start of the operator, nobody is unlisted: that only delays the start of a replacement until the next look.
func (r *ArcadeDBClusterReconciler) noteUnlisted(c *v1alpha1.ArcadeDBCluster, obs []status.Observation) {
	key := client.ObjectKeyFromObject(c)
	at := slices.IndexFunc(obs, func(o status.Observation) bool { return o.Pod.Name == c.Status.Leader })
	if at < 0 || obs[at].Err != nil || obs[at].Member == nil || !obs[at].Member.IsLeader || !listsHost(obs[at].Member.Peers, c.Status.Leader) {
		r.unlisted.Delete(key)
		return
	}
	unlisted := map[string]bool{}
	for _, m := range c.Status.Members {
		if !peerListed(obs[at].Member.Peers, m.Pod, m.PeerID) {
			unlisted[m.Pod] = true
		}
	}
	r.unlisted.Store(key, unlisted)
}

// unlistedIn returns what noteUnlisted remembers of the cluster.
func (r *ArcadeDBClusterReconciler) unlistedIn(c *v1alpha1.ArcadeDBCluster) map[string]bool {
	unlisted, _ := r.unlisted.Load(client.ObjectKeyFromObject(c))
	pods, _ := unlisted.(map[string]bool)
	return pods
}

// peersUnread is the removal of the peer of pod while the leader's peers cannot be read. Without an id that the member
// reported itself, not even the peer is known.
func peersUnread(c *v1alpha1.ArcadeDBCluster, pod string, err error) peerRemoval {
	leader := c.Status.Leader
	if id := reportedPeerID(c, pod); id != "" {
		return peerRemoval{peerID: id, waits: peersUnreadable(leader, err)}
	}
	return peerRemoval{problem: fmt.Sprintf("cannot resolve the peer id of %s: not in status.members and the peers of leader %s cannot be read or do not list the leader itself: %v", pod, leader, err)}
}

func peersUnreadable(leader string, err error) string {
	return fmt.Sprintf("the peers of leader %s cannot be read: %v", leader, err)
}

// reportedPeerID is the Raft peer id that pod reported itself, or "" when it did not answer.
func reportedPeerID(c *v1alpha1.ArcadeDBCluster, pod string) string {
	for _, m := range c.Status.Members {
		if m.Pod == pod {
			return m.PeerID
		}
	}
	return ""
}

// resolvePeerID returns the id of the leader's peer for pod: the one with the id that pod reported, or whose id or address
// names it. listed is false when there is none: pod is out of the group.
func resolvePeerID(c *v1alpha1.ArcadeDBCluster, peers []arcade.Peer, pod string) (id string, listed bool) {
	reported := reportedPeerID(c, pod)
	for _, p := range peers {
		if isPeer(p, pod, reported) {
			return p.ID, true
		}
	}
	return "", false
}

// leaderPeers returns the peers the leader lists, only when it still leads and
// the list names the leader itself: another list cannot prove that a pod is gone.
// A server whose Raft restarts in place lists the peers it was started with, and
// a member that a scale-up added is not among them.
func (r *ArcadeDBClusterReconciler) leaderPeers(ctx context.Context, c *v1alpha1.ArcadeDBCluster, cl arcade.ArcadeClient) ([]arcade.Peer, error) {
	leader := c.Status.Leader
	if leader == "" || cl == nil {
		return nil, errors.New("no leader can be asked")
	}
	cctx, cancel := context.WithTimeout(ctx, observeTimeout)
	defer cancel()
	m, err := cl.Status(cctx, memberEndpoint(r.Endpoint, c, ordinalOf(leader)))
	if err != nil {
		logf.FromContext(ctx).Info("cannot read the leader's peers", "leader", leader, "error", err.Error())
		return nil, err
	}
	if !m.IsLeader {
		return nil, fmt.Errorf("%s does not lead any more", leader)
	}
	if !listsHost(m.Peers, leader) {
		return nil, fmt.Errorf("the peers of %s do not list %s itself", leader, leader)
	}
	return m.Peers, nil
}

// peerListed reports whether peers still hold the peer id or a peer whose id or address names host.
func peerListed(peers []arcade.Peer, host, peerID string) bool {
	for _, p := range peers {
		if isPeer(p, host, peerID) {
			return true
		}
	}
	return false
}

// listsHost reports whether a peer's id or address names host.
func listsHost(peers []arcade.Peer, host string) bool {
	return peerListed(peers, host, "")
}

// isPeer reports whether p has the peer id, when that is known, or an id or address that names host. A peer that is only in
// the list its server was started with is no member of the group, so it is nobody's.
func isPeer(p arcade.Peer, host, peerID string) bool {
	if p.Removed {
		return false
	}
	return peerID != "" && p.ID == peerID || hostMatches(p.ID, host) || hostMatches(p.Address, host) || hostMatches(p.HTTPAddress, host)
}

// hostMatches reports whether s is host, or starts with host followed by a
// separator, so pod-1 does not match pod-10.
func hostMatches(s, host string) bool {
	if !strings.HasPrefix(s, host) {
		return false
	}
	if len(s) == len(host) {
		return true
	}
	return strings.ContainsRune(".:_", rune(s[len(host)]))
}
