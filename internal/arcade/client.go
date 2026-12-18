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

// Package arcade is the only path by which the operator talks to ArcadeDB servers.
package arcade

import (
	"context"
	"errors"
	"time"
)

// ErrUnauthorized means the server refused the login (HTTP 401 or 403).
var ErrUnauthorized = errors.New("arcadedb: unauthorized")

// ErrNotFound means the server answered HTTP 404.
var ErrNotFound = errors.New("arcadedb: not found")

// Peer is one member of the Raft group as seen by the answering node.
type Peer struct {
	ID           string
	Address      string
	HTTPAddress  string
	Capabilities []string
	Lagging      bool
}

// Member is the view of the cluster from one ArcadeDB server.
type Member struct {
	PeerID            string
	IsLeader          bool
	LeaderID          string
	RaftState         string
	AppliedIndex      int64
	CommitIndex       int64
	LeaderCommitIndex int64
	// Lag is the server-reported localReplicationLag; informational only.
	Lag          int64
	Capabilities []string
	Peers        []Peer
}

// ArcadeClient is the operator's view of an ArcadeDB server's HA API. The
// endpoint is the server's base URL, for example http://host:2480.
type ArcadeClient interface {
	Status(ctx context.Context, endpoint string) (*Member, error)
	TransferLeadership(ctx context.Context, endpoint, toPeerID string, timeout time.Duration) error
	// RemovePeer removes a peer from the Raft group. Removing a peer that is
	// already gone succeeds.
	RemovePeer(ctx context.Context, endpoint, peerID string) error
}
