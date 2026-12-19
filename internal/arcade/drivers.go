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

package arcade

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/ArcadeData/arcadedb-drivers/go/arcadedb/generated"
	"github.com/google/uuid"
)

type driversClient struct {
	user, password string
	httpClient     *http.Client
	// longClient is httpClient without its timeout, for the calls that run as long as a database is big. Only the
	// context bounds them.
	longClient *http.Client
}

// DefaultHTTPTimeout bounds every call of the default HTTP client. It is longer
// than the slowest call the controller makes (a leadership transfer waits up to
// 30s on the server, under a 40s context deadline), so the context deadline of
// each call, not the client, decides when it gives up.
const DefaultHTTPTimeout = 45 * time.Second

// NewDriversClient returns a Client backed by the generated ArcadeDB drivers
// client, using HTTP basic auth. The timeout of httpClient applies to the HA
// calls and the short backup calls; TriggerBackup, OpenArchive and Restore use
// a copy of it without a timeout, so only their context bounds them.
func NewDriversClient(user, password string, httpClient *http.Client) Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: DefaultHTTPTimeout}
	}
	long := *httpClient
	long.Timeout = 0
	return &driversClient{user: user, password: password, httpClient: httpClient, longClient: &long}
}

func (d *driversClient) api(endpoint string) (*generated.ClientWithResponses, error) {
	return d.apiWith(d.httpClient, endpoint)
}

func (d *driversClient) apiWith(hc *http.Client, endpoint string) (*generated.ClientWithResponses, error) {
	return generated.NewClientWithResponses(endpoint,
		generated.WithHTTPClient(hc),
		generated.WithRequestEditorFn(func(_ context.Context, req *http.Request) error {
			req.SetBasicAuth(d.user, d.password)
			req.Header.Set("X-Request-Id", uuid.NewString())
			return nil
		}))
}

// statusError maps a non-2xx answer to an error. what names the endpoint.
func statusError(what string, code int, body []byte) error {
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("%s: HTTP %d: %w", what, code, ErrUnauthorized)
	case http.StatusNotFound:
		return fmt.Errorf("%s: %w", what, ErrNotFound)
	}
	msg := string(body)
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &e) == nil && e.Error != "" {
		msg = e.Error
	}
	return fmt.Errorf("%s: HTTP %d: %s", what, code, msg)
}

// clusterStatus is the part of GET /api/v1/cluster the operator reads. The
// answer is decoded here rather than through the generated type, which fails
// on fields the operator never reads (a 26.12.1 leader reports
// peers[].replicationRttMs as a float where the generated type has an int).
// Upstream: ArcadeData/arcadedb-drivers: replicationRttMs declared integer, server
// sends a float (to be filed).
type clusterStatus struct {
	LocalPeerID         string   `json:"localPeerId"`
	IsLeader            bool     `json:"isLeader"`
	LeaderID            *string  `json:"leaderId"`
	RaftState           string   `json:"raftState"`
	LocalAppliedIndex   int64    `json:"localAppliedIndex"`
	LocalCommitIndex    int64    `json:"localCommitIndex"`
	LeaderCommitIndex   int64    `json:"leaderCommitIndex"`
	LocalReplicationLag int64    `json:"localReplicationLag"`
	Capabilities        []string `json:"capabilities"`
	Peers               []struct {
		ID           string   `json:"id"`
		Address      string   `json:"address"`
		HTTPAddress  *string  `json:"httpAddress"`
		Capabilities []string `json:"capabilities"`
		Lagging      *bool    `json:"lagging"`
		// InConfiguration is false for a peer of the server list that the cluster does not have.
		InConfiguration *bool `json:"inConfiguration"`
	} `json:"peers"`
}

func (d *driversClient) Status(ctx context.Context, endpoint string) (*Member, error) {
	what := "GET " + endpoint + "/api/v1/cluster"
	api, err := d.api(endpoint)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	resp, err := api.GetClusterStatus(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("%s: read body: %w", what, err)
	}
	code := resp.StatusCode
	if code < 200 || code > 299 {
		return nil, statusError(what, code, body)
	}
	var s clusterStatus
	if err := json.Unmarshal(body, &s); err != nil {
		return nil, fmt.Errorf("%s: HTTP %d: unexpected response body: %w", what, code, err)
	}
	if s.LocalPeerID == "" || s.RaftState == "" {
		// null, {} or a partial answer: without its identity the member cannot be trusted as healthy.
		return nil, fmt.Errorf("%s: HTTP %d: answer lacks localPeerId or raftState", what, code)
	}
	m := &Member{
		PeerID:            s.LocalPeerID,
		IsLeader:          s.IsLeader,
		RaftState:         s.RaftState,
		AppliedIndex:      s.LocalAppliedIndex,
		CommitIndex:       s.LocalCommitIndex,
		LeaderCommitIndex: s.LeaderCommitIndex,
		Lag:               s.LocalReplicationLag,
		Capabilities:      s.Capabilities,
	}
	if s.LeaderID != nil {
		m.LeaderID = *s.LeaderID
	}
	m.Peers = make([]Peer, 0, len(s.Peers))
	for _, p := range s.Peers {
		peer := Peer{ID: p.ID, Address: p.Address, Capabilities: p.Capabilities, Removed: p.InConfiguration != nil && !*p.InConfiguration}
		if p.HTTPAddress != nil {
			peer.HTTPAddress = *p.HTTPAddress
		}
		if p.Lagging != nil {
			peer.Lagging = *p.Lagging
		}
		m.Peers = append(m.Peers, peer)
	}
	return m, nil
}

func (d *driversClient) TransferLeadership(ctx context.Context, endpoint, toPeerID string, timeout time.Duration) error {
	what := "POST " + endpoint + "/api/v1/cluster/leader"
	api, err := d.api(endpoint)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	req := generated.TransferLeaderRequest{PeerId: &toPeerID}
	if timeout > 0 {
		timeoutMs := int(timeout.Milliseconds())
		req.TimeoutMs = &timeoutMs
	}
	resp, err := api.TransferClusterLeadershipWithResponse(ctx, &generated.TransferClusterLeadershipParams{}, req)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	if code := resp.StatusCode(); code < 200 || code > 299 {
		return statusError(what, code, resp.Body)
	}
	return nil
}

func (d *driversClient) RemovePeer(ctx context.Context, endpoint, peerID string) error {
	what := "DELETE " + endpoint + "/api/v1/cluster/peer/" + peerID
	api, err := d.api(endpoint)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	resp, err := api.RemoveClusterPeerWithResponse(ctx, peerID, &generated.RemoveClusterPeerParams{})
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	code := resp.StatusCode()
	if code >= 200 && code <= 299 {
		return nil
	}
	if err := statusError(what, code, resp.Body); !errors.Is(err, ErrNotFound) {
		return err
	}
	return nil // already removed
}
