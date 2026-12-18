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
	"net/http"
	"time"

	"github.com/ArcadeData/arcadedb-drivers/go/arcadedb/generated"
	"github.com/google/uuid"
)

type driversClient struct {
	user, password string
	httpClient     *http.Client
}

// NewDriversClient returns an ArcadeClient backed by the generated ArcadeDB
// drivers client, using HTTP basic auth.
func NewDriversClient(user, password string, httpClient *http.Client) ArcadeClient {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	return &driversClient{user: user, password: password, httpClient: httpClient}
}

func (d *driversClient) api(endpoint string) (*generated.ClientWithResponses, error) {
	return generated.NewClientWithResponses(endpoint,
		generated.WithHTTPClient(d.httpClient),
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

func (d *driversClient) Status(ctx context.Context, endpoint string) (*Member, error) {
	what := "GET " + endpoint + "/api/v1/cluster"
	api, err := d.api(endpoint)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	resp, err := api.GetClusterStatusWithResponse(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	code := resp.StatusCode()
	if code < 200 || code > 299 {
		return nil, statusError(what, code, resp.Body)
	}
	if resp.JSON200 == nil {
		return nil, fmt.Errorf("%s: HTTP %d: unexpected response body", what, code)
	}
	s := resp.JSON200
	m := &Member{
		PeerID:            s.LocalPeerId,
		IsLeader:          s.IsLeader,
		RaftState:         s.RaftState,
		AppliedIndex:      int64(s.LocalAppliedIndex),
		CommitIndex:       int64(s.LocalCommitIndex),
		LeaderCommitIndex: int64(s.LeaderCommitIndex),
		Lag:               int64(s.LocalReplicationLag),
		Capabilities:      s.Capabilities,
	}
	if s.LeaderId != nil {
		m.LeaderID = *s.LeaderId
	}
	m.Peers = make([]Peer, 0, len(s.Peers))
	for _, p := range s.Peers {
		peer := Peer{ID: p.Id, Address: p.Address}
		if p.HttpAddress != nil {
			peer.HTTPAddress = *p.HttpAddress
		}
		if p.Capabilities != nil {
			peer.Capabilities = *p.Capabilities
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
