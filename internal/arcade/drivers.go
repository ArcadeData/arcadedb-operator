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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"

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
		peer := Peer{ID: p.ID, Address: p.Address, Capabilities: p.Capabilities}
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

var (
	_ Client = (*driversClient)(nil)

	// urlPattern finds a URL inside a message. The server repeats the restore URL, which is presigned, in its progress
	// lines and in its errors.
	urlPattern = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s'"<>]+`)
)

const (
	// maxMessage bounds the server text kept in an error.
	maxMessage = 300
	// errorNoRoute is what a server without the route answers; an archive that is not there answers differently.
	errorNoRoute = "The requested resource does not exist"
)

// scrub removes from a text coming from the server what must not reach a log, an Event or a status: any URL is cut
// to scheme, host and path (no query, no credentials), the given secrets and the password go, and the text is bounded.
func (d *driversClient) scrub(s string, secrets ...string) string {
	s = urlPattern.ReplaceAllStringFunc(s, func(m string) string {
		u, err := url.Parse(m)
		if err != nil || u.Host == "" {
			return "<url>"
		}
		return u.Scheme + "://" + u.Host + u.EscapedPath()
	})
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "<redacted>")
		}
	}
	if len(d.password) >= 4 {
		s = strings.ReplaceAll(s, d.password, "<redacted>")
	}
	if len(s) > maxMessage {
		s = s[:maxMessage] + "..."
	}
	return s
}

// transportError turns the error of an HTTP round trip or of reading its answer into the package's errors. The
// *url.Error of the standard library prints the full URL, so only its cause is kept.
func (d *driversClient) transportError(ctx context.Context, what string, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("%s: %w", what, cerr)
	}
	if uerr, ok := errors.AsType[*url.Error](err); ok {
		err = uerr.Err
	}
	if oerr, ok := errors.AsType[*net.OpError](err); ok && oerr.Op == "dial" {
		// nothing was sent
		return fmt.Errorf("%s: %s", what, d.scrub(err.Error()))
	}
	return fmt.Errorf("%s: %w: %s", what, ErrConnectionLost, d.scrub(err.Error()))
}

// serverMessage is the text of a non-2xx answer: the error, and the detail when it says more.
func serverMessage(body []byte) string {
	var e struct {
		Error  string `json:"error"`
		Detail string `json:"detail"`
	}
	if json.Unmarshal(body, &e) != nil || e.Error == "" {
		return strings.TrimSpace(string(body))
	}
	if e.Detail != "" && e.Detail != e.Error {
		return e.Error + ": " + e.Detail
	}
	return e.Error
}

// httpError maps a non-2xx answer. what names the call; secrets are cut from the server's text.
func (d *driversClient) httpError(what string, code int, body []byte, secrets ...string) error {
	if code == http.StatusConflict {
		return fmt.Errorf("%s: HTTP %d: %w: %s", what, code, ErrInProgress, d.scrub(serverMessage(body), secrets...))
	}
	err := statusError(what, code, nil)
	if code == http.StatusUnauthorized || code == http.StatusForbidden || code == http.StatusNotFound {
		// A 403 is also the server refusing a restore URL on a private address, so the server's reason stays.
		return fmt.Errorf("%w: %s", err, d.scrub(serverMessage(body), secrets...))
	}
	return fmt.Errorf("%s: HTTP %d: %s", what, code, d.scrub(serverMessage(body), secrets...))
}

// checkName refuses a database name the server would read as another one: it takes the rest of the command line,
// trimmed, as the name.
func checkName(db string) error {
	if db == "" {
		return errors.New("database name is empty")
	}
	if strings.TrimFunc(db, func(r rune) bool { return r <= ' ' || unicode.IsSpace(r) }) != db {
		return fmt.Errorf("database name %q has leading or trailing white space, which the server trims", db)
	}
	if strings.ContainsFunc(db, unicode.IsControl) {
		return fmt.Errorf("database name %q has a control character", db)
	}
	return nil
}

// postCommand sends one server command. The caller closes the body.
func (d *driversClient) postCommand(ctx context.Context, hc *http.Client, endpoint, what, command string, accept string) (*http.Response, error) {
	api, err := d.apiWith(hc, endpoint)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	payload, err := json.Marshal(map[string]string{"command": command})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	resp, err := api.ExecuteServerCommandWithBody(ctx, &generated.ExecuteServerCommandParams{}, "application/json", strings.NewReader(string(payload)),
		func(_ context.Context, req *http.Request) error {
			if accept != "" {
				req.Header.Set("Accept", accept)
			}
			return nil
		})
	if err != nil {
		return nil, d.transportError(ctx, what, err)
	}
	return resp, nil
}

// commandJSON runs a command that answers one JSON document, and decodes it into out.
func (d *driversClient) commandJSON(ctx context.Context, hc *http.Client, endpoint, what, command string, out any) error {
	resp, err := d.postCommand(ctx, hc, endpoint, what, command, "")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return d.transportError(ctx, what, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return d.httpError(what, resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%s: HTTP %d: unexpected response body: %w", what, resp.StatusCode, err)
	}
	return nil
}

func (d *driversClient) ServerVersion(ctx context.Context, endpoint string) (string, error) {
	const what = "GET /api/v1/server"
	api, err := d.api(endpoint)
	if err != nil {
		return "", fmt.Errorf("%s: %w", what, err)
	}
	mode := generated.GetServerInfoParamsMode("basic")
	resp, err := api.GetServerInfo(ctx, &generated.GetServerInfoParams{Mode: &mode})
	if err != nil {
		return "", d.transportError(ctx, what, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", d.transportError(ctx, what, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return "", d.httpError(what, resp.StatusCode, body)
	}
	var info struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(body, &info); err != nil || info.Version == "" {
		return "", fmt.Errorf("%s: HTTP %d: answer lacks the version", what, resp.StatusCode)
	}
	// "27.1.1-SNAPSHOT (build 2917c06.../1797699982009/main)"
	version, _, _ := strings.Cut(info.Version, " (")
	return version, nil
}

// ListDatabases lists the databases of the node asked; the command is not forwarded.
func (d *driversClient) ListDatabases(ctx context.Context, endpoint string) ([]string, error) {
	var out struct {
		Result []string `json:"result"`
	}
	if err := d.commandJSON(ctx, d.httpClient, endpoint, "list databases", "list databases", &out); err != nil {
		return nil, err
	}
	if out.Result == nil {
		return nil, errors.New("list databases: answer lacks the list")
	}
	return out.Result, nil
}

// ListArchives lists the archives of db: a follower forwards the command to the leader, so the leader's directory
// answers whichever node is asked.
func (d *driversClient) ListArchives(ctx context.Context, endpoint, db string) ([]Archive, error) {
	if err := checkName(db); err != nil {
		return nil, err
	}
	var out struct {
		Backups *[]struct {
			FileName string `json:"fileName"`
			Size     int64  `json:"size"`
			SHA256   string `json:"sha256"`
		} `json:"backups"`
	}
	if err := d.commandJSON(ctx, d.httpClient, endpoint, "list backups", "list backups "+db, &out); err != nil {
		return nil, err
	}
	if out.Backups == nil {
		return nil, errors.New("list backups: answer lacks the list")
	}
	archives := make([]Archive, 0, len(*out.Backups))
	for _, b := range *out.Backups {
		archives = append(archives, Archive{FileName: b.FileName, SHA256: b.SHA256, Size: b.Size})
	}
	return archives, nil
}

// TriggerBackup runs the command on the node asked, which forwards it to the leader.
func (d *driversClient) TriggerBackup(ctx context.Context, endpoint, db string) (Archive, error) {
	const what = "trigger backup"
	if err := checkName(db); err != nil {
		return Archive{}, err
	}
	var out struct {
		BackupFile string `json:"backupFile"`
		Server     string `json:"server"`
		FileName   string `json:"fileName"`
		Size       *int64 `json:"size"`
		SHA256     string `json:"sha256"`
	}
	if err := d.commandJSON(ctx, d.longClient, endpoint, what, "trigger backup "+db, &out); err != nil {
		return Archive{}, err
	}
	name := out.FileName
	if name == "" {
		name = out.BackupFile
	}
	if name == "" || out.Server == "" || out.Size == nil {
		return Archive{}, fmt.Errorf("%s: %w: the answer names no node and no size, the server is older than 27.1.1", what, ErrUnsupported)
	}
	return Archive{FileName: name, Server: out.Server, SHA256: out.SHA256, Size: *out.Size}, nil
}

// archiveRequest builds a request on the download route. The names are escaped once, as one path segment each.
func (d *driversClient) archiveRequest(ctx context.Context, method, endpoint, db, file string) (*http.Request, error) {
	if err := checkName(db); err != nil {
		return nil, err
	}
	if file == "" {
		return nil, errors.New("archive name is empty")
	}
	target := strings.TrimRight(endpoint, "/") + "/api/v1/server/backups/" + url.PathEscape(db) + "/" + url.PathEscape(file)
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		if uerr, ok := errors.AsType[*url.Error](err); ok {
			err = uerr.Err
		}
		return nil, fmt.Errorf("%s archive: %w", method, err)
	}
	req.SetBasicAuth(d.user, d.password)
	req.Header.Set("X-Request-Id", uuid.NewString())
	// An archive is a zip: no transparent decompression, so Content-Length is the size of the bytes the caller reads.
	req.Header.Set("Accept-Encoding", "identity")
	return req, nil
}

// OpenArchive downloads from the node asked: the route is never forwarded, so this is the node that holds the file.
func (d *driversClient) OpenArchive(ctx context.Context, endpoint, db, file string) (io.ReadCloser, int64, error) {
	const what = "GET backup archive"
	req, err := d.archiveRequest(ctx, http.MethodGet, endpoint, db, file)
	if err != nil {
		return nil, 0, err
	}
	resp, err := d.longClient.Do(req)
	if err != nil {
		return nil, 0, d.transportError(ctx, what, err)
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if resp.StatusCode == http.StatusNotFound && serverMessage(body) == errorNoRoute {
			return nil, 0, fmt.Errorf("%s: %w: the server has no download route, it is older than 27.1.1", what, ErrUnsupported)
		}
		return nil, 0, d.httpError(what, resp.StatusCode, body)
	}
	if resp.ContentLength < 0 {
		_ = resp.Body.Close()
		// Without it a transfer that ends early would look complete.
		return nil, 0, fmt.Errorf("%s: the answer has no Content-Length", what)
	}
	return resp.Body, resp.ContentLength, nil
}

// DeleteArchive deletes on the node asked: the route is never forwarded. Gone already is success.
func (d *driversClient) DeleteArchive(ctx context.Context, endpoint, db, file string) error {
	const what = "DELETE backup archive"
	req, err := d.archiveRequest(ctx, http.MethodDelete, endpoint, db, file)
	if err != nil {
		return err
	}
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return d.transportError(ctx, what, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return d.transportError(ctx, what, err)
	}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode <= 299:
		return nil
	case resp.StatusCode == http.StatusNotFound && serverMessage(body) == errorNoRoute:
		// Not "gone": the server has no such route, and the archive is still there.
		return fmt.Errorf("%s: %w: the server has no delete route, it is older than 27.1.1", what, ErrUnsupported)
	case resp.StatusCode == http.StatusNotFound:
		return nil
	}
	return d.httpError(what, resp.StatusCode, body)
}

// Restore runs the command on the node asked, which forwards it to the leader, and follows its event stream.
func (d *driversClient) Restore(ctx context.Context, endpoint, db, restoreURL string, progress func(string)) error {
	what := "restore database " + db
	if err := checkName(db); err != nil {
		return err
	}
	if strings.ContainsRune(db, ' ') {
		return fmt.Errorf("%s: the server ends the name at the first space, a database named %q cannot be restored", what, db)
	}
	if restoreURL == "" || strings.ContainsFunc(restoreURL, unicode.IsSpace) {
		return fmt.Errorf("%s: the archive URL is empty or has white space", what)
	}
	var query string
	if u, err := url.Parse(restoreURL); err == nil {
		query = u.RawQuery
	}
	resp, err := d.postCommand(ctx, d.longClient, endpoint, what, "restore database "+db+" "+restoreURL, "text/event-stream")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return d.httpError(what, resp.StatusCode, body, query)
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		return fmt.Errorf("%s: HTTP %d: the answer is not a progress stream", what, resp.StatusCode)
	}

	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for lines.Scan() {
		data, ok := strings.CutPrefix(lines.Text(), "data:")
		if !ok {
			continue
		}
		var event struct {
			Status  string `json:"status"`
			Message string `json:"message"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(data)), &event) != nil {
			continue
		}
		switch event.Status {
		case "progress":
			if progress != nil {
				progress(d.scrub(event.Message, query))
			}
		case "completed":
			return nil
		case "error":
			return fmt.Errorf("%s: %s", what, d.scrub(event.Message, query))
		}
	}
	if err := lines.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return fmt.Errorf("%s: a line of the progress stream is too long", what)
		}
		return d.transportError(ctx, what, err)
	}
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("%s: %w", what, cerr)
	}
	return fmt.Errorf("%s: %w: the progress stream ended without a result", what, ErrConnectionLost)
}
