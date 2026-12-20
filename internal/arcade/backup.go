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
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/ArcadeData/arcadedb-drivers/go/arcadedb/generated"
	"github.com/google/uuid"
)

var (
	_ Client = (*driversClient)(nil)

	// urlPattern finds a URL inside a message. The server repeats the restore URL, which is presigned, in its progress
	// lines and in its errors.
	urlPattern = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s'"<>]+`)
	// signedParameter finds a parameter of a presigned URL outside one, also when its value was cut.
	signedParameter = regexp.MustCompile(`(?i)(X-Amz-[a-z-]+=)[^\s&'"<>]+`)
)

const (
	// maxMessage bounds the server text kept in an error.
	maxMessage = 600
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
	s = signedParameter.ReplaceAllString(s, "$1<redacted>")
	if len(d.password) >= 4 {
		s = strings.ReplaceAll(s, d.password, "<redacted>")
	}
	if len(s) > maxMessage {
		cut := maxMessage
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut] + "..."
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
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		// nothing was sent either: the request follows the handshake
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

// forwardedError maps a non-2xx answer to a command that a follower forwards to the leader. Two answers of the follower
// leave open whether the command runs on the leader (LeaderCommandForwarder, the same in 26.12.1 and 27.1.1): HTTP 504
// when its deadline passed ("it may still be running on the leader"), and HTTP 500 carrying an I/O exception when the
// forward broke (I/O, network and TLS exceptions, ConnectException included). Both are ErrConnectionLost. Only the 504 for
// a leader it could not connect to says the command did not run, and stays a plain error.
func (d *driversClient) forwardedError(what string, code int, body []byte, secrets ...string) error {
	var e struct {
		Error     string `json:"error"`
		Exception string `json:"exception"`
	}
	_ = json.Unmarshal(body, &e)
	lost := false
	switch code {
	case http.StatusGatewayTimeout:
		lost = !strings.Contains(e.Error, "The command did not run")
	case http.StatusInternalServerError:
		// No exemption for java.net.ConnectException: older JDKs report a leader that accepted the request and closed
		// before any header byte as ConnectException "HTTP/1.1 header parser received no bytes".
		lost = strings.HasPrefix(e.Exception, "java.io.") || strings.HasPrefix(e.Exception, "java.net.") ||
			strings.HasPrefix(e.Exception, "java.nio.") || strings.HasPrefix(e.Exception, "javax.net.ssl.")
	}
	if !lost {
		return d.httpError(what, code, body, secrets...)
	}
	msg := serverMessage(body)
	if e.Exception != "" && !strings.Contains(msg, e.Exception) {
		msg += " (" + e.Exception + ")"
	}
	return fmt.Errorf("%s: HTTP %d: %w: %s", what, code, ErrConnectionLost, d.scrub(msg, secrets...))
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
func (d *driversClient) commandJSON(ctx context.Context, hc *http.Client, endpoint, what, command string, forwarded bool, out any) error {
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
		if forwarded {
			return d.forwardedError(what, resp.StatusCode, body)
		}
		return d.httpError(what, resp.StatusCode, body)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%s: HTTP %d: %w: %w", what, resp.StatusCode, ErrUnreadableAnswer, err)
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
	if err := d.commandJSON(ctx, d.httpClient, endpoint, "list databases", "list databases", false, &out); err != nil {
		return nil, err
	}
	if out.Result == nil {
		return nil, errors.New("list databases: answer lacks the list")
	}
	return out.Result, nil
}

// RunningOperations reads GET /api/v1/progress/{database}, which each node answers for itself.
func (d *driversClient) RunningOperations(ctx context.Context, endpoint, db string) ([]string, error) {
	const what = "GET /api/v1/progress"
	if err := checkName(db); err != nil {
		return nil, err
	}
	api, err := d.api(endpoint)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	resp, err := api.GetOperationProgress(ctx, db)
	if err != nil {
		return nil, d.transportError(ctx, what, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, d.transportError(ctx, what, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, d.httpError(what, resp.StatusCode, body)
	}
	var out struct {
		Result *[]struct {
			Operation string `json:"operation"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.Result == nil {
		return nil, fmt.Errorf("%s: HTTP %d: the answer lacks the list", what, resp.StatusCode)
	}
	names := make([]string, len(*out.Result))
	for i, op := range *out.Result {
		names[i] = op.Operation
	}
	return names, nil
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
	if err := d.commandJSON(ctx, d.httpClient, endpoint, "list backups", "list backups "+db, false, &out); err != nil {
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
	if err := d.commandJSON(ctx, d.longClient, endpoint, what, "trigger backup "+db, true, &out); err != nil {
		return Archive{}, err
	}
	name := out.FileName
	if name == "" {
		name = out.BackupFile
	}
	if out.Server == "" {
		return Archive{}, fmt.Errorf("%s: %w: the answer does not name the node that wrote the archive, the server is older than 27.1.1", what, ErrUnsupported)
	}
	if name == "" {
		return Archive{}, fmt.Errorf("%s: %w: it names no archive file", what, ErrUnreadableAnswer)
	}
	a := Archive{FileName: name, Server: out.Server, SHA256: out.SHA256}
	if out.Size == nil {
		// The server finished the backup and then could not read the archive: it exists, so the caller may delete it.
		return a, fmt.Errorf("%s: %w: %s on %s has no size and no digest", what, ErrArchiveNotDescribed, name, out.Server)
	}
	a.Size = *out.Size
	return a, nil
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

// urlSecrets returns what a text must not repeat of a presigned URL, the longest first: its query, and the values that
// sign it, escaped and not.
func urlSecrets(restoreURL string) []string {
	u, err := url.Parse(restoreURL)
	if err != nil {
		return nil
	}
	secrets := []string{u.RawQuery}
	for _, name := range []string{"X-Amz-Security-Token", "X-Amz-Credential", "X-Amz-Signature"} {
		if v := u.Query().Get(name); v != "" {
			secrets = append(secrets, url.QueryEscape(v), v)
		}
	}
	return secrets
}

// outcomeUnknown tells from the class in the error event of a restore that the database was handed to Raft and may be
// committed: nobody knows (the first two), or a majority has it and another member did not confirm it (the next two).
//
// The event names the cause when the server's exception has one, and the last of the four has one after a wait that ran
// out or failed: these are the two of java.util.concurrent. In a restore nothing before Raft gives them: whatever goes
// wrong with the archive is a RestoreException.
func outcomeUnknown(exception string) bool {
	switch exception {
	case "java.util.concurrent.TimeoutException", "java.util.concurrent.ExecutionException":
		return true
	}
	switch exception[strings.LastIndex(exception, ".")+1:] {
	case "TransactionOutcomeUnknownException", "ReplicationDispatchedTimeoutException",
		"TransactionCommittedRemotelyException", "MajorityCommittedAllFailedException":
		return true
	}
	return false
}

// restoreError maps a non-2xx answer to a restore. The server names the exception also when it conceals the detail.
func (d *driversClient) restoreError(what, db string, code int, body []byte, secrets []string) error {
	err := d.forwardedError(what, code, body, secrets...)
	var e struct {
		Exception string `json:"exception"`
	}
	_ = json.Unmarshal(body, &e)
	switch {
	case code == http.StatusForbidden && strings.HasSuffix(e.Exception, "RestoreImportUrlNotAllowedException"):
		return fmt.Errorf("%w: %w", ErrURLRefused, err)
	case code == http.StatusBadRequest && strings.Contains(serverMessage(body), "Database '"+db+"' already exists"):
		return fmt.Errorf("%w: %w", ErrDatabaseExists, err)
	}
	return err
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
	secrets := urlSecrets(restoreURL)
	resp, err := d.postCommand(ctx, d.longClient, endpoint, what, "restore database "+db+" "+restoreURL, "text/event-stream")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return d.restoreError(what, db, resp.StatusCode, body, secrets)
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
			Status    string `json:"status"`
			Message   string `json:"message"`
			Exception string `json:"exception"`
		}
		if json.Unmarshal([]byte(strings.TrimSpace(data)), &event) != nil {
			continue
		}
		switch event.Status {
		case "progress":
			if progress != nil {
				progress(d.scrub(event.Message, secrets...))
			}
		case "completed":
			return nil
		case "error":
			if event.Exception == "" {
				// The leader's own error events always name an exception. One without is the follower's: its relay
				// broke or its deadline passed, and the restore may still be running on the leader.
				return fmt.Errorf("%s: %w: %s", what, ErrConnectionLost, d.scrub(event.Message, secrets...))
			}
			if outcomeUnknown(event.Exception) {
				return fmt.Errorf("%s: %w: %s", what, ErrOutcomeUnknown, d.scrub(event.Message, secrets...))
			}
			return fmt.Errorf("%s: %s", what, d.scrub(event.Message, secrets...))
		}
	}
	if err := lines.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return fmt.Errorf("%s: %w: a line of the progress stream is too long", what, ErrConnectionLost)
		}
		return d.transportError(ctx, what, err)
	}
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("%s: %w", what, cerr)
	}
	return fmt.Errorf("%s: %w: the progress stream ended without a result", what, ErrConnectionLost)
}
