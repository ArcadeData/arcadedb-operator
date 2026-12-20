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
	"io"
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
	// Removed means the peer is only in the list the server was started with, not in the configuration the cluster
	// committed: it is no member and does not vote.
	Removed bool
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

// ErrInProgress means the server refused because a backup or a restore of the same database is already running
// (HTTP 409). The running one finishes whether or not its client is still connected.
var ErrInProgress = errors.New("arcadedb: operation already in progress")

// ErrConnectionLost means the request may have reached the server and no answer arrived, or a progress stream ended
// without a result. The server may have done the work: the caller looks before it repeats. A refused connection, where
// nothing was sent, is a plain error, and a cancelled context is the context's own error.
var ErrConnectionLost = errors.New("arcadedb: connection lost before the answer")

// ErrOutcomeUnknown means the server answered that it does not know whether the cluster has taken the restored database,
// or that only a part of the members confirmed it. As after ErrConnectionLost, the caller looks before it repeats.
var ErrOutcomeUnknown = errors.New("arcadedb: the server does not know the outcome")

// ErrUnsupported means the server is too old to answer the call: it has no download endpoint, or its answer to
// trigger backup lacks the fields the operator needs.
var ErrUnsupported = errors.New("arcadedb: not supported by this server version")

// ErrArchiveNotDescribed means TriggerBackup wrote an archive that the server could not read afterwards, so the answer
// has no size and no digest. The Archive returned with it names the file and the node: delete it from there.
var ErrArchiveNotDescribed = errors.New("arcadedb: the archive was written but cannot be described")

// ErrUnreadableAnswer means the server answered a command with success, and the answer cannot be decoded or lacks what it
// must say. From TriggerBackup: an archive was written, and nothing says under which name. Find it with ListArchives.
var ErrUnreadableAnswer = errors.New("arcadedb: the command succeeded but its answer cannot be read")

// ErrDatabaseExists means Restore was refused because the server has a database of that name.
var ErrDatabaseExists = errors.New("arcadedb: the database exists already")

// ErrURLRefused means Restore was refused because the server does not fetch from the address of the archive: a private,
// loopback or link-local one, or one it cannot resolve.
var ErrURLRefused = errors.New("arcadedb: the server does not fetch from this address")

// Archive is one backup archive on a database node.
type Archive struct {
	FileName string
	// Server is the name of the node that wrote the archive and holds it: the download comes from that node, not from
	// the leader. Empty in a listing, which does not say.
	Server string
	// SHA256 is lower-case hex, empty when the archive has no digest (written by an older server).
	SHA256 string
	Size   int64
}

// BackupClient is the operator's view of the backup and restore calls of an ArcadeDB server. The endpoint is the
// base URL of one node. Every call goes to the node it names, and the server forwards some of them: each method says
// which node answers.
//
// Context deadlines are the only limit on TriggerBackup, OpenArchive and Restore, which run for as long as the
// database is big. The other calls keep the timeout of the HTTP client.
//
// Database names are passed through as they are. The server reads the rest of a command line as the name, so no
// quoting exists; a name that is empty, has leading or trailing white space, or a line break is refused, and Restore
// also refuses a space, because the server ends the name at the first one.
type BackupClient interface {
	// ServerVersion is the version of the node asked, for example "27.1.1-SNAPSHOT", without the build suffix.
	ServerVersion(ctx context.Context, endpoint string) (string, error)
	// ListDatabases lists the databases of the node asked; it is not forwarded.
	ListDatabases(ctx context.Context, endpoint string) ([]string, error)
	// RunningOperations names the long operations, for example "restore database", that the node asked is running for
	// the database, which need not exist; it is not forwarded. A restore is in it from before its database is listed
	// until that is replicated, or dropped again because the replication failed.
	RunningOperations(ctx context.Context, endpoint, db string) ([]string, error)
	// ListArchives lists the archives of the database. A follower forwards the command to the leader, so the answer
	// is the leader's directory whichever node is asked, and Archive.Server is empty.
	ListArchives(ctx context.Context, endpoint, db string) ([]Archive, error)
	// TriggerBackup writes an archive of the database. A follower forwards the command to the leader and the archive
	// stays on the leader; Archive.Server names it. An answer without that name (a server older than 27.1.1) is
	// ErrUnsupported. A backup or restore of the database already running is ErrInProgress. When the server wrote the
	// archive but could not read it afterwards, it sends no size and no digest: the Archive returned has the file name
	// and the node and the error is ErrArchiveNotDescribed, so the caller can delete the file from that node.
	// A 504 from a follower that gave up waiting for the leader, and a 500 from an I/O failure of the forward, may
	// mean the backup is still running: ErrConnectionLost. The 504 for a leader it could not connect to is a plain error.
	// A success that cannot be decoded, or that names no file, is ErrUnreadableAnswer: an archive was written.
	TriggerBackup(ctx context.Context, endpoint, db string) (Archive, error)
	// OpenArchive streams the archive from the node asked, never forwarded: ask the node Archive.Server names. The
	// size is the Content-Length, and the caller compares what it read with it.
	OpenArchive(ctx context.Context, endpoint, db, file string) (io.ReadCloser, int64, error)
	// DeleteArchive removes the archive from the node asked, never forwarded. An archive that is gone is a success.
	DeleteArchive(ctx context.Context, endpoint, db, file string) error
	// Restore creates the database from the archive at url and reads the server's progress stream to its end; it
	// returns nil only after the success message. A follower forwards the command to the leader. The server refuses a
	// name that exists (ErrDatabaseExists), an address it does not fetch from (ErrURLRefused), and any restore while an
	// operation on the same name is running (ErrInProgress): none of the three changes anything. After ErrOutcomeUnknown
	// the database may be there, or appear later. progress gets each line with any URL reduced to scheme, host and path;
	// no error and no line has a secret part of the URL.
	Restore(ctx context.Context, endpoint, db, url string, progress func(string)) error
}

// Client is what the default implementation offers: the HA calls and the backup calls.
type Client interface {
	ArcadeClient
	BackupClient
}
