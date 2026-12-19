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

// Package objectstore moves backup archives and their manifests to and from an
// S3 compatible object store.
package objectstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// ErrNotFound is returned (wrapped) by GetJSON and Stat when the object does not exist.
var ErrNotFound = errors.New("object not found")

// MaxJSON is the size in bytes of the largest document GetJSON reads. A
// manifest of thousands of databases is smaller.
const MaxJSON = 1 << 20

// readJSON decodes the document r holds into v, up to MaxJSON.
func readJSON(r io.Reader, v any) error {
	b, err := io.ReadAll(io.LimitReader(r, MaxJSON+1))
	if err != nil {
		return err
	}
	if len(b) > MaxJSON {
		return fmt.Errorf("the document is larger than %d bytes", MaxJSON)
	}
	return json.Unmarshal(b, v)
}

// Store is the object store a backup or restore run talks to.
type Store interface {
	// PutStream uploads r under key without storing it on disk. size is the
	// known size of the stream, or -1 when unknown; the part size grows with it
	// so that large archives stay under the 10,000 part limit of S3.
	//
	// verify runs after the last byte of r was read and before the object
	// becomes visible. If verify fails, r fails or ctx is cancelled, the upload
	// is aborted and the object is never created. The original error is
	// returned, with a failed abort mentioned beside it.
	//
	// r must be bound to ctx (for an HTTP body, a request made with ctx): a
	// Read that is blocked is not interrupted by cancelling ctx, so a stalled
	// source ends the upload only when its own Read returns.
	PutStream(ctx context.Context, key string, r io.Reader, size int64, verify func() error) error
	// PutJSON stores v, JSON encoded, under key.
	PutJSON(ctx context.Context, key string, v any) error
	// GetJSON reads the object under key into v. A missing object returns
	// ErrNotFound. One larger than MaxJSON is an error, and is not read to its end:
	// anybody who can write to the bucket could have put it there.
	GetJSON(ctx context.Context, key string, v any) error
	// Stat returns the size of the object under key. A missing object returns ErrNotFound.
	Stat(ctx context.Context, key string) (int64, error)
	// List returns every key that starts with prefix, in lexical order.
	List(ctx context.Context, prefix string) ([]string, error)
	// PresignGet returns a URL that downloads key for ttl. The URL is a secret:
	// never log it and never put it in an error or a status.
	PresignGet(ctx context.Context, key string, ttl time.Duration) (string, error)
}

// Key returns the object key of a run's file:
//
//	<prefix>/<namespace>/<cluster>/<run>/<db><ext>
//
// run is "<backup name>-<first 8 of the uid>". ext includes the dot (".zip",
// ".json"). Empty segments, and leading and trailing slashes of prefix, are
// dropped, so an empty prefix gives "<namespace>/<cluster>/<run>/<db><ext>".
//
// The database name is percent-encoded: every byte outside [A-Za-z0-9_-] and
// the dot becomes %XX, so a space, "+", "%", "/" or non-ASCII text can never
// be misread as a key separator or a URL escape. The names "run", "." and ".."
// are encoded too ("%72un"), so a database called "run" cannot collide with the
// run manifest "run.json" that sits beside the archives, and a dot-only name
// is never a path segment. The encoding is reversible: DatabaseFromKey gives
// the name back from any key Key produced, which is how a restore learns the
// database names from List.
func Key(prefix, namespace, cluster, run, db, ext string) string {
	return RunPrefix(prefix, namespace, cluster, run) + encodeDatabase(db) + ext
}

// RunPrefix returns the key prefix of everything one run wrote, with a trailing
// slash, ready for List. The run manifest is RunPrefix + "run.json".
func RunPrefix(prefix, namespace, cluster, run string) string {
	var b strings.Builder
	for _, seg := range []string{strings.Trim(prefix, "/"), namespace, cluster, run} {
		seg = strings.Trim(seg, "/")
		if seg == "" {
			continue
		}
		b.WriteString(seg)
		b.WriteByte('/')
	}
	return b.String()
}

// DatabaseFromKey is the inverse of Key: it returns the database name and the
// extension of a key under a run prefix, ("", "", false) if key is not one
// written by Key. The run manifest "run.json" is not a database file.
func DatabaseFromKey(key string) (db, ext string, ok bool) {
	base := key[strings.LastIndexByte(key, '/')+1:]
	if base == "run.json" {
		return "", "", false
	}
	dot := strings.LastIndexByte(base, '.')
	if dot <= 0 {
		return "", "", false
	}
	name, err := decodeDatabase(base[:dot])
	if err != nil {
		return "", "", false
	}
	if encodeDatabase(name) != base[:dot] {
		return "", "", false // not what Key writes, e.g. %6Frders
	}
	return name, base[dot:], true
}

const hexDigits = "0123456789ABCDEF"

func encodeDatabase(db string) string {
	if db == "run" || db == "." || db == ".." {
		return "%" + hex2(db[0]) + db[1:]
	}
	var b strings.Builder
	for i := 0; i < len(db); i++ {
		c := db[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' {
			b.WriteByte(c)
			continue
		}
		b.WriteString("%" + hex2(c))
	}
	return b.String()
}

func hex2(c byte) string { return string([]byte{hexDigits[c>>4], hexDigits[c&15]}) }

func decodeDatabase(s string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			b.WriteByte(s[i])
			continue
		}
		if i+2 >= len(s) {
			return "", errors.New("truncated escape")
		}
		hi, lo := unhex(s[i+1]), unhex(s[i+2])
		if hi < 0 || lo < 0 {
			return "", errors.New("bad escape")
		}
		b.WriteByte(byte(hi<<4 | lo))
		i += 2
	}
	return b.String(), nil
}

func unhex(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	}
	return -1
}
