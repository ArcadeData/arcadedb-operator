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

package objectstore

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/gomega"
)

const (
	testBucket = "bkt"
	bigKey     = "k/big.zip"
	aZip       = "a.zip"
	ordersDB   = "orders"
	testSecret = "s3cr3t-key-value"
	envRegion  = "eu-south-1"
)

// fakeS3 is the part of the S3 API the store uses, path style. strict makes it
// reject what some S3 compatible stores reject: trailing checksums.
type fakeS3 struct {
	mu        sync.Mutex
	objects   map[string][]byte
	uploads   map[string]map[int]int64 // uploadID -> part number -> size
	uploadKey map[string]string
	completed []string
	aborted   []string
	created   []string
	strictBad []string
	// uploaded counts the bytes of part and object bodies fully received.
	uploaded atomic.Int64
	// onPart, if set, runs when a part body is about to be read.
	onPart  func(n int)
	pageMax int
	// failStatus, if set, answers every request with it.
	failStatus int
	// keep stores the bytes of the parts, so a multipart object has its content.
	keep  bool
	parts map[string]map[int][]byte // uploadID -> part number -> bytes
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string][]byte{}, uploads: map[string]map[int]int64{}, uploadKey: map[string]string{}, pageMax: 2, parts: map[string]map[int][]byte{}}
}

func (f *fakeS3) start(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return srv
}

func (f *fakeS3) snapshot() (completed, aborted, created []string, objects map[string][]byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	objects = maps.Clone(f.objects)
	return append([]string(nil), f.completed...), append([]string(nil), f.aborted...), append([]string(nil), f.created...), objects
}

func (f *fakeS3) serve(w http.ResponseWriter, r *http.Request) {
	if f.failStatus != 0 {
		w.WriteHeader(f.failStatus)
		_, _ = fmt.Fprintf(w, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`)
		return
	}
	if r.Header.Get("X-Amz-Trailer") != "" || strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") ||
		r.Header.Get("X-Amz-Sdk-Checksum-Algorithm") != "" || r.Header.Get("X-Amz-Checksum-Crc32") != "" {
		f.mu.Lock()
		f.strictBad = append(f.strictBad, r.Method+" "+r.URL.String())
		f.mu.Unlock()
		w.WriteHeader(http.StatusNotImplemented)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/"+testBucket)
	key := strings.TrimPrefix(path, "/")
	q := r.URL.Query()
	switch {
	case r.Method == http.MethodGet && key == "" && q.Get("list-type") == "2":
		f.list(w, q)
	case r.Method == http.MethodPost && q.Has("uploads"):
		f.mu.Lock()
		id := "up" + strconv.Itoa(len(f.created)+1)
		f.created = append(f.created, key)
		f.uploads[id] = map[int]int64{}
		f.uploadKey[id] = key
		f.mu.Unlock()
		_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>x</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, testBucket, id)
	case r.Method == http.MethodPut && q.Has("partNumber"):
		n, _ := strconv.Atoi(q.Get("partNumber"))
		if f.onPart != nil {
			f.onPart(n)
		}
		body, _ := io.ReadAll(r.Body)
		size := int64(len(body))
		f.uploaded.Add(size)
		f.mu.Lock()
		f.uploads[q.Get("uploadId")][n] = size
		if f.keep {
			if f.parts[q.Get("uploadId")] == nil {
				f.parts[q.Get("uploadId")] = map[int][]byte{}
			}
			f.parts[q.Get("uploadId")][n] = body
		}
		f.mu.Unlock()
		w.Header().Set("ETag", `"part`+strconv.Itoa(n)+`"`)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		f.mu.Lock()
		f.completed = append(f.completed, key)
		var content []byte
		var nums []int
		for num := range f.parts[q.Get("uploadId")] {
			nums = append(nums, num)
		}
		slices.Sort(nums)
		for _, num := range nums {
			content = append(content, f.parts[q.Get("uploadId")][num]...)
		}
		f.objects[key] = content
		f.mu.Unlock()
		_, _ = fmt.Fprintf(w, `<CompleteMultipartUploadResult><Key>%s</Key></CompleteMultipartUploadResult>`, key)
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		f.mu.Lock()
		f.aborted = append(f.aborted, key)
		delete(f.uploads, q.Get("uploadId"))
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		b, _ := io.ReadAll(r.Body)
		f.uploaded.Add(int64(len(b)))
		sum := md5.Sum(b)
		f.mu.Lock()
		f.objects[key] = b
		f.mu.Unlock()
		w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		f.mu.Lock()
		b, ok := f.objects[key]
		f.mu.Unlock()
		if !ok {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprint(w, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		if r.Method == http.MethodGet {
			_, _ = w.Write(b)
		}
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

type listContents struct {
	Key string
}
type listResult struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	Name                  string
	EncodingType          string
	IsTruncated           bool
	NextContinuationToken string `xml:",omitempty"`
	Contents              []listContents
}

func (f *fakeS3) list(w http.ResponseWriter, q url.Values) {
	prefix := q.Get("prefix")
	f.mu.Lock()
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	f.mu.Unlock()
	slices.Sort(keys)
	start := 0
	if tok := q.Get("continuation-token"); tok != "" {
		start, _ = strconv.Atoi(tok)
	}
	end := min(start+f.pageMax, len(keys))
	res := listResult{Name: testBucket, IsTruncated: end < len(keys)}
	if res.IsTruncated {
		res.NextContinuationToken = strconv.Itoa(end)
	}
	for _, k := range keys[start:end] {
		if q.Get("encoding-type") == "url" {
			res.EncodingType = "url"
			k = url.QueryEscape(k)
		}
		res.Contents = append(res.Contents, listContents{Key: k})
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(res)
}

func newStore(t *testing.T, endpoint string, partSize int64) *S3 {
	t.Helper()
	dir := t.TempDir()
	for name, val := range map[string]string{"accessKeyId": "AKIDEXAMPLE", "secretAccessKey": testSecret, "sessionToken": "tok-xyz"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(val+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s, err := NewS3(context.Background(), Config{
		Bucket: testBucket, Region: defaultRegion, Endpoint: endpoint, ForcePathStyle: true, CredentialsDir: dir, PartSize: partSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// patternReader yields n bytes, and records how far it has been read.
type patternReader struct {
	left     int64
	consumed atomic.Int64
	failAt   int64 // fail with err once this many bytes were read (0 = never)
	err      error
	onRead   func(consumed int64)
}

func (p *patternReader) Read(b []byte) (int, error) {
	if p.failAt > 0 && p.consumed.Load() >= p.failAt {
		return 0, p.err
	}
	if p.left == 0 {
		return 0, io.EOF
	}
	n := min(int64(len(b)), p.left)
	if p.failAt > 0 && p.consumed.Load()+n > p.failAt {
		n = p.failAt - p.consumed.Load()
	}
	p.left -= n
	c := p.consumed.Add(n)
	if p.onRead != nil {
		p.onRead(c)
	}
	return int(n), nil
}

func TestKey(t *testing.T) {
	g := NewWithT(t)
	g.Expect(Key("backups", "ns", "c1", "nightly-1a2b3c4d", ordersDB, ".zip")).To(Equal("backups/ns/c1/nightly-1a2b3c4d/orders.zip"))
	g.Expect(Key("backups", "ns", "c1", "nightly-1a2b3c4d", ordersDB, ".json")).To(Equal("backups/ns/c1/nightly-1a2b3c4d/orders.json"))
	// empty prefix, and slashes around the prefix
	g.Expect(Key("", "ns", "c1", "r-12345678", "d", ".zip")).To(Equal("ns/c1/r-12345678/d.zip"))
	g.Expect(Key("/a/b/", "ns", "c1", "r-12345678", "d", ".zip")).To(Equal("a/b/ns/c1/r-12345678/d.zip"))
	g.Expect(Key("//", "ns", "c1", "r-12345678", "d", ".zip")).To(Equal("ns/c1/r-12345678/d.zip"))
	g.Expect(RunPrefix("p", "ns", "c1", "r-12345678")).To(Equal("p/ns/c1/r-12345678/"))
}

func TestKeyDatabaseNameRoundTrip(t *testing.T) {
	g := NewWithT(t)
	names := []string{ordersDB, "my db", "a+b", "100%", "%41", "naïve-日本", "a/b", "../x", "..", ".", "run", "Run", "a.b", "", "x%2Fy", "emoji😀"}
	seen := map[string]string{}
	for _, name := range names {
		key := Key("p", "ns", "c", "r-12345678", name, ".zip")
		g.Expect(key).To(HavePrefix("p/ns/c/r-12345678/"), name)
		rest := strings.TrimPrefix(key, "p/ns/c/r-12345678/")
		g.Expect(rest).NotTo(ContainSubstring("/"), name)
		g.Expect(rest).NotTo(Equal("run.json"))
		if prev, dup := seen[key]; dup {
			t.Fatalf("%q and %q map to the same key %q", prev, name, key)
		}
		seen[key] = name
		if name == "" {
			continue
		}
		db, ext, ok := DatabaseFromKey(key)
		g.Expect(ok).To(BeTrue(), name)
		g.Expect(db).To(Equal(name))
		g.Expect(ext).To(Equal(".zip"))
	}
}

func TestDatabaseCalledRunDoesNotCollideWithRunManifest(t *testing.T) {
	g := NewWithT(t)
	manifest := RunPrefix("p", "ns", "c", "r-12345678") + "run.json"
	meta := Key("p", "ns", "c", "r-12345678", "run", ".json")
	g.Expect(meta).NotTo(Equal(manifest))
	_, _, ok := DatabaseFromKey(manifest)
	g.Expect(ok).To(BeFalse())
	db, ext, ok := DatabaseFromKey(meta)
	g.Expect(ok).To(BeTrue())
	g.Expect(db).To(Equal("run"))
	g.Expect(ext).To(Equal(".json"))
}

func TestDatabaseFromKeyRejectsForeignKeys(t *testing.T) {
	g := NewWithT(t)
	for _, k := range []string{"p/ns/c/r/noext", "p/ns/c/r/.json", "p/ns/c/r/bad%zz.zip", "p/ns/c/r/trunc%4.zip", "p/ns/c/r/"} {
		_, _, ok := DatabaseFromKey(k)
		g.Expect(ok).To(BeFalse(), k)
	}
}

func TestPartSizeGrowsWithSizeAndStaysUnderPartLimit(t *testing.T) {
	g := NewWithT(t)
	g.Expect(partSizeFor(0, defaultPartSize)).To(Equal(defaultPartSize))
	g.Expect(partSizeFor(100*mib, defaultPartSize)).To(Equal(defaultPartSize))
	g.Expect(partSizeFor(-1, defaultPartSize)).To(Equal(unknownSizePartSize))
	g.Expect(partSizeFor(1, 1)).To(BeNumerically(">=", minPartSize))
	const tib = int64(1) << 40
	for _, size := range []int64{100 * mib, 150 * 1024 * mib, tib, 5 * tib} {
		ps := partSizeFor(size, defaultPartSize)
		parts := (size + ps - 1) / ps
		g.Expect(parts).To(BeNumerically("<=", maxParts), "size %d", size)
		g.Expect(ps).To(BeNumerically("<=", maxPartSize))
	}
	g.Expect(partSizeFor(5*tib, defaultPartSize)).To(BeNumerically("<", 1024*mib))
}

func TestPutStreamSmallArchiveVerifiesBeforeAnythingIsVisible(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 0)
	var visibleDuringVerify int
	err := store.PutStream(context.Background(), "k/small.zip", strings.NewReader("hello"), 5, func() error {
		_, _, _, objs := f.snapshot()
		visibleDuringVerify = len(objs)
		return nil
	})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(visibleDuringVerify).To(Equal(0))
	_, _, _, objs := f.snapshot()
	g.Expect(objs).To(HaveKeyWithValue("k/small.zip", []byte("hello")))
}

func TestPutStreamSmallArchiveFailedVerifyStoresNothing(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 0)
	bad := errors.New("sha mismatch")
	err := store.PutStream(context.Background(), "k/small.zip", strings.NewReader("hello"), 5, func() error { return bad })
	g.Expect(err).To(MatchError(bad))
	_, _, created, objs := f.snapshot()
	g.Expect(objs).To(BeEmpty())
	g.Expect(created).To(BeEmpty())
}

func TestPutStreamMultipartCompletesAfterVerify(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	size := 12*mib + 17 // three parts, the last short
	var completedDuringVerify int
	err := store.PutStream(context.Background(), bigKey, &patternReader{left: size}, size, func() error {
		c, _, _, _ := f.snapshot()
		completedDuringVerify = len(c)
		return nil
	})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(completedDuringVerify).To(Equal(0))
	completed, aborted, created, _ := f.snapshot()
	g.Expect(created).To(Equal([]string{bigKey}))
	g.Expect(completed).To(Equal([]string{bigKey}))
	g.Expect(aborted).To(BeEmpty())
	g.Expect(f.uploaded.Load()).To(Equal(size))
	// part sizes: 5 MiB parts, with the short one last
	g.Expect(f.uploads).To(HaveLen(1))
	for _, parts := range f.uploads {
		g.Expect(parts).To(HaveLen(3))
		g.Expect(parts[3]).To(Equal(2*mib + 17))
	}
}

func TestPutStreamExactMultipleOfPartSize(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	size := 10 * mib
	g.Expect(store.PutStream(context.Background(), "k/x.zip", &patternReader{left: size}, size, nil)).To(Succeed())
	for _, parts := range f.uploads {
		g.Expect(parts).To(HaveLen(2))
	}
	completed, _, _, _ := f.snapshot()
	g.Expect(completed).To(HaveLen(1))
}

func TestPutStreamFailedVerifyAbortsAndNeverCompletes(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	bad := errors.New("size mismatch")
	size := 11 * mib
	err := store.PutStream(context.Background(), bigKey, &patternReader{left: size}, size, func() error { return bad })
	g.Expect(err).To(MatchError(bad))
	completed, aborted, _, objs := f.snapshot()
	g.Expect(completed).To(BeEmpty())
	g.Expect(aborted).To(Equal([]string{bigKey}))
	g.Expect(objs).To(BeEmpty())
}

func TestPutStreamReaderErrorAbortsAndNeverCompletes(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	boom := errors.New("connection reset by archive source")
	r := &patternReader{left: 30 * mib, failAt: 7 * mib, err: boom}
	verified := false
	err := store.PutStream(context.Background(), bigKey, r, 30*mib, func() error { verified = true; return nil })
	g.Expect(err).To(MatchError(boom))
	g.Expect(verified).To(BeFalse())
	completed, aborted, _, _ := f.snapshot()
	g.Expect(completed).To(BeEmpty())
	g.Expect(aborted).To(Equal([]string{bigKey}))
}

func TestPutStreamCancelledContextStillAbortsOnS3(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	ctx, cancel := context.WithCancel(context.Background())
	r := &patternReader{left: 30 * mib}
	r.onRead = func(c int64) {
		if c >= 7*mib {
			cancel() // SIGTERM arrives mid stream
		}
	}
	err := store.PutStream(ctx, bigKey, r, 30*mib, func() error { return nil })
	g.Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "got %v", err)
	completed, aborted, _, _ := f.snapshot()
	g.Expect(completed).To(BeEmpty())
	g.Expect(aborted).To(Equal([]string{bigKey}))
}

func TestPutStreamCancelledBeforeVerifyDoesNotComplete(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	ctx, cancel := context.WithCancel(context.Background())
	verified := false
	r := &patternReader{left: 12 * mib}
	r.onRead = func(c int64) {
		if c >= 12*mib {
			cancel() // the last byte was read, then the signal arrives
		}
	}
	err := store.PutStream(ctx, "k/x.zip", r, 12*mib, func() error { verified = true; return nil })
	g.Expect(err).To(HaveOccurred())
	g.Expect(verified).To(BeFalse())
	completed, aborted, _, _ := f.snapshot()
	g.Expect(completed).To(BeEmpty())
	g.Expect(aborted).To(Equal([]string{"k/x.zip"}))
}

func TestPutStreamFailedAbortIsMentionedBesideTheOriginalError(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		f.serve(w, r)
	}))
	t.Cleanup(srv.Close)
	store := newStore(t, srv.URL, 5*mib)
	bad := errors.New("sha mismatch")
	err := store.PutStream(context.Background(), bigKey, &patternReader{left: 11 * mib}, 11*mib, func() error { return bad })
	g.Expect(err).To(MatchError(bad))
	g.Expect(err.Error()).To(ContainSubstring("sha mismatch"))
	g.Expect(err.Error()).To(ContainSubstring("abort"))
}

func TestPutStreamMoreThanAnnouncedStillUploadsOrFailsCleanly(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	// announced 6 MiB, really 11 MiB: part size is fixed at 5 MiB so it still fits
	err := store.PutStream(context.Background(), "k/x.zip", &patternReader{left: 11 * mib}, 6*mib, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.uploaded.Load()).To(Equal(11 * mib))
}

func TestPutStreamMemoryIsBoundedByThePartSize(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 0)
	const size = 300 * 1000 * 1000
	var peak atomic.Int64
	r := &patternReader{left: size}
	r.onRead = func(consumed int64) {
		// bytes read from the source but not yet received by the store
		if buffered := consumed - f.uploaded.Load(); buffered > peak.Load() {
			peak.Store(buffered)
		}
	}
	err := store.PutStream(context.Background(), "k/300mb.zip", r, size, func() error { return nil })
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.uploaded.Load()).To(Equal(int64(size)))
	g.Expect(peak.Load()).To(BeNumerically("<=", defaultPartSize))
	g.Expect(peak.Load()).To(BeNumerically(">", int64(0)))
	// unknown size: bounded by the larger unknown-size part
	f2 := newFakeS3()
	store2 := newStore(t, f2.start(t).URL, 0)
	var peak2 atomic.Int64
	r2 := &patternReader{left: size}
	r2.onRead = func(consumed int64) {
		if b := consumed - f2.uploaded.Load(); b > peak2.Load() {
			peak2.Store(b)
		}
	}
	g.Expect(store2.PutStream(context.Background(), "k/u.zip", r2, -1, nil)).To(Succeed())
	g.Expect(peak2.Load()).To(BeNumerically("<=", unknownSizePartSize))
}

func TestStrictStoreWithoutChecksumTrailersAcceptsEveryOperation(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 5*mib)
	ctx := context.Background()
	g.Expect(store.PutJSON(ctx, "k/a.json", map[string]int{"n": 1})).To(Succeed())
	g.Expect(store.PutStream(ctx, "k/s.zip", strings.NewReader("abc"), 3, nil)).To(Succeed())
	g.Expect(store.PutStream(ctx, "k/m.zip", &patternReader{left: 11 * mib}, 11*mib, nil)).To(Succeed())
	var out map[string]int
	g.Expect(store.GetJSON(ctx, "k/a.json", &out)).To(Succeed())
	_, err := store.Stat(ctx, "k/s.zip")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(f.strictBad).To(BeEmpty())
}

func TestJSONStatAndNotFound(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	store := newStore(t, f.start(t).URL, 0)
	ctx := context.Background()
	type doc struct {
		Name string `json:"name"`
		Size int64  `json:"size"`
	}
	g.Expect(store.PutJSON(ctx, "k/d.json", doc{ordersDB, 42})).To(Succeed())
	var got doc
	g.Expect(store.GetJSON(ctx, "k/d.json", &got)).To(Succeed())
	g.Expect(got).To(Equal(doc{ordersDB, 42}))
	size, err := store.Stat(ctx, "k/d.json")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(size).To(BeNumerically(">", 0))

	err = store.GetJSON(ctx, "k/missing.json", &got)
	g.Expect(errors.Is(err, ErrNotFound)).To(BeTrue(), "got %v", err)
	_, err = store.Stat(ctx, "k/missing.zip")
	g.Expect(errors.Is(err, ErrNotFound)).To(BeTrue(), "got %v", err)
}

// What is in the bucket is not trusted: a document of any size must not fill the memory of the worker.
func TestGetJSONRefusesALargeObject(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	ctx := context.Background()
	for name, store := range map[string]Store{"s3": newStore(t, f.start(t).URL, 0), "fake": NewFake()} {
		var got string
		g.Expect(store.PutJSON(ctx, "k/fits.json", strings.Repeat("x", MaxJSON-2))).To(Succeed())
		g.Expect(store.GetJSON(ctx, "k/fits.json", &got)).To(Succeed(), name)
		g.Expect(store.PutJSON(ctx, "k/large.json", strings.Repeat("x", MaxJSON-1))).To(Succeed())
		g.Expect(store.GetJSON(ctx, "k/large.json", &got)).To(MatchError(ContainSubstring("larger than")), name)
	}
}

func TestSpecialDatabaseNamesSurviveKeyListAndPresign(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	f.pageMax = 3 // force pagination
	srv := f.start(t)
	store := newStore(t, srv.URL, 0)
	ctx := context.Background()
	names := []string{ordersDB, "my db", "a+b", "100%", "naïve-日本", "a/b", "run", "..", "x%2Fy"}
	for _, n := range names {
		g.Expect(store.PutStream(ctx, Key("p", "ns", "c", "r-12345678", n, ".zip"), strings.NewReader("zip:"+n), -1, nil)).To(Succeed(), n)
		g.Expect(store.PutJSON(ctx, Key("p", "ns", "c", "r-12345678", n, ".json"), map[string]string{"db": n})).To(Succeed(), n)
	}
	g.Expect(store.PutJSON(ctx, RunPrefix("p", "ns", "c", "r-12345678")+"run.json", map[string]string{"k": "v"})).To(Succeed())

	keys, err := store.List(ctx, RunPrefix("p", "ns", "c", "r-12345678"))
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(keys).To(HaveLen(2*len(names) + 1))
	var found []string
	for _, k := range keys {
		if db, ext, ok := DatabaseFromKey(k); ok && ext == ".zip" {
			found = append(found, db)
		}
	}
	g.Expect(found).To(ConsistOf(names))

	for _, n := range names {
		raw, err := store.PresignGet(ctx, Key("p", "ns", "c", "r-12345678", n, ".zip"), 10*time.Minute)
		g.Expect(err).NotTo(HaveOccurred())
		resp, err := http.Get(raw)
		g.Expect(err).NotTo(HaveOccurred())
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		g.Expect(resp.StatusCode).To(Equal(http.StatusOK), n)
		g.Expect(string(body)).To(Equal("zip:" + n))
	}
}

func TestErrorsCarryNoCredentialAndNoQuery(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	f.failStatus = http.StatusForbidden
	store := newStore(t, f.start(t).URL, 0)
	ctx := context.Background()
	all := make([]error, 0, 5)
	all = append(all, store.PutJSON(ctx, "k/a.json", 1), store.PutStream(ctx, "k/a.zip", strings.NewReader("x"), 1, nil))
	_, err := store.List(ctx, "k/")
	all = append(all, err)
	_, err = store.Stat(ctx, "k/a")
	all = append(all, err)
	all = append(all, store.GetJSON(ctx, "k/a", new(int)))
	for _, e := range all {
		g.Expect(e).To(HaveOccurred())
		g.Expect(e.Error()).NotTo(ContainSubstring(testSecret))
		g.Expect(e.Error()).NotTo(ContainSubstring("tok-xyz"))
		g.Expect(e.Error()).NotTo(ContainSubstring("X-Amz-Signature"))
		g.Expect(errors.Is(e, ErrNotFound)).To(BeFalse())
	}

	// a connection error prints the URL with its query: that query must be gone
	srv := httptest.NewServer(http.NotFoundHandler())
	deadURL := srv.URL
	srv.Close()
	dead := newStore(t, deadURL, 0)
	_, err = dead.List(ctx, "secret-looking-prefix/")
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).NotTo(ContainSubstring("secret-looking-prefix"))
}

func TestScrubText(t *testing.T) {
	g := NewWithT(t)
	in := `Get "https://b.s3.amazonaws.com/k?X-Amz-Signature=abc&X-Amz-Credential=AKID%2F2026": dial tcp: refused, key hunter2`
	out := scrubText(in, []string{"hunter2"})
	g.Expect(out).NotTo(ContainSubstring("X-Amz"))
	g.Expect(out).NotTo(ContainSubstring("AKID"))
	g.Expect(out).NotTo(ContainSubstring("hunter2"))
	g.Expect(out).To(ContainSubstring("https://b.s3.amazonaws.com/k?<redacted>"))
	g.Expect(out).To(ContainSubstring("dial tcp"))
}

func TestNewS3Validation(t *testing.T) {
	g := NewWithT(t)
	_, err := NewS3(context.Background(), Config{})
	g.Expect(err).To(HaveOccurred())
	_, err = NewS3(context.Background(), Config{Bucket: "b", CredentialsDir: t.TempDir()})
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("accessKeyId"))
}

func TestNewS3DefaultChainNeedsNoCredentialsDir(t *testing.T) {
	g := NewWithT(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDENV")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
	f := newFakeS3()
	store, err := NewS3(context.Background(), Config{Bucket: testBucket, Region: defaultRegion, Endpoint: f.start(t).URL, ForcePathStyle: true})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(store.PutJSON(context.Background(), "k/a.json", 1)).To(Succeed())
}

func TestRegionDefaultsWithAnEndpointOnly(t *testing.T) {
	for _, tc := range []struct {
		name, region, env string
		endpoint          bool
		want              string
	}{
		{name: "endpoint without a region", endpoint: true, want: "us-east-1"},
		{name: "endpoint and a region", endpoint: true, region: "eu-west-1", want: "eu-west-1"},
		{name: "endpoint and a region in the environment", endpoint: true, env: envRegion, want: envRegion},
		{name: "AWS and a region in the environment", env: envRegion, want: envRegion},
		{name: "AWS without a region"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			t.Setenv("AWS_REGION", tc.env)
			t.Setenv("AWS_DEFAULT_REGION", "")
			t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
			t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
			t.Setenv("AWS_ACCESS_KEY_ID", "AKIDENV")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
			cfg := Config{Bucket: testBucket, Region: tc.region, ForcePathStyle: true}
			if tc.endpoint {
				cfg.Endpoint = newFakeS3().start(t).URL
			}
			store, err := NewS3(context.Background(), cfg)
			g.Expect(err).NotTo(HaveOccurred())
			signed, err := store.PresignGet(context.Background(), "k/a.zip", time.Minute)
			if tc.want == "" {
				g.Expect(err).To(MatchError(ContainSubstring("region")), "on AWS a guess would reach the wrong region")
				return
			}
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(signed).To(ContainSubstring("%2F" + tc.want + "%2Fs3%2Faws4_request"))
			if tc.endpoint {
				g.Expect(store.PutJSON(context.Background(), "k/a.json", 1)).To(Succeed())
			}
		})
	}
}

func TestFakeFollowsTheSameRules(t *testing.T) {
	g := NewWithT(t)
	f := NewFake()
	ctx := context.Background()
	bad := errors.New("sha mismatch")
	g.Expect(f.PutStream(ctx, "a.zip", strings.NewReader("x"), 1, func() error { return bad })).To(MatchError(bad))
	g.Expect(f.Objects()).To(BeEmpty())
	g.Expect(f.Aborted()).To(Equal([]string{"a.zip"}))

	g.Expect(f.PutStream(ctx, "a.zip", strings.NewReader("xy"), 2, func() error { return nil })).To(Succeed())
	g.Expect(f.Objects()).To(HaveKeyWithValue("a.zip", []byte("xy")))
	size, err := f.Stat(ctx, "a.zip")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(size).To(Equal(int64(2)))

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	g.Expect(f.PutStream(cctx, "b.zip", strings.NewReader("z"), 1, nil)).To(HaveOccurred())
	g.Expect(f.Objects()).NotTo(HaveKey("b.zip"))
	g.Expect(f.Aborted()).To(Equal([]string{"a.zip", "b.zip"}))

	boom := errors.New("boom")
	g.Expect(f.PutStream(ctx, "c.zip", &patternReader{left: 10, failAt: 3, err: boom}, 10, nil)).To(MatchError(boom))
	g.Expect(f.Objects()).NotTo(HaveKey("c.zip"))

	g.Expect(f.PutJSON(ctx, "r/run.json", map[string]int{"n": 1})).To(Succeed())
	g.Expect(f.PutJSON(ctx, "r/x.json", 2)).To(Succeed())
	keys, err := f.List(ctx, "r/")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(keys).To(Equal([]string{"r/run.json", "r/x.json"}))
	var m map[string]int
	g.Expect(f.GetJSON(ctx, "r/run.json", &m)).To(Succeed())
	g.Expect(m["n"]).To(Equal(1))
	g.Expect(errors.Is(f.GetJSON(ctx, "nope", &m), ErrNotFound)).To(BeTrue())
	_, err = f.Stat(ctx, "nope")
	g.Expect(errors.Is(err, ErrNotFound)).To(BeTrue())
	u, err := f.PresignGet(ctx, "r/x.json", time.Minute)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(u).To(ContainSubstring("r/x.json"))
}

func TestFakeInjectsAnErrorPerMethod(t *testing.T) {
	g := NewWithT(t)
	f := NewFake()
	ctx := context.Background()
	boom := errors.New("injected")
	calls := map[string]func() error{
		MethodPutStream:  func() error { return f.PutStream(ctx, "k", strings.NewReader("x"), 1, nil) },
		MethodPutJSON:    func() error { return f.PutJSON(ctx, "k", 1) },
		MethodGetJSON:    func() error { return f.GetJSON(ctx, "k", new(int)) },
		MethodStat:       func() error { _, err := f.Stat(ctx, "k"); return err },
		MethodList:       func() error { _, err := f.List(ctx, "k"); return err },
		MethodPresignGet: func() error { _, err := f.PresignGet(ctx, "k", time.Second); return err },
	}
	for method, call := range calls {
		f.Fail(method, boom)
		g.Expect(call()).To(MatchError(boom), method)
		for other, otherCall := range calls {
			if other != method {
				g.Expect(errors.Is(otherCall(), boom)).To(BeFalse(), "%s leaked into %s", method, other)
			}
		}
		f.Fail(method, nil)
	}
	g.Expect(f.PutStream(ctx, "k", strings.NewReader("x"), 1, nil)).To(Succeed())
}

func TestPutStreamSourceReturningUnexpectedEOFIsAnErrorNotTheEndOfTheStream(t *testing.T) {
	// net/http returns io.ErrUnexpectedEOF when a body ends before its
	// Content-Length: a pod dying mid download must not look like a short archive.
	for name, failAt := range map[string]int64{"first part": 3 * mib, "later part": 7 * mib} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			f := newFakeS3()
			store := newStore(t, f.start(t).URL, 5*mib)
			verified := false
			r := &patternReader{left: 30 * mib, failAt: failAt, err: io.ErrUnexpectedEOF}
			err := store.PutStream(context.Background(), bigKey, r, 30*mib, func() error { verified = true; return nil })
			g.Expect(errors.Is(err, io.ErrUnexpectedEOF)).To(BeTrue(), "got %v", err)
			g.Expect(verified).To(BeFalse())
			completed, aborted, created, objs := f.snapshot()
			g.Expect(completed).To(BeEmpty())
			g.Expect(objs).To(BeEmpty())
			if failAt > 5*mib {
				g.Expect(created).To(Equal([]string{bigKey}))
				g.Expect(aborted).To(Equal([]string{bigKey}))
			}
		})
	}
}

func TestPutStreamMultipartContentIsByteForByte(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	f.keep = true
	store := newStore(t, f.start(t).URL, 5*mib)
	want := make([]byte, 11*mib+3)
	for i := range want {
		want[i] = byte(i*31 + i>>10)
	}
	g.Expect(store.PutStream(context.Background(), "k/c.zip", bytes.NewReader(want), int64(len(want)), nil)).To(Succeed())
	_, _, _, objs := f.snapshot()
	g.Expect(bytes.Equal(objs["k/c.zip"], want)).To(BeTrue())
}

func TestPutStreamAgainstAStalledEndpointEndsAtTheDeadlineAndAborts(t *testing.T) {
	g := NewWithT(t)
	f := newFakeS3()
	var stall atomic.Bool
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if stall.Load() && r.Method == http.MethodPut {
			select { // accepts the connection, reads the request, never answers
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		f.serve(w, r)
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	store := newStore(t, srv.URL, 5*mib)
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	r := &patternReader{left: 20 * mib}
	r.onRead = func(c int64) {
		if c > 5*mib {
			stall.Store(true)
		}
	}
	start := time.Now()
	err := store.PutStream(ctx, bigKey, r, 20*mib, func() error { return nil })
	g.Expect(errors.Is(err, context.DeadlineExceeded)).To(BeTrue(), "got %v", err)
	g.Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second))
	completed, aborted, _, _ := f.snapshot()
	g.Expect(completed).To(BeEmpty())
	g.Expect(aborted).To(Equal([]string{bigKey}))
}

func TestMultipartErrorKeepsItsRealCauseWhenTheUploadIsGone(t *testing.T) {
	g := NewWithT(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
			_, _ = fmt.Fprint(w, `<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, `<Error><Code>NoSuchUpload</Code><Message>gone</Message></Error>`)
	}))
	t.Cleanup(srv.Close)
	store := newStore(t, srv.URL, 5*mib)
	err := store.PutStream(context.Background(), bigKey, &patternReader{left: 11 * mib}, 11*mib, nil)
	g.Expect(err).To(HaveOccurred())
	g.Expect(errors.Is(err, ErrNotFound)).To(BeFalse())
	g.Expect(err.Error()).To(ContainSubstring("NoSuchUpload"))
}

func TestDatabaseFromKeyRejectsNonCanonicalEscapes(t *testing.T) {
	g := NewWithT(t)
	for _, k := range []string{"p/r/%6Frders.zip", "p/r/a%2Eb.zip", "p/r/ab%2fc.zip"} {
		_, _, ok := DatabaseFromKey(k)
		g.Expect(ok).To(BeFalse(), k)
	}
}

func TestFakeChecksTheContextAfterVerify(t *testing.T) {
	g := NewWithT(t)
	f := NewFake()
	ctx, cancel := context.WithCancel(context.Background())
	err := f.PutStream(ctx, aZip, strings.NewReader("x"), 1, func() error { cancel(); return nil })
	g.Expect(errors.Is(err, context.Canceled)).To(BeTrue())
	g.Expect(f.Objects()).To(BeEmpty())
	g.Expect(f.Aborted()).To(Equal([]string{aZip}))
}

func TestFakeSourceUnexpectedEOFIsAnError(t *testing.T) {
	g := NewWithT(t)
	f := NewFake()
	err := f.PutStream(context.Background(), aZip, &patternReader{left: 10, failAt: 3, err: io.ErrUnexpectedEOF}, 10, func() error { return nil })
	g.Expect(errors.Is(err, io.ErrUnexpectedEOF)).To(BeTrue())
	g.Expect(f.Objects()).To(BeEmpty())
}
