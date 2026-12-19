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
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Method names for Fake.Fail.
const (
	MethodPutStream  = "PutStream"
	MethodPutJSON    = "PutJSON"
	MethodGetJSON    = "GetJSON"
	MethodStat       = "Stat"
	MethodList       = "List"
	MethodPresignGet = "PresignGet"
)

// Fake is an in-memory Store for tests of the code that uses a Store. It
// follows the same rules as the S3 implementation: PutStream makes nothing
// visible unless verify passes, and records an upload that was aborted.
type Fake struct {
	mu      sync.Mutex
	objects map[string][]byte
	aborted []string
	failing map[string]error
}

var _ Store = (*Fake)(nil)

// NewFake returns an empty Fake.
func NewFake() *Fake {
	return &Fake{objects: map[string][]byte{}, failing: map[string]error{}}
}

// Fail makes every following call of method (one of the Method constants)
// return err, until Fail is called again with a nil err.
func (f *Fake) Fail(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.failing, method)
		return
	}
	f.failing[method] = err
}

// Objects returns a copy of every stored object by key.
func (f *Fake) Objects() map[string][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string][]byte, len(f.objects))
	for k, v := range f.objects {
		out[k] = append([]byte(nil), v...)
	}
	return out
}

// Aborted returns the keys of the uploads that were aborted, in order.
func (f *Fake) Aborted() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.aborted...)
}

func (f *Fake) injected(method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failing[method]
}

// PutStream implements Store.
func (f *Fake) PutStream(ctx context.Context, key string, r io.Reader, _ int64, verify func() error) error {
	if err := f.injected(MethodPutStream); err != nil {
		return err
	}
	data, err := io.ReadAll(&ctxReader{ctx: ctx, r: r})
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && verify != nil {
		err = verify()
	}
	if err == nil {
		err = ctx.Err() // S3 checks it again on Complete
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil {
		f.aborted = append(f.aborted, key)
		return err
	}
	f.objects[key] = data
	return nil
}

// PutJSON implements Store.
func (f *Fake) PutJSON(_ context.Context, key string, v any) error {
	if err := f.injected(MethodPutJSON); err != nil {
		return err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = b
	return nil
}

// GetJSON implements Store.
func (f *Fake) GetJSON(_ context.Context, key string, v any) error {
	if err := f.injected(MethodGetJSON); err != nil {
		return err
	}
	f.mu.Lock()
	b, ok := f.objects[key]
	f.mu.Unlock()
	if !ok {
		return fmt.Errorf("objectstore: get object: %w", ErrNotFound)
	}
	return readJSON(bytes.NewReader(b), v)
}

// Stat implements Store.
func (f *Fake) Stat(_ context.Context, key string) (int64, error) {
	if err := f.injected(MethodStat); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.objects[key]
	if !ok {
		return 0, fmt.Errorf("objectstore: head object: %w", ErrNotFound)
	}
	return int64(len(b)), nil
}

// List implements Store.
func (f *Fake) List(_ context.Context, prefix string) ([]string, error) {
	if err := f.injected(MethodList); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys, nil
}

// PresignGet implements Store. The URL is not fetchable; it only names the key.
func (f *Fake) PresignGet(_ context.Context, key string, ttl time.Duration) (string, error) {
	if err := f.injected(MethodPresignGet); err != nil {
		return "", err
	}
	return "https://fake.invalid/" + (&url.URL{Path: key}).EscapedPath() + "?ttl=" + ttl.String(), nil
}

// ctxReader fails reads once ctx is cancelled.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
