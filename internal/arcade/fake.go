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
	"fmt"
	"sync"
	"time"
)

// Fake is a scriptable in-memory ArcadeClient for tests. It is safe for
// concurrent use; set Members, Errors and OnCall before sharing it, or hold
// the embedded lock while changing them.
type Fake struct {
	sync.Mutex
	// Members answers Status per endpoint.
	Members map[string]*Member
	// Errors, when it has an entry for an endpoint, makes every call to that endpoint fail.
	Errors map[string]error
	// Calls records "transfer:<endpoint>-><peer>" and "remove:<endpoint>:<peer>" in order.
	Calls []string
	// OnCall, when set, runs after a call is recorded, outside the lock, so a test can move the leader mid-sequence.
	OnCall func(call string)
}

var _ ArcadeClient = (*Fake)(nil)

// NewFake returns an empty Fake.
func NewFake() *Fake {
	return &Fake{Members: map[string]*Member{}, Errors: map[string]error{}}
}

// CallsSnapshot returns a copy of Calls.
func (f *Fake) CallsSnapshot() []string {
	f.Lock()
	defer f.Unlock()
	return append([]string(nil), f.Calls...)
}

func (f *Fake) record(call string) {
	f.Lock()
	f.Calls = append(f.Calls, call)
	hook := f.OnCall
	f.Unlock()
	if hook != nil {
		hook(call)
	}
}

func (f *Fake) Status(_ context.Context, endpoint string) (*Member, error) {
	f.Lock()
	defer f.Unlock()
	if err := f.Errors[endpoint]; err != nil {
		return nil, err
	}
	m, ok := f.Members[endpoint]
	if !ok {
		return nil, fmt.Errorf("fake %s: %w", endpoint, ErrNotFound)
	}
	cp := *m
	cp.Capabilities = append([]string(nil), m.Capabilities...)
	cp.Peers = make([]Peer, len(m.Peers))
	for i, p := range m.Peers {
		p.Capabilities = append([]string(nil), p.Capabilities...)
		cp.Peers[i] = p
	}
	return &cp, nil
}

func (f *Fake) TransferLeadership(_ context.Context, endpoint, toPeerID string, _ time.Duration) error {
	f.Lock()
	err := f.Errors[endpoint]
	f.Unlock()
	f.record("transfer:" + endpoint + "->" + toPeerID)
	return err
}

func (f *Fake) RemovePeer(_ context.Context, endpoint, peerID string) error {
	f.Lock()
	err := f.Errors[endpoint]
	f.Unlock()
	f.record("remove:" + endpoint + ":" + peerID)
	return err
}
