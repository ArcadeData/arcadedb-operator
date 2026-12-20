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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"
)

// FakeStep is one scripted answer of a backup call. What a call does with it: Effect runs first (outside the lock, so
// it may change the Fake, for example move the leader or create the restored database), then Progress goes to a
// Restore's callback, then Err, when set, is returned in place of the call's result. An Effect with an Err is a
// call that did its work and lost the answer. Archive, Archives, Databases, Version and Data are the results of
// TriggerBackup, ListArchives, ListDatabases, ServerVersion and OpenArchive.
type FakeStep struct {
	Err       error
	Effect    func()
	Progress  []string
	Archive   Archive
	Archives  []Archive
	Databases []string
	Version   string
	Data      []byte
}

// Fake is a scriptable in-memory Client for tests. It is safe for
// concurrent use; set Members, Errors and OnCall before sharing it, or hold
// the embedded lock while changing them.
type Fake struct {
	sync.Mutex
	// Members answers Status per endpoint.
	Members map[string]*Member
	// Errors, when it has an entry for an endpoint, makes every call to that endpoint fail.
	Errors map[string]error
	// Calls records, in order, "transfer:<endpoint>-><peer>", "remove:<endpoint>:<peer>", "version:<endpoint>",
	// "databases:<endpoint>", "list-archives:<endpoint>:<db>", "trigger:<endpoint>:<db>",
	// "open:<endpoint>:<db>:<file>", "delete:<endpoint>:<db>:<file>" and "restore:<endpoint>:<db>".
	Calls []string
	// Versions answers ServerVersion per endpoint; Databases answers ListDatabases per endpoint and is where a
	// default Restore adds its database; Archives answers ListArchives per database; Data is the content of
	// OpenArchive, keyed "<db>/<file>".
	Versions  map[string]string
	Databases map[string][]string
	Archives  map[string][]Archive
	Data      map[string][]byte
	// Operations answers RunningOperations, keyed "<endpoint>/<db>"; the call is recorded as "operations:<endpoint>:<db>".
	Operations map[string][]string
	// scripts holds the steps still to play, per key "<Method>" or "<Method>:<db>".
	scripts map[string][]FakeStep
	// OnCall, when set, runs after a call is recorded, outside the lock, so a test can move the leader mid-sequence.
	OnCall func(call string)
}

var _ Client = (*Fake)(nil)

// NewFake returns an empty Fake.
func NewFake() *Fake {
	return &Fake{Members: map[string]*Member{}, Errors: map[string]error{},
		Versions: map[string]string{}, Databases: map[string][]string{}, Archives: map[string][]Archive{}, Data: map[string][]byte{},
		Operations: map[string][]string{}, scripts: map[string][]FakeStep{}}
}

// Script queues steps for a method of BackupClient: key is "<Method>", for every database, or "<Method>:<db>", which
// is tried first. Each call takes the first queued step; with none left the call uses the fields of the Fake.
func (f *Fake) Script(key string, steps ...FakeStep) {
	f.Lock()
	defer f.Unlock()
	f.scripts[key] = append(f.scripts[key], steps...)
}

// begin records the call and takes its scripted step, if any.
func (f *Fake) begin(call, method, db string) (FakeStep, bool) {
	f.Lock()
	var step FakeStep
	var scripted bool
	for _, key := range []string{method + ":" + db, method} {
		if q := f.scripts[key]; len(q) > 0 {
			step, scripted = q[0], true
			f.scripts[key] = q[1:]
			break
		}
	}
	f.Unlock()
	f.record(call)
	if scripted && step.Effect != nil {
		step.Effect()
	}
	return step, scripted
}

// endpointError is the error set for the endpoint, if any.
func (f *Fake) endpointError(endpoint string) error {
	f.Lock()
	defer f.Unlock()
	return f.Errors[endpoint]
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

func (f *Fake) ServerVersion(_ context.Context, endpoint string) (string, error) {
	step, scripted := f.begin("version:"+endpoint, "ServerVersion", "")
	if err := f.endpointError(endpoint); err != nil {
		return "", err
	}
	if scripted {
		return step.Version, step.Err
	}
	f.Lock()
	defer f.Unlock()
	v, ok := f.Versions[endpoint]
	if !ok {
		return "", fmt.Errorf("fake %s: %w", endpoint, ErrNotFound)
	}
	return v, nil
}

func (f *Fake) ListDatabases(_ context.Context, endpoint string) ([]string, error) {
	step, scripted := f.begin("databases:"+endpoint, "ListDatabases", "")
	if err := f.endpointError(endpoint); err != nil {
		return nil, err
	}
	if scripted {
		return step.Databases, step.Err
	}
	f.Lock()
	defer f.Unlock()
	return slices.Clone(f.Databases[endpoint]), nil
}

func (f *Fake) RunningOperations(_ context.Context, endpoint, db string) ([]string, error) {
	f.record("operations:" + endpoint + ":" + db)
	if err := f.endpointError(endpoint); err != nil {
		return nil, err
	}
	f.Lock()
	defer f.Unlock()
	return slices.Clone(f.Operations[endpoint+"/"+db]), nil
}

func (f *Fake) ListArchives(_ context.Context, endpoint, db string) ([]Archive, error) {
	step, scripted := f.begin("list-archives:"+endpoint+":"+db, "ListArchives", db)
	if err := f.endpointError(endpoint); err != nil {
		return nil, err
	}
	if scripted {
		return step.Archives, step.Err
	}
	f.Lock()
	defer f.Unlock()
	return slices.Clone(f.Archives[db]), nil
}

// TriggerBackup without a scripted step writes an archive named after the database on the endpoint asked.
func (f *Fake) TriggerBackup(_ context.Context, endpoint, db string) (Archive, error) {
	step, scripted := f.begin("trigger:"+endpoint+":"+db, "TriggerBackup", db)
	if err := f.endpointError(endpoint); err != nil {
		return Archive{}, err
	}
	if scripted {
		return step.Archive, step.Err
	}
	f.Lock()
	defer f.Unlock()
	a := Archive{FileName: fmt.Sprintf("%s-backup-%d.zip", db, len(f.Archives[db])+1), Server: endpoint}
	f.Archives[db] = append(f.Archives[db], a)
	return a, nil
}

func (f *Fake) OpenArchive(_ context.Context, endpoint, db, file string) (io.ReadCloser, int64, error) {
	step, scripted := f.begin("open:"+endpoint+":"+db+":"+file, "OpenArchive", db)
	if err := f.endpointError(endpoint); err != nil {
		return nil, 0, err
	}
	if scripted {
		if step.Err != nil {
			return nil, 0, step.Err
		}
		return io.NopCloser(bytes.NewReader(step.Data)), int64(len(step.Data)), nil
	}
	f.Lock()
	defer f.Unlock()
	data, ok := f.Data[db+"/"+file]
	if !ok {
		return nil, 0, fmt.Errorf("fake %s/%s: %w", db, file, ErrNotFound)
	}
	return io.NopCloser(bytes.NewReader(data)), int64(len(data)), nil
}

// DeleteArchive without a scripted step forgets the archive; one that is not there is a success.
func (f *Fake) DeleteArchive(_ context.Context, endpoint, db, file string) error {
	step, scripted := f.begin("delete:"+endpoint+":"+db+":"+file, "DeleteArchive", db)
	if err := f.endpointError(endpoint); err != nil {
		return err
	}
	if scripted {
		return step.Err
	}
	f.Lock()
	defer f.Unlock()
	f.Archives[db] = slices.DeleteFunc(f.Archives[db], func(a Archive) bool { return a.FileName == file })
	delete(f.Data, db+"/"+file)
	return nil
}

// Restore without a scripted step adds db to the databases of the endpoint, and refuses a name that exists.
func (f *Fake) Restore(_ context.Context, endpoint, db, _ string, progress func(string)) error {
	step, scripted := f.begin("restore:"+endpoint+":"+db, "Restore", db)
	if err := f.endpointError(endpoint); err != nil {
		return err
	}
	if scripted {
		for _, line := range step.Progress {
			if progress != nil {
				progress(line)
			}
		}
		if step.Err != nil {
			return step.Err
		}
		f.Lock()
		defer f.Unlock()
		if !slices.Contains(f.Databases[endpoint], db) {
			f.Databases[endpoint] = append(f.Databases[endpoint], db)
		}
		return nil
	}
	f.Lock()
	defer f.Unlock()
	if slices.Contains(f.Databases[endpoint], db) {
		return errors.New("restore database " + db + ": Database '" + db + "' already exists")
	}
	f.Databases[endpoint] = append(f.Databases[endpoint], db)
	return nil
}
