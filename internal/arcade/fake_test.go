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
	"errors"
	"io"
	"slices"
	"testing"
)

func TestFakeBackupScriptsPerCallAndRecordsTheOrder(t *testing.T) {
	f := NewFake()
	f.Versions["a"] = "27.1.1"
	f.Databases["a"] = []string{"demo"}
	moved := false
	f.Script("TriggerBackup",
		FakeStep{Err: ErrInProgress},
		FakeStep{Archive: Archive{FileName: "demo-1.zip", Server: "node-0", Size: 3, SHA256: "ab"}, Effect: func() { moved = true }},
		FakeStep{Err: ErrConnectionLost},
	)
	f.Script("OpenArchive:demo", FakeStep{Data: []byte("abc")})
	ctx := context.Background()

	if v, err := f.ServerVersion(ctx, "a"); err != nil || v != "27.1.1" {
		t.Fatalf("version %q %v", v, err)
	}
	if _, err := f.TriggerBackup(ctx, "a", "demo"); !errors.Is(err, ErrInProgress) {
		t.Fatalf("first trigger: %v", err)
	}
	a, err := f.TriggerBackup(ctx, "a", "demo")
	if err != nil || a.Server != "node-0" || !moved {
		t.Fatalf("second trigger %+v %v moved=%v", a, err, moved)
	}
	if _, err := f.TriggerBackup(ctx, "a", "demo"); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("third trigger: %v", err)
	}
	rc, size, err := f.OpenArchive(ctx, "node-0", "demo", "demo-1.zip")
	if err != nil || size != 3 {
		t.Fatal(err)
	}
	if b, _ := io.ReadAll(rc); string(b) != "abc" {
		t.Errorf("data %q", b)
	}
	if err := f.DeleteArchive(ctx, "node-0", "demo", "demo-1.zip"); err != nil {
		t.Fatal(err)
	}
	trigger := "trigger:a:demo"
	want := []string{"version:a", trigger, trigger, trigger, "open:node-0:demo:demo-1.zip", "delete:node-0:demo:demo-1.zip"}
	if got := f.CallsSnapshot(); !slices.Equal(got, want) {
		t.Errorf("calls = %q", got)
	}
}

func TestFakeRestoreCreatesTheDatabaseAndReportsProgress(t *testing.T) {
	f := NewFake()
	f.Script("Restore", FakeStep{Err: ErrConnectionLost, Effect: func() { f.Lock(); f.Databases["a"] = append(f.Databases["a"], "r1"); f.Unlock() }})
	var lines []string
	if err := f.Restore(context.Background(), "a", "r1", "http://x/y.zip", func(s string) { lines = append(lines, s) }); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("err = %v", err)
	}
	// the work was done although the answer was lost
	if dbs, _ := f.ListDatabases(context.Background(), "a"); !slices.Contains(dbs, "r1") {
		t.Errorf("databases = %q", dbs)
	}
	f.Script("Restore", FakeStep{Progress: []string{"one", "two"}})
	if err := f.Restore(context.Background(), "a", "r2", "u", func(s string) { lines = append(lines, s) }); err != nil || !slices.Equal(lines, []string{"one", "two"}) {
		t.Fatalf("err %v lines %q", err, lines)
	}
	if dbs, _ := f.ListDatabases(context.Background(), "a"); !slices.Contains(dbs, "r2") {
		t.Errorf("databases = %q", dbs)
	}
}

func TestFakeEndpointErrorAppliesToTheBackupCalls(t *testing.T) {
	f := NewFake()
	f.Errors["down"] = ErrConnectionLost
	if _, err := f.ListDatabases(context.Background(), "down"); !errors.Is(err, ErrConnectionLost) {
		t.Fatal(err)
	}
}
