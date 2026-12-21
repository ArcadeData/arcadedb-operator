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
	"errors"
	"testing"
)

func TestRestoreSupported(t *testing.T) {
	for _, v := range []string{MinRestoreVersion, "26.12.1-SNAPSHOT", "26.12.2", MinBackupVersion} {
		if err := RestoreSupported(v); err != nil {
			t.Errorf("%q: %v", v, err)
		}
	}
	for _, v := range []string{"26.11.1", "26.12.0", "25.12.1"} {
		if err := RestoreSupported(v); !errors.Is(err, ErrUnsupported) {
			t.Errorf("%q: want ErrUnsupported, got %v", v, err)
		}
	}
	if err := RestoreSupported("main"); err == nil || errors.Is(err, ErrUnsupported) {
		t.Errorf("an unreadable version: %v", err)
	}
}

func TestBackupSupported(t *testing.T) {
	for _, v := range []string{
		MinBackupVersion, "27.1.1-SNAPSHOT", "27.1.1-SNAPSHOT (build 2917c06/1797699982009/main)", "27.1.2", "27.2.0", "28.1.1", "27.10.1",
	} {
		if err := BackupSupported(v); err != nil {
			t.Errorf("%q: %v", v, err)
		}
	}
	for _, v := range []string{"26.12.1", "26.12.1-SNAPSHOT (build x/1/main)", "27.1.0", "9.9.9"} {
		if err := BackupSupported(v); !errors.Is(err, ErrUnsupported) {
			t.Errorf("%q: want ErrUnsupported, got %v", v, err)
		}
	}
	for _, v := range []string{"", "main", "v"} {
		if err := BackupSupported(v); err == nil || errors.Is(err, ErrUnsupported) {
			t.Errorf("%q: an unreadable version is refused without calling the server too old, got %v", v, err)
		}
	}
}

func TestReplicationTLSSupported(t *testing.T) {
	for _, v := range []string{MinReplicationTLSVersion, MinReplicationTLSVersion + "-SNAPSHOT", "27.1.2", "28.1.1"} {
		if err := ReplicationTLSSupported(v); err != nil {
			t.Errorf("%q: %v", v, err)
		}
	}
	for _, v := range []string{"26.12.1", "26.12.2", "26.12.1-SNAPSHOT"} {
		err := ReplicationTLSSupported(v)
		if !errors.Is(err, ErrUnsupported) {
			t.Errorf("%q: want ErrUnsupported, got %v", v, err)
		}
	}
	for _, v := range []string{"", "latest", "sha256:0123", "custom"} {
		if err := ReplicationTLSSupported(v); err == nil || errors.Is(err, ErrUnsupported) {
			t.Errorf("%q: an unreadable version is not called too old, got %v", v, err)
		}
	}
}
