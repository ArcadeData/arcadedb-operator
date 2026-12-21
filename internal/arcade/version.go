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
	"fmt"

	utilversion "k8s.io/apimachinery/pkg/util/version"
)

// MinBackupVersion is the first server version whose archives can be downloaded, and so backed up by the operator.
const MinBackupVersion = "27.1.1"

// MinRestoreVersion is the first server version the operator restores into.
const MinRestoreVersion = "26.12.1"

// MinReplicationTLSVersion is the first server version whose encrypted replication starts on every platform. On amd64,
// 26.12.1 hangs when Raft loads its TLS library (netty-tcnative 2.0.84), and elects no leader.
const MinReplicationTLSVersion = "27.1.1"

// ReplicationTLSSupported is BackupSupported for encrypted replication.
func ReplicationTLSSupported(version string) error {
	return supported(version, "encrypted replication", MinReplicationTLSVersion)
}

// RestoreSupported is BackupSupported for a restore.
func RestoreSupported(version string) error {
	return supported(version, "restore", MinRestoreVersion)
}

// BackupSupported returns nil when a server of the given version (as ServerVersion reports it) can be backed up, an
// error that wraps ErrUnsupported when it is too old, and another error when the version cannot be read. A snapshot
// counts as its release: 27.1.1-SNAPSHOT is supported.
//
// Ask before the first trigger: an older server writes an archive first and only then answers without the fields that
// say where it is.
func BackupSupported(version string) error {
	return supported(version, "backup", MinBackupVersion)
}

func supported(version, what, minimum string) error {
	v, err := utilversion.ParseGeneric(version)
	if err != nil {
		return fmt.Errorf("cannot read the server version %q", version)
	}
	if v.LessThan(utilversion.MustParseGeneric(minimum)) {
		return fmt.Errorf("%w: %s needs ArcadeDB %s or later, the server runs %s", ErrUnsupported, what, minimum, version)
	}
	return nil
}
