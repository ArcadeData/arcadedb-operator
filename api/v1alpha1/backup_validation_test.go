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

package v1alpha1

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	bucketKey           = "bucket"
	clusterRefKey       = "clusterRef"
	serviceAccountKey   = "serviceAccountName"
	nameKey             = "name"
	destinationKey      = "destination"
	targetNameKey       = "targetName"
	preUpgradeBackupKey = "preUpgradeBackup"
)

func validDestination() map[string]any {
	return map[string]any{bucketKey: "backups", "credentialsSecretRef": "s3-creds"}
}

func newObject(kind string, spec map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "arcadedb.com", Version: "v1alpha1", Kind: kind})
	u.SetNamespace("default")
	u.SetGenerateName("validation-")
	return u
}

func newBackup(mutate func(spec map[string]any)) *unstructured.Unstructured {
	spec := map[string]any{clusterRefKey: "db", destinationKey: validDestination()}
	if mutate != nil {
		mutate(spec)
	}
	return newObject("ArcadeDBBackup", spec)
}

func newRestore(mutate func(spec map[string]any)) *unstructured.Unstructured {
	spec := map[string]any{clusterRefKey: "db", "source": map[string]any{"backupRef": "nightly"}}
	if mutate != nil {
		mutate(spec)
	}
	return newObject("ArcadeDBRestore", spec)
}

func mustBeInvalid(t *testing.T, u *unstructured.Unstructured, want string) {
	t.Helper()
	err := k8sClient.Create(context.Background(), u)
	if err == nil || !errors.IsInvalid(err) {
		t.Fatalf("expected an invalid error, got %v", err)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error %q does not say %q", err, want)
	}
}

func mustCreate(t *testing.T, u *unstructured.Unstructured) {
	t.Helper()
	if err := k8sClient.Create(context.Background(), u); err != nil {
		t.Fatalf("create must be accepted: %v", err)
	}
}

func TestBackupDefaultsTimeoutTo12h(t *testing.T) {
	u := newBackup(nil)
	mustCreate(t, u)
	got, _, _ := unstructured.NestedString(u.Object, "spec", "timeout")
	if got != "12h0m0s" && got != "12h" {
		t.Fatalf("timeout = %q, want 12h", got)
	}
}

func TestBackupSpecIsImmutable(t *testing.T) {
	u := newBackup(nil)
	mustCreate(t, u)
	if err := unstructured.SetNestedStringSlice(u.Object, []string{"orders"}, "spec", "databases"); err != nil {
		t.Fatal(err)
	}
	err := k8sClient.Update(context.Background(), u)
	if err == nil || !strings.Contains(err.Error(), "the spec of a backup is immutable") {
		t.Fatalf("expected the immutability message, got %v", err)
	}
}

func TestRestoreSpecIsImmutable(t *testing.T) {
	u := newRestore(nil)
	mustCreate(t, u)
	if err := unstructured.SetNestedField(u.Object, "other", "spec", "clusterRef"); err != nil {
		t.Fatal(err)
	}
	err := k8sClient.Update(context.Background(), u)
	if err == nil || !strings.Contains(err.Error(), "the spec of a restore is immutable") {
		t.Fatalf("expected the immutability message, got %v", err)
	}
}

func TestDestinationNeedsExactlyOneCredentialSource(t *testing.T) {
	const want = "set exactly one of credentialsSecretRef and serviceAccountName"
	t.Run("none", func(t *testing.T) {
		mustBeInvalid(t, newBackup(func(s map[string]any) { s[destinationKey] = map[string]any{bucketKey: "b"} }), want)
	})
	t.Run("both", func(t *testing.T) {
		mustBeInvalid(t, newBackup(func(s map[string]any) {
			s[destinationKey] = map[string]any{bucketKey: "b", "credentialsSecretRef": "c", serviceAccountKey: "sa"}
		}), want)
	})
	t.Run("service account only", func(t *testing.T) {
		mustCreate(t, newBackup(func(s map[string]any) {
			s[destinationKey] = map[string]any{bucketKey: "b", serviceAccountKey: "sa"}
		}))
	})
}

func TestRestoreSourceNeedsExactlyOneOfBackupRefAndS3(t *testing.T) {
	const want = "set exactly one of backupRef and s3"
	s3 := map[string]any{bucketKey: "b", serviceAccountKey: "sa", "path": "p/default/db/nightly-1a2b3c4d"}
	t.Run("none", func(t *testing.T) {
		mustBeInvalid(t, newRestore(func(s map[string]any) { s["source"] = map[string]any{} }), want)
	})
	t.Run("both", func(t *testing.T) {
		mustBeInvalid(t, newRestore(func(s map[string]any) {
			s["source"] = map[string]any{"backupRef": "nightly", "s3": s3}
		}), want)
	})
	t.Run("s3", func(t *testing.T) {
		mustCreate(t, newRestore(func(s map[string]any) { s["source"] = map[string]any{"s3": s3} }))
	})
	t.Run("s3 without credentials", func(t *testing.T) {
		mustBeInvalid(t, newRestore(func(s map[string]any) {
			s["source"] = map[string]any{"s3": map[string]any{bucketKey: "b", "path": "p"}}
		}), "set exactly one of credentialsSecretRef and serviceAccountName")
	})
}

func TestRestoreRejectsDuplicateTargets(t *testing.T) {
	const want = "two databases restore to the same target name"
	t.Run("same target", func(t *testing.T) {
		mustBeInvalid(t, newRestore(func(s map[string]any) {
			s["databases"] = []any{
				map[string]any{nameKey: "a", targetNameKey: "x"},
				map[string]any{nameKey: "b", targetNameKey: "x"},
			}
		}), want)
	})
	t.Run("default target collides with an explicit one", func(t *testing.T) {
		mustBeInvalid(t, newRestore(func(s map[string]any) {
			s["databases"] = []any{
				map[string]any{nameKey: "a"},
				map[string]any{nameKey: "b", targetNameKey: "a"},
			}
		}), want)
	})
	t.Run("same source twice under different targets", func(t *testing.T) {
		mustCreate(t, newRestore(func(s map[string]any) {
			s["databases"] = []any{
				map[string]any{nameKey: "a", targetNameKey: "a1"},
				map[string]any{nameKey: "a", targetNameKey: "a2"},
			}
		}))
	})
}

func TestScheduleDefaultsHistoryLimits(t *testing.T) {
	u := newObject("ArcadeDBBackupSchedule", map[string]any{
		"schedule": "0 2 * * *",
		"template": map[string]any{clusterRefKey: "db", destinationKey: validDestination()},
	})
	mustCreate(t, u)
	for _, f := range []string{"successfulHistoryLimit", "failedHistoryLimit"} {
		got, _, _ := unstructured.NestedInt64(u.Object, "spec", f)
		if got != 3 {
			t.Fatalf("%s = %d, want 3", f, got)
		}
	}
}

func TestScheduleTemplateDestinationIsValidated(t *testing.T) {
	mustBeInvalid(t, newObject("ArcadeDBBackupSchedule", map[string]any{
		"schedule": "0 2 * * *",
		"template": map[string]any{clusterRefKey: "db", destinationKey: map[string]any{bucketKey: "b"}},
	}), "set exactly one of credentialsSecretRef and serviceAccountName")
}

func TestPreUpgradeBackupNeedsSpecBackup(t *testing.T) {
	const want = "upgradePolicy.preUpgradeBackup needs spec.backup"
	t.Run("rejected without spec.backup", func(t *testing.T) {
		mustBeInvalid(t, newCluster(func(spec map[string]any) {
			spec["upgradePolicy"] = map[string]any{preUpgradeBackupKey: true}
		}), want)
	})
	t.Run("accepted with spec.backup", func(t *testing.T) {
		mustCreate(t, newCluster(func(spec map[string]any) {
			spec["upgradePolicy"] = map[string]any{preUpgradeBackupKey: true}
			spec["backup"] = map[string]any{destinationKey: validDestination()}
		}))
	})
	t.Run("false needs nothing", func(t *testing.T) {
		mustCreate(t, newCluster(func(spec map[string]any) {
			spec["upgradePolicy"] = map[string]any{preUpgradeBackupKey: false}
		}))
	})
}
