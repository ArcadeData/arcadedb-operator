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

// Package resources renders the Kubernetes objects an ArcadeDBCluster owns.
// Every function is pure and deterministic; the reconciler applies the result
// and sets owner references.
package resources

import (
	"fmt"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	// RootPasswordKey is the key of the credentials Secret holding the root password.
	RootPasswordKey = "rootPassword"
	// HTTPPort is the ArcadeDB HTTP port.
	HTTPPort int32 = 2480
	// RaftPort is the ArcadeDB Raft (rpc) port.
	RaftPort int32 = 2434
)

// SelectorLabels are the stable labels a Service or StatefulSet selects pods by.
func SelectorLabels(c *v1alpha1.ArcadeDBCluster) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":     "arcadedb",
		"app.kubernetes.io/instance": c.Name,
	}
}

// Labels are the labels set on every owned object.
func Labels(c *v1alpha1.ArcadeDBCluster) map[string]string {
	l := SelectorLabels(c)
	l["app.kubernetes.io/managed-by"] = "arcadedb-operator"
	return l
}

// HeadlessName is the name of the headless Service.
func HeadlessName(c *v1alpha1.ArcadeDBCluster) string { return c.Name + "-headless" }

// PodEndpoint is the HTTP base URL of the pod with the given ordinal.
func PodEndpoint(c *v1alpha1.ArcadeDBCluster, ordinal int32) string {
	return fmt.Sprintf("http://%s-%d.%s.%s.svc:%d", c.Name, ordinal, HeadlessName(c), c.Namespace, HTTPPort)
}
