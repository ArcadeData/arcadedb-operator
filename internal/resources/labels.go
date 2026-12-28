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
	// HTTPSPort is the ArcadeDB HTTPS port.
	HTTPSPort int32 = 2490
	// RaftPort is the ArcadeDB Raft (rpc) port.
	RaftPort int32 = 2434

	instanceLabel = "app.kubernetes.io/instance"
	// serviceLabel tells the headless Service from the one for clients, which has the same labels otherwise.
	serviceLabel = "arcadedb.com/service"
)

// SelectorLabels are the stable labels a Service or StatefulSet selects pods by.
func SelectorLabels(c *v1alpha1.ArcadeDBCluster) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name": "arcadedb",
		instanceLabel:            c.Name,
	}
}

// Labels are the labels set on every owned object.
func Labels(c *v1alpha1.ArcadeDBCluster) map[string]string {
	l := SelectorLabels(c)
	l["app.kubernetes.io/managed-by"] = "arcadedb-operator"
	return l
}

// headlessLabels adds the label that only the headless Service has.
func headlessLabels(l map[string]string) map[string]string {
	l[serviceLabel] = "headless"
	return l
}

// HeadlessName is the name of the headless Service.
func HeadlessName(c *v1alpha1.ArcadeDBCluster) string { return c.Name + "-headless" }

// PodNames are the DNS names the pod with the given ordinal is reached by: the operator uses the first one, the members
// the second.
func PodNames(c *v1alpha1.ArcadeDBCluster, ordinal int32) []string {
	name := fmt.Sprintf("%s-%d.%s.%s.svc", c.Name, ordinal, HeadlessName(c), c.Namespace)
	return []string{name, name + ".cluster.local"}
}

// PodEndpoint is the HTTP or HTTPS base URL of the pod with the given ordinal.
func PodEndpoint(c *v1alpha1.ArcadeDBCluster, ordinal int32, https bool) string {
	scheme, port := "http", HTTPPort
	if https {
		scheme, port = "https", HTTPSPort
	}
	return fmt.Sprintf("%s://%s:%d", scheme, PodNames(c, ordinal)[0], port)
}
