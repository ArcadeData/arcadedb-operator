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

package main

import "testing"

func TestCacheOptionsWatchesEveryNamespaceWhenUnset(t *testing.T) {
	for _, ns := range []string{"", "  "} {
		if got := cacheOptions(ns).DefaultNamespaces; got != nil {
			t.Fatalf("namespace %q: want cluster-wide cache, got %v", ns, got)
		}
	}
}

func TestCacheOptionsRestrictsToTheWatchedNamespace(t *testing.T) {
	got := cacheOptions("team-a").DefaultNamespaces
	if _, ok := got["team-a"]; !ok || len(got) != 1 {
		t.Fatalf("want exactly team-a, got %v", got)
	}
}
