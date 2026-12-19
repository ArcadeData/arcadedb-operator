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

import (
	"flag"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/cache"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func TestCacheOptionsWatchesEveryNamespaceWhenUnset(t *testing.T) {
	for _, ns := range []string{"", "  "} {
		if got, err := cacheOptions(ns); err != nil || got.DefaultNamespaces != nil {
			t.Fatalf("namespace %q: want cluster-wide cache, got %v, %v", ns, got, err)
		}
	}
}

func TestCacheOptionsRestrictsToTheWatchedNamespace(t *testing.T) {
	opts, err := cacheOptions("team-a")
	if err != nil {
		t.Fatal(err)
	}
	got := opts.DefaultNamespaces
	if _, ok := got["team-a"]; !ok || len(got) != 1 {
		t.Fatalf("want exactly team-a, got %v", got)
	}
}

func TestCacheOptionsRejectsAList(t *testing.T) {
	if _, err := cacheOptions("team-a,team-b"); err == nil {
		t.Fatal("want an error for a comma-separated list")
	}
}

func TestOnlyTheFirstArgumentSelectsTheWorker(t *testing.T) {
	for _, c := range []struct {
		args []string
		want bool
	}{
		{[]string{"worker"}, true},
		{nil, false},
		{[]string{"--leader-elect", "worker"}, false},
	} {
		if got := isWorker(append([]string{"/manager"}, c.args...)); got != c.want {
			t.Errorf("%v: %t", c.args, got)
		}
	}
}

func TestLoggingIsProductionByDefault(t *testing.T) {
	opts := zapOptions()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	opts.BindFlags(fs)
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if opts.Development {
		t.Fatal("development logging must be opt-in (--zap-devel), not the default")
	}
}

func TestManagerHasNoWebhookServer(t *testing.T) {
	opts := managerOptions(metricsserver.Options{BindAddress: "0"}, ":8081", true, cache.Options{})
	if opts.WebhookServer != nil {
		t.Fatal("the operator serves no webhooks: no webhook server must be configured")
	}
	if !opts.LeaderElection || opts.HealthProbeBindAddress != ":8081" {
		t.Fatalf("options not carried: %+v", opts)
	}
}
