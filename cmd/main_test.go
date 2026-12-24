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
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/ArcadeData/arcadedb-operator/internal/resources"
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

func TestCacheHoldsOnlyTheJobsOfRuns(t *testing.T) {
	opts, err := cacheOptions("")
	if err != nil {
		t.Fatal(err)
	}
	for obj, by := range opts.ByObject {
		if _, ok := obj.(*batchv1.Job); !ok {
			continue
		}
		if by.Label.Matches(labels.Set{}) || !by.Label.Matches(labels.Set{resources.RunUIDLabel: "x"}) {
			t.Fatalf("selector %s", by.Label)
		}
		return
	}
	t.Fatal("the operator must not cache every Job of the cluster")
}

func TestWorkerImageIsRequired(t *testing.T) {
	for _, v := range []string{"", "  "} {
		if _, err := workerImage(v); err == nil || !strings.Contains(err.Error(), "OPERATOR_IMAGE") {
			t.Fatalf("%q: want an error that names the variable, got %v", v, err)
		}
	}
	if got, err := workerImage("repo/operator:1"); err != nil || got != "repo/operator:1" {
		t.Fatalf("got %q, %v", got, err)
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

func TestTheClusterReconcilerGetsTheNodeKeys(t *testing.T) {
	// Nothing listens there, and nothing is asked before the manager starts.
	mgr, err := ctrl.NewManager(&rest.Config{Host: "http://127.0.0.1:1"},
		managerOptions(metricsserver.Options{BindAddress: "0"}, "0", false, cache.Options{}))
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"topology.topolvm.io/node"}
	if got := clusterReconciler(mgr, keys).NodeKeys; !slices.Equal(got, keys) {
		t.Fatalf("want %v, got %v", keys, got)
	}
}

// A key that names a zone must end the operator, not be dropped: it runs this test binary as the operator.
func TestAZoneAsNodeKeyIsRefused(t *testing.T) {
	const run = "RUN_MAIN"
	if os.Getenv(run) != "" {
		os.Args = []string{os.Args[0], "--node-keys=topology.kubernetes.io/zone"}
		main()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAZoneAsNodeKeyIsRefused$")
	// Without a cluster to reach, so that a main that accepts the key ends too.
	cmd.Env = append(os.Environ(), run+"=1", "OPERATOR_IMAGE=repo/operator:1", "KUBECONFIG=/nonexistent")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "Invalid configuration") ||
		!strings.Contains(string(out), "topology.kubernetes.io/zone") {
		t.Fatalf("want an invalid configuration that names the key, got %v:\n%s", err, out)
	}
}
