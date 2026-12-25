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
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	arcadedbv1alpha1 "github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/controller"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(arcadedbv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// cacheOptions restricts the manager cache to one namespace when watchNamespace is set, and watches
// every namespace otherwise. It backs the namespace-scoped install of the Helm chart.
// A comma-separated list is rejected: the operator watches one namespace, and a silent misparse
// would watch a namespace that does not exist.
//
// Of all Jobs it holds only those of backups and restores: a cluster can have thousands of others.
func cacheOptions(watchNamespace string) (cache.Options, error) {
	ofRuns, err := labels.NewRequirement(resources.RunUIDLabel, selection.Exists, nil)
	if err != nil {
		return cache.Options{}, err
	}
	opts := cache.Options{ByObject: map[client.Object]cache.ByObject{
		&batchv1.Job{}: {Label: labels.NewSelector().Add(*ofRuns)},
	}}
	ns := strings.TrimSpace(watchNamespace)
	if ns == "" {
		return opts, nil
	}
	if strings.Contains(ns, ",") {
		return cache.Options{}, fmt.Errorf("WATCH_NAMESPACE %q must name a single namespace, not a list", ns)
	}
	opts.DefaultNamespaces = map[string]cache.Config{ns: {}}
	return opts, nil
}

// workerImage checks the image the backup and restore Jobs run, which is the one of the operator itself. A pod cannot
// find out its own image without asking the API server, so the deployment says it.
func workerImage(env string) (string, error) {
	image := strings.TrimSpace(env)
	if image == "" {
		return "", errors.New("OPERATOR_IMAGE is empty: set it to the image of this operator, which the backup Jobs run")
	}
	return image, nil
}

// zapOptions are the logging defaults: production (JSON, no stack traces on
// warnings). --zap-devel turns development mode on.
func zapOptions() zap.Options {
	return zap.Options{Development: false}
}

// managerOptions configures the manager. It has no webhook server: the operator serves no webhooks.
func managerOptions(
	metrics metricsserver.Options, probeAddr string, leaderElection bool, cacheOpts cache.Options,
) ctrl.Options {
	return ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metrics,
		HealthProbeBindAddress: probeAddr,
		// Secrets are read with a plain GET (RBAC allows get only), never through an informer.
		Cache:            cacheOpts,
		Client:           client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
		LeaderElection:   leaderElection,
		LeaderElectionID: "647436a8.com",
	}
}

// clusterReconciler builds the reconciler of the clusters. nodeKeys are those of --node-keys.
func clusterReconciler(mgr ctrl.Manager, nodeKeys []string) *controller.ArcadeDBClusterReconciler {
	return &controller.ArcadeDBClusterReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Scheme:    mgr.GetScheme(),
		//nolint:staticcheck // the reconciler uses record.EventRecorder, the old events API
		Recorder: mgr.GetEventRecorderFor("arcadedb-operator"),
		Arcade: func(user, password string, caPEM []byte) (arcade.ArcadeClient, error) {
			return memberClient(user, password, caPEM)
		},
		Endpoint: resources.PodEndpoint,
		Now:      time.Now,
		NodeKeys: nodeKeys,
	}
}

// workerCommand is the first argument that makes the image run a backup or restore Job instead of the operator.
const workerCommand = "worker"

func isWorker(args []string) bool { return len(args) > 1 && args[1] == workerCommand }

// runWorker runs the Job until it is done or told to stop, and returns the exit code.
func runWorker() int {
	opts := zapOptions()
	log := zap.New(zap.UseFlagOptions(&opts))
	ctrl.SetLogger(log)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	ctx = ctrl.LoggerInto(ctx, log.WithName(workerCommand))
	return worker.Main(ctx, os.Getenv(worker.ConfigEnv), worker.TerminationLog)
}

// nolint:gocyclo
func main() {
	if isWorker(os.Args) {
		os.Exit(runWorker())
	}

	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var nodeKeysFlag string
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server")
	flag.StringVar(&nodeKeysFlag, "node-keys", "", "Comma-separated node labels, besides kubernetes.io/hostname, "+
		"by which a PersistentVolume names its node, for node replacement. A key must have one value per node. "+
		"Configure it only when its driver soon labels a Node object that was made anew, or uses node names as values.")
	opts := zapOptions()
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	nodeKeys, err := replacement.ParseNodeKeys(nodeKeysFlag)
	if err != nil {
		setupLog.Error(err, "Invalid configuration")
		os.Exit(1)
	}
	cacheOpts, err := cacheOptions(os.Getenv("WATCH_NAMESPACE"))
	if err != nil {
		setupLog.Error(err, "Invalid configuration")
		os.Exit(1)
	}
	image, err := workerImage(os.Getenv("OPERATOR_IMAGE"))
	if err != nil {
		setupLog.Error(err, "Invalid configuration")
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(),
		managerOptions(metricsServerOptions, probeAddr, enableLeaderElection, cacheOpts))
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if err := clusterReconciler(mgr, nodeKeys).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "arcadedbcluster")
		os.Exit(1)
	}
	runs := controller.RunReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		//nolint:staticcheck // the reconciler uses record.EventRecorder, the old events API
		Recorder: mgr.GetEventRecorderFor("arcadedb-operator"),
		Arcade: func(user, password string, caPEM []byte) (arcade.BackupClient, error) {
			return memberClient(user, password, caPEM)
		},
		Endpoint:    resources.PodEndpoint,
		Now:         time.Now,
		WorkerImage: image,
	}
	if err := (&controller.ArcadeDBBackupReconciler{RunReconciler: runs}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "arcadedbbackup")
		os.Exit(1)
	}
	if err := (&controller.ArcadeDBRestoreReconciler{RunReconciler: runs}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "arcadedbrestore")
		os.Exit(1)
	}
	if err := (&controller.ArcadeDBBackupScheduleReconciler{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		//nolint:staticcheck // the reconciler uses record.EventRecorder, the old events API
		Recorder: mgr.GetEventRecorderFor("arcadedb-operator"),
		Now:      time.Now,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "arcadedbbackupschedule")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// memberClient talks to the members of a cluster, and verifies those that serve HTTPS with its CA bundle.
func memberClient(user, password string, caPEM []byte) (arcade.Client, error) {
	httpClient, err := arcade.HTTPClient(caPEM)
	if err != nil {
		return nil, err
	}
	return arcade.NewDriversClient(user, password, httpClient), nil
}
