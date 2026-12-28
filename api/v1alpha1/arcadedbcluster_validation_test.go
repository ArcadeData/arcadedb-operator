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
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	keySecretName    = "secretName"
	testIssuer       = "my-ca"
	keyTLS           = "tls"
	testCredentials  = "arcadedb-root"
	testTLSSecret    = "demo-tls"
	testKindTLS      = "TLS"
	keyIssuerRef     = "issuerRef"
	keyExtraDNSNames = "extraDnsNames"
	keyClusterToken  = "clusterToken"
	keyExtraArgs     = "extraArgs"
	keyEnabled       = "enabled"
	keyMonitoring    = "monitoring"
	keyCredentials   = "credentialsSecret"
	testNamespace    = "default"
	keyStepTimeout   = "stepTimeout"
	testVersion      = "26.12.1"
	testImage        = "reg.example.com/arcadedb:x"
)

var k8sClient client.Client

func TestMain(m *testing.M) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := AddToScheme(scheme); err != nil {
		panic(err)
	}

	testEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	// Allow running from an IDE: pick the binaries `make setup-envtest` downloaded.
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		base := filepath.Join("..", "..", "bin", "k8s")
		if entries, err := os.ReadDir(base); err == nil {
			for _, e := range entries {
				if e.IsDir() {
					testEnv.BinaryAssetsDirectory = filepath.Join(base, e.Name())
					break
				}
			}
		}
	}

	cfg, err := testEnv.Start()
	if err != nil {
		panic(err)
	}
	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		panic(err)
	}

	code := m.Run()
	if err := testEnv.Stop(); err != nil {
		panic(err)
	}
	os.Exit(code)
}

// newCluster builds a minimal valid ArcadeDBCluster as the API server receives it from kubectl,
// so that defaulting and CEL rules see exactly what a user YAML produces.
func newCluster(mutateSpec func(spec map[string]any)) *unstructured.Unstructured {
	spec := map[string]any{
		"version":      testVersion,
		"replicas":     int64(3),
		keyCredentials: testCredentials,
	}
	if mutateSpec != nil {
		mutateSpec(spec)
	}
	u := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: "arcadedb.com", Version: "v1alpha1", Kind: "ArcadeDBCluster"})
	u.SetNamespace("default")
	u.SetGenerateName("validation-")
	return u
}

func TestRejectsZeroReplicas(t *testing.T) {
	u := newCluster(func(spec map[string]any) { spec["replicas"] = int64(0) })
	err := k8sClient.Create(context.Background(), u)
	if err == nil || !errors.IsInvalid(err) {
		t.Fatalf("expected an invalid error, got %v", err)
	}
}

func TestRequiresCredentialsSecret(t *testing.T) {
	u := newCluster(func(spec map[string]any) { delete(spec, keyCredentials) })
	err := k8sClient.Create(context.Background(), u)
	if err == nil || !errors.IsInvalid(err) {
		t.Fatalf("expected an invalid error, got %v", err)
	}
	if !strings.Contains(err.Error(), keyCredentials) {
		t.Fatalf("error %q does not name credentialsSecret", err)
	}
}

func TestRequiresImageOrVersion(t *testing.T) {
	ctx := context.Background()

	neither := newCluster(func(spec map[string]any) { delete(spec, "version") })
	if err := k8sClient.Create(ctx, neither); err == nil || !errors.IsInvalid(err) {
		t.Fatalf("expected an invalid error when neither image nor version is set, got %v", err)
	}

	onlyImage := newCluster(func(spec map[string]any) {
		delete(spec, "version")
		spec["image"] = "registry.example.com/arcadedb:custom"
	})
	if err := k8sClient.Create(ctx, onlyImage); err != nil {
		t.Fatalf("image alone must be accepted: %v", err)
	}

	onlyVersion := newCluster(nil)
	if err := k8sClient.Create(ctx, onlyVersion); err != nil {
		t.Fatalf("version alone must be accepted: %v", err)
	}
}

func TestDefaults(t *testing.T) {
	ctx := context.Background()
	u := newCluster(nil)
	if err := k8sClient.Create(ctx, u); err != nil {
		t.Fatalf("create: %v", err)
	}

	got := &ArcadeDBCluster{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(u), got); err != nil {
		t.Fatalf("get: %v", err)
	}
	spec := got.Spec

	if spec.PodDisruptionBudget.MaxUnavailable != 1 {
		t.Errorf("PDB maxUnavailable = %d, want 1", spec.PodDisruptionBudget.MaxUnavailable)
	}
	if spec.PodDisruptionBudget.Enabled == nil || !*spec.PodDisruptionBudget.Enabled {
		t.Errorf("PDB enabled = %v, want true", spec.PodDisruptionBudget.Enabled)
	}
	if spec.UpgradePolicy.PauseOnFailure == nil || !*spec.UpgradePolicy.PauseOnFailure {
		t.Errorf("upgradePolicy.pauseOnFailure = %v, want true", spec.UpgradePolicy.PauseOnFailure)
	}
	if !spec.UpgradePolicy.ShouldPauseOnFailure() {
		t.Error("ShouldPauseOnFailure() = false, want true")
	}
	if spec.UpgradePolicy.StepTimeout.Duration.String() != "10m0s" {
		t.Errorf("upgradePolicy.stepTimeout = %s, want 10m0s", spec.UpgradePolicy.StepTimeout.Duration)
	}
	if spec.UpgradePolicy.MaxLag != 0 {
		t.Errorf("upgradePolicy.maxLag = %d, want 0", spec.UpgradePolicy.MaxLag)
	}
	if spec.PVCRetention != "Retain" {
		t.Errorf("pvcRetention = %q, want Retain", spec.PVCRetention)
	}
	if spec.Storage.Size.String() != "10Gi" {
		t.Errorf("storage.size = %s, want 10Gi", spec.Storage.Size.String())
	}
}

func TestRejectsZeroMaxUnavailable(t *testing.T) {
	u := newCluster(func(spec map[string]any) {
		spec["podDisruptionBudget"] = map[string]any{"maxUnavailable": int64(0)}
	})
	if err := k8sClient.Create(context.Background(), u); err == nil || !errors.IsInvalid(err) {
		t.Fatalf("expected an invalid error, got %v", err)
	}
}

func TestExplicitFalsePauseOnFailureSurvivesTypedCreate(t *testing.T) {
	ctx := context.Background()
	no := false
	c := &ArcadeDBCluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, GenerateName: "typed-"},
		Spec: ArcadeDBClusterSpec{
			Version:           testVersion,
			Replicas:          3,
			CredentialsSecret: testCredentials,
			UpgradePolicy:     UpgradePolicy{PauseOnFailure: &no},
		},
	}
	if err := k8sClient.Create(ctx, c); err != nil {
		t.Fatalf("create: %v", err)
	}
	got := &ArcadeDBCluster{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(c), got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Spec.UpgradePolicy.ShouldPauseOnFailure() {
		t.Error("explicit pauseOnFailure=false was turned back into true")
	}
}

func TestShouldPauseOnFailureDefaultsToTrue(t *testing.T) {
	if !(UpgradePolicy{}).ShouldPauseOnFailure() {
		t.Error("nil pauseOnFailure must mean true")
	}
}

func TestRejectsUnknownPVCRetention(t *testing.T) {
	u := newCluster(func(spec map[string]any) { spec["pvcRetention"] = "Forever" })
	if err := k8sClient.Create(context.Background(), u); err == nil || !errors.IsInvalid(err) {
		t.Fatalf("expected an invalid error, got %v", err)
	}
}

func TestEffectiveImage(t *testing.T) {
	cases := []struct {
		name string
		spec ArcadeDBClusterSpec
		want string
	}{
		{"version only", ArcadeDBClusterSpec{Version: testVersion}, "arcadedata/arcadedb:26.12.1"},
		{"image only", ArcadeDBClusterSpec{Image: testImage}, testImage},
		{"image wins over version", ArcadeDBClusterSpec{Image: testImage, Version: testVersion}, testImage},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &ArcadeDBCluster{Spec: tc.spec}
			if got := c.EffectiveImage(); got != tc.want {
				t.Errorf("EffectiveImage() = %q, want %q", got, tc.want)
			}
		})
	}
}

func createWith(spec map[string]any) error {
	return k8sClient.Create(context.Background(), newCluster(func(s map[string]any) {
		maps.Copy(s, spec)
	}))
}

func TestAcceptsTLSAndClusterToken(t *testing.T) {
	cases := map[string]map[string]any{
		"secretName alone": {keyTLS: map[string]any{keySecretName: testTLSSecret}},
		"issuerRef alone":  {keyTLS: map[string]any{keyIssuerRef: map[string]any{nameKey: testIssuer}}},
		"issuerRef with extraDnsNames and replication off": {keyTLS: map[string]any{
			keyIssuerRef: map[string]any{nameKey: testIssuer, "kind": "ClusterIssuer"}, keyExtraDNSNames: []any{"db.example.com"}, "replication": false}},
		"empty clusterToken":                   {"ha": map[string]any{keyClusterToken: map[string]any{}}},
		"clusterToken secret":                  {"ha": map[string]any{keyClusterToken: map[string]any{keySecretName: "demo-token"}}},
		"ssl arguments without tls":            {"ha": map[string]any{keyExtraArgs: []any{"-Darcadedb.ssl.enabled=false", "-Darcadedb.ha.tls.mutualAuth=false"}}},
		"token arguments without clusterToken": {"ha": map[string]any{keyExtraArgs: []any{"-Darcadedb.ha.clusterToken=x", "-Darcadedb.ha.clusterTokenPath=x"}}},
		"other arguments with both": {
			keyTLS: map[string]any{keySecretName: testTLSSecret},
			"ha":   map[string]any{keyClusterToken: map[string]any{}, keyExtraArgs: []any{"-Darcadedb.ha.quorum=majority"}}},
	}
	for name, spec := range cases {
		t.Run(name, func(t *testing.T) {
			if err := createWith(spec); err != nil {
				t.Fatalf("must be accepted: %v", err)
			}
		})
	}
}

func TestTLSDefaults(t *testing.T) {
	ctx := context.Background()
	u := newCluster(func(spec map[string]any) {
		spec["tls"] = map[string]any{keyIssuerRef: map[string]any{nameKey: testIssuer}}
	})
	if err := k8sClient.Create(ctx, u); err != nil {
		t.Fatalf("create: %v", err)
	}
	got := &ArcadeDBCluster{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(u), got); err != nil {
		t.Fatalf("get: %v", err)
	}
	ref := got.Spec.TLS.IssuerRef
	if ref.Kind != "Issuer" || ref.Group != "cert-manager.io" {
		t.Errorf("issuerRef = %+v, want kind Issuer and group cert-manager.io", ref)
	}
	if got.Spec.TLS.Replication == nil || !*got.Spec.TLS.Replication {
		t.Errorf("tls.replication = %v, want true", got.Spec.TLS.Replication)
	}
}

func TestRejectsBadTLSAndClusterToken(t *testing.T) {
	issuer := map[string]any{nameKey: testIssuer}
	cases := map[string]struct {
		spec map[string]any
		want string
	}{
		"both secretName and issuerRef": {
			map[string]any{keyTLS: map[string]any{keySecretName: "s", keyIssuerRef: issuer}}, "set exactly one of secretName"},
		"neither secretName nor issuerRef": {
			map[string]any{keyTLS: map[string]any{"replication": true}}, "set exactly one of secretName"},
		"extraDnsNames with secretName": {
			map[string]any{keyTLS: map[string]any{keySecretName: "s", keyExtraDNSNames: []any{"a.example.com"}}}, "extraDnsNames only applies with issuerRef"},
		"ssl argument with tls": {
			map[string]any{keyTLS: map[string]any{keySecretName: "s"}, "ha": map[string]any{keyExtraArgs: []any{"-Darcadedb.ssl.enabled=false"}}},
			"ha.extraArgs may not set arcadedb.ssl.*"},
		"ha.tls argument with tls": {
			map[string]any{keyTLS: map[string]any{keySecretName: "s"}, "ha": map[string]any{keyExtraArgs: []any{"-Darcadedb.ha.tls.mutualAuth=false"}}},
			"spec.tls.replication"},
		"token argument with clusterToken": {
			map[string]any{"ha": map[string]any{keyClusterToken: map[string]any{}, keyExtraArgs: []any{"-Darcadedb.ha.clusterToken=x"}}},
			"use spec.ha.clusterToken.secretName"},
		"token path argument with clusterToken": {
			map[string]any{"ha": map[string]any{keyClusterToken: map[string]any{}, keyExtraArgs: []any{"-Darcadedb.ha.clusterTokenPath=x"}}},
			"use spec.ha.clusterToken.secretName"},
		"empty clusterToken secretName": {
			map[string]any{"ha": map[string]any{keyClusterToken: map[string]any{keySecretName: ""}}}, keySecretName},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) { expectInvalid(t, createWith(tc.spec), tc.want) })
	}
}

func TestMonitoring(t *testing.T) {
	const metrics, login = "-Darcadedb.serverMetrics=false", "-Darcadedb.serverMetrics.prometheus.requireAuthentication=true"
	on, off := map[string]any{keyEnabled: true}, map[string]any{keyEnabled: false}
	const refused = "ha.extraArgs may not set arcadedb.serverMetrics or arcadedb.serverMetrics.prometheus.*"
	cases := map[string]struct {
		monitoring map[string]any
		args       []any
		want       string
	}{
		"on":                          {on, nil, ""},
		"with a Secret and labels":    {map[string]any{keyEnabled: true, keyCredentials: "metrics", "labels": map[string]any{"release": "prometheus"}}, nil, ""},
		"empty":                       {map[string]any{}, []any{metrics, login}, ""},
		"metrics argument":            {on, []any{metrics}, refused},
		"prometheus argument":         {on, []any{"-Darcadedb.ha.quorum=majority", login}, refused},
		"other metrics arguments":     {on, []any{"-Darcadedb.serverMetrics.otlp.enabled=true"}, ""},
		"plugins argument":            {on, []any{"-Darcadedb.server.plugins=PostgresProtocolPlugin"}, ""},
		"off, with the arguments":     {off, []any{metrics, login}, ""},
		"without, with the arguments": {nil, []any{metrics, login}, ""},
		"empty Secret name":           {map[string]any{keyEnabled: true, keyCredentials: ""}, nil, "spec.monitoring.credentialsSecret"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			spec := map[string]any{}
			if tc.monitoring != nil {
				spec[keyMonitoring] = tc.monitoring
			}
			if tc.args != nil {
				spec["ha"] = map[string]any{keyExtraArgs: tc.args}
			}
			err := createWith(spec)
			if tc.want != "" {
				expectInvalid(t, err, tc.want)
			} else if err != nil {
				t.Fatalf("must be accepted: %v", err)
			}
		})
	}
}

// A field that is not in the CRD would be dropped without an error.
func TestMonitoringIsStored(t *testing.T) {
	cluster := &ArcadeDBCluster{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "monitoring-", Namespace: testNamespace},
		Spec: ArcadeDBClusterSpec{Version: testVersion, Replicas: 1, CredentialsSecret: testCredentials,
			Monitoring: &MonitoringSpec{Enabled: true, CredentialsSecret: "metrics", Labels: map[string]string{"release": "prometheus"}}},
	}
	want := cluster.Spec.Monitoring.DeepCopy()
	if err := k8sClient.Create(context.Background(), cluster); err != nil {
		t.Fatal(err)
	}
	if !equality.Semantic.DeepEqual(cluster.Spec.Monitoring, want) {
		t.Fatalf("stored %+v, want %+v", cluster.Spec.Monitoring, want)
	}
}

func TestRejectsTooManyExtraArgsAndDNSNames(t *testing.T) {
	many := func(n int) []any {
		out := make([]any, n)
		for i := range out {
			out[i] = "a"
		}
		return out
	}
	expectInvalid(t, createWith(map[string]any{"ha": map[string]any{keyExtraArgs: many(257)}}), keyExtraArgs)
	expectInvalid(t, createWith(map[string]any{keyTLS: map[string]any{keyIssuerRef: map[string]any{nameKey: "x"}, keyExtraDNSNames: many(65)}}), keyExtraDNSNames)
}

const (
	fastClass      = "fast"
	backupsSize    = "5Gi"
	clusterNameKey = "clusterName"
)

// updateSpec creates a cluster from create, then applies change to its stored spec and updates it.
func updateSpec(t *testing.T, create, change func(spec map[string]any)) error {
	t.Helper()
	ctx := context.Background()
	u := newCluster(create)
	if err := k8sClient.Create(ctx, u); err != nil {
		t.Fatalf("create must be accepted: %v", err)
	}
	spec, _, _ := unstructured.NestedMap(u.Object, "spec")
	change(spec)
	if err := unstructured.SetNestedMap(u.Object, spec, "spec"); err != nil {
		t.Fatal(err)
	}
	return k8sClient.Update(ctx, u)
}

func expectInvalid(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !errors.IsInvalid(err) {
		t.Fatalf("expected an invalid error, got %v", err)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error %q does not say %q", err, want)
	}
}

func TestStorageIsImmutable(t *testing.T) {
	const want = "storage is immutable"
	cases := map[string]struct{ create, change func(spec map[string]any) }{
		"size": {
			create: nil,
			change: func(spec map[string]any) { spec["storage"].(map[string]any)["size"] = "20Gi" },
		},
		"storageClassName set": {
			create: nil,
			change: func(spec map[string]any) { spec["storage"].(map[string]any)["storageClassName"] = fastClass },
		},
		"storageClassName changed": {
			create: func(spec map[string]any) { spec["storage"] = map[string]any{"storageClassName": "slow"} },
			change: func(spec map[string]any) { spec["storage"].(map[string]any)["storageClassName"] = fastClass },
		},
		"backupsSize added": {
			create: nil,
			change: func(spec map[string]any) { spec["storage"].(map[string]any)["backupsSize"] = backupsSize },
		},
		"backupsSize removed": {
			create: func(spec map[string]any) { spec["storage"] = map[string]any{"backupsSize": backupsSize} },
			change: func(spec map[string]any) { delete(spec["storage"].(map[string]any), "backupsSize") },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) { expectInvalid(t, updateSpec(t, tc.create, tc.change), want) })
	}
}

func TestClusterNameIsImmutable(t *testing.T) {
	const want = "ha.clusterName is immutable"
	cases := map[string]struct{ create, change func(spec map[string]any) }{
		"set later": {
			create: nil,
			change: func(spec map[string]any) { spec["ha"].(map[string]any)[clusterNameKey] = "other" },
		},
		"changed": {
			create: func(spec map[string]any) { spec["ha"] = map[string]any{clusterNameKey: "one"} },
			change: func(spec map[string]any) { spec["ha"].(map[string]any)[clusterNameKey] = "two" },
		},
		"removed": {
			create: func(spec map[string]any) { spec["ha"] = map[string]any{clusterNameKey: "one"} },
			change: func(spec map[string]any) { delete(spec["ha"].(map[string]any), clusterNameKey) },
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) { expectInvalid(t, updateSpec(t, tc.create, tc.change), want) })
	}
}

// Immutability binds updates only: creation is free, and the rest of the spec stays mutable.
func TestImmutableFieldsAreFreeAtCreationAndOtherFieldsStayMutable(t *testing.T) {
	err := updateSpec(t,
		func(spec map[string]any) {
			spec["storage"] = map[string]any{"size": "20Gi", "storageClassName": fastClass, "backupsSize": backupsSize}
			spec["ha"] = map[string]any{clusterNameKey: "c1"}
		},
		func(spec map[string]any) {
			spec["replicas"] = int64(5)
			spec["ha"].(map[string]any)[keyExtraArgs] = []any{"-Dfoo=bar"}
		})
	if err != nil {
		t.Fatalf("changing replicas and ha.extraArgs must be accepted: %v", err)
	}
}

// createTyped creates a minimal cluster through the typed client and returns it.
func createTyped(t *testing.T) *ArcadeDBCluster {
	t.Helper()
	c := &ArcadeDBCluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, GenerateName: "status-"},
		Spec:       ArcadeDBClusterSpec{Version: testVersion, Replicas: 3, CredentialsSecret: testCredentials},
	}
	if err := k8sClient.Create(context.Background(), c); err != nil {
		t.Fatalf("create: %v", err)
	}
	return c
}

// updateStatus writes st and returns the status the API server stores.
func updateStatus(t *testing.T, st ArcadeDBClusterStatus) (ArcadeDBClusterStatus, error) {
	t.Helper()
	ctx := context.Background()
	c := createTyped(t)
	c.Status = st
	if err := k8sClient.Status().Update(ctx, c); err != nil {
		return ArcadeDBClusterStatus{}, err
	}
	got := &ArcadeDBCluster{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(c), got); err != nil {
		t.Fatalf("get: %v", err)
	}
	return got.Status, nil
}

func TestStatusTLSFieldsRoundTrip(t *testing.T) {
	no := false
	yes := true
	notAfter := metav1.NewTime(metav1.Now().Rfc3339Copy().Time)
	issuerSource := TLSSpec{
		IssuerRef:     &IssuerRef{Name: testIssuer, Kind: "ClusterIssuer", Group: "cert-manager.io"},
		ExtraDNSNames: []string{"db.example.com"},
		Replication:   &no,
	}
	secretSource := TLSSpec{SecretName: testTLSSecret, Replication: &yes}
	tlsSecret := &TLSStatus{Source: secretSource, SecretName: "demo-tls-abc", NotAfter: notAfter, HTTPS: true, Replication: true}
	tlsIssuer := &TLSStatus{Source: issuerSource, SecretName: "demo-tls-def", NotAfter: notAfter, HTTPS: true}
	token := &ClusterTokenStatus{Source: TokenSecret, SecretName: "demo-cluster-token-x"}

	cases := map[string]ArcadeDBClusterStatus{
		"tls from a secret":                 {TLS: tlsSecret},
		"tls from an issuer":                {TLS: tlsIssuer},
		"token derived":                     {ClusterToken: &ClusterTokenStatus{Source: TokenDerived}},
		"token generated":                   {ClusterToken: &ClusterTokenStatus{Source: TokenGenerated, SecretName: "demo-cluster-token"}},
		"token secret":                      {ClusterToken: token},
		"token extra args":                  {ClusterToken: &ClusterTokenStatus{Source: TokenExtraArgs}},
		"roll":                              {SecurityRoll: &SecurityRoll{Kind: "Renewal", Revision: "rev-1"}},
		"roll without revision":             {SecurityRoll: &SecurityRoll{Kind: "Renewal"}},
		"full restart plain":                {FullRestart: &FullRestartState{Kind: testKindTLS, Step: FullRestartStopping}},
		"full restart stopping":             {FullRestart: &FullRestartState{Kind: testKindTLS, Step: FullRestartStopping, PreviousTLS: tlsSecret, PreviousToken: token, StartedAt: notAfter}},
		"full restart starting":             {FullRestart: &FullRestartState{Kind: "Token", Step: FullRestartStarting, PreviousTLS: tlsIssuer, PreviousToken: token, StartedAt: notAfter, Failed: true}},
		"full restart starting, not failed": {FullRestart: &FullRestartState{Kind: "Token", Step: FullRestartStarting, PreviousToken: token}},
		"retired secrets":                   {RetiredSecrets: []string{"demo-tls-old", "demo-cluster-token-old"}},
		"member https":                      {Members: []MemberStatus{{Pod: "demo-0", Ready: true, HTTPS: true}, {Pod: "demo-1"}}},
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := updateStatus(t, want)
			if err != nil {
				t.Fatalf("must be accepted: %v", err)
			}
			// Semantic equality compares a metav1.Time by its instant: a time read back from the API server is in
			// the local zone, so a plain DeepEqual fails wherever the local zone is UTC.
			eq := equality.Semantic.DeepEqual
			if !eq(got.TLS, want.TLS) || !eq(got.ClusterToken, want.ClusterToken) ||
				!eq(got.SecurityRoll, want.SecurityRoll) || !eq(got.FullRestart, want.FullRestart) ||
				!eq(got.RetiredSecrets, want.RetiredSecrets) || !eq(got.Members, want.Members) {
				t.Fatalf("read back %+v, want %+v", got, want)
			}
		})
	}
}

func TestStatusRejectsUnknownTokenSourceAndStep(t *testing.T) {
	_, err := updateStatus(t, ArcadeDBClusterStatus{ClusterToken: &ClusterTokenStatus{Source: "Magic"}})
	expectInvalid(t, err, "source")
	_, err = updateStatus(t, ArcadeDBClusterStatus{FullRestart: &FullRestartState{Kind: testKindTLS, Step: "Sideways"}})
	expectInvalid(t, err, "step")
}

func TestRejectsLongItems(t *testing.T) {
	expectInvalid(t, createWith(map[string]any{"ha": map[string]any{keyExtraArgs: []any{strings.Repeat("a", 4097)}}}), keyExtraArgs)
	expectInvalid(t, createWith(map[string]any{keyTLS: map[string]any{keyIssuerRef: map[string]any{nameKey: testIssuer}, keyExtraDNSNames: []any{strings.Repeat("a", 254)}}}), keyExtraDNSNames)
	if err := createWith(map[string]any{"ha": map[string]any{keyExtraArgs: []any{strings.Repeat("a", 4096)}}}); err != nil {
		t.Fatalf("4096 characters must be accepted: %v", err)
	}
}

func TestStepTimeoutHasALowerBound(t *testing.T) {
	createWith := func(timeout string) error {
		return k8sClient.Create(context.Background(), newCluster(func(spec map[string]any) {
			spec["upgradePolicy"] = map[string]any{keyStepTimeout: timeout}
		}))
	}
	if err := createWith("1m"); err != nil {
		t.Fatalf("1m must be accepted: %v", err)
	}
	for _, timeout := range []string{"59s", "1ns", "0s", "-5m"} {
		expectInvalid(t, createWith(timeout), "stepTimeout must be at least 1m")
	}
}

// A cluster from before the lower bound stays writable: the API server checks the rule only when the value changes. That holds
// for a rule on the field itself, not for one on upgradePolicy.
func TestShortStepTimeoutFromBeforeTheBound(t *testing.T) {
	ctx := context.Background()
	const rules = "x-kubernetes-validations"
	// setRules replaces the rules of stepTimeout in the CRD and returns those it had.
	setRules := func(value any) any {
		t.Helper()
		crd := &unstructured.Unstructured{}
		crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
		if err := k8sClient.Get(ctx, client.ObjectKey{Name: "arcadedbclusters.arcadedb.com"}, crd); err != nil {
			t.Fatalf("get the CRD: %v", err)
		}
		var field any = crd.Object
		const path = "spec versions schema openAPIV3Schema properties spec properties upgradePolicy properties stepTimeout"
		for step := range strings.FieldsSeq(path) {
			field = field.(map[string]any)[step]
			if versions, ok := field.([]any); ok {
				field = versions[0]
			}
		}
		stepTimeout := field.(map[string]any)
		old := stepTimeout[rules]
		if value == nil {
			delete(stepTimeout, rules)
		} else {
			stepTimeout[rules] = value
		}
		if err := k8sClient.Update(ctx, crd); err != nil {
			t.Fatalf("update the CRD: %v", err)
		}
		return old
	}
	short := func() *unstructured.Unstructured {
		return newCluster(func(spec map[string]any) { spec["upgradePolicy"] = map[string]any{keyStepTimeout: "30s"} })
	}
	// The API server takes a changed CRD into use a moment later.
	eventually := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); !done(); time.Sleep(100 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("not within 30s: %s", what)
			}
		}
	}

	bound := setRules(nil)
	if bound == nil {
		t.Fatal("stepTimeout has no rule in the CRD")
	}
	restored := false
	t.Cleanup(func() {
		if !restored {
			setRules(bound)
		}
	})
	u := short()
	eventually("30s accepted without the rule", func() bool { return k8sClient.Create(ctx, u) == nil })
	setRules(bound)
	restored = true
	eventually("30s refused with the rule", func() bool {
		return errors.IsInvalid(k8sClient.Create(ctx, short(), client.DryRunAll))
	})

	got := &ArcadeDBCluster{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(u), got); err != nil {
		t.Fatalf("get: %v", err)
	}
	got.Status.ObservedGeneration = got.Generation
	if err := k8sClient.Status().Update(ctx, got); err != nil {
		t.Errorf("a status update must be accepted: %v", err)
	}
	got.Spec.Replicas = 5
	if err := k8sClient.Update(ctx, got); err != nil {
		t.Errorf("a change of replicas must be accepted: %v", err)
	}
	got.Spec.UpgradePolicy.MaxLag = 3
	if err := k8sClient.Update(ctx, got); err != nil {
		t.Errorf("a change of maxLag must be accepted: %v", err)
	}
	got.Spec.UpgradePolicy.StepTimeout.Duration = 20 * time.Second
	expectInvalid(t, k8sClient.Update(ctx, got), "stepTimeout must be at least 1m")
}

func TestNodeReplacementGracePeriod(t *testing.T) {
	ctx := context.Background()
	with := func(nr map[string]any) *unstructured.Unstructured {
		return newCluster(func(spec map[string]any) { spec["nodeReplacement"] = nr })
	}

	if err := k8sClient.Create(ctx, with(map[string]any{keyEnabled: true, "gracePeriod": "1m"})); err != nil {
		t.Fatalf("1m must be accepted: %v", err)
	}

	expectInvalid(t, k8sClient.Create(ctx, with(map[string]any{keyEnabled: true, "gracePeriod": "59s"})), "gracePeriod must be at least 1m")

	u := with(map[string]any{keyEnabled: true})
	if err := k8sClient.Create(ctx, u); err != nil {
		t.Fatalf("create: %v", err)
	}
	got := &ArcadeDBCluster{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(u), got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if d := got.Spec.NodeReplacement.GracePeriod.Duration.String(); d != "10m0s" {
		t.Errorf("default grace period is %s, want 10m0s", d)
	}
}
