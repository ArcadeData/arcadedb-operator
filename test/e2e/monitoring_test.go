//go:build e2e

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

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const metricsSecret = "metrics-login"

// TestMonitoringWithTLSAndLogin scrapes every member of a cluster with TLS the way its ServiceMonitor says: the port of
// the Service it selects, the CA, the server name and the login. There is no Prometheus here. Without the login a
// member refuses.
func TestMonitoringWithTLSAndLogin(t *testing.T) {
	ns := newNamespace(t, "e2e-monitoring-tls")
	ca := newCA(t, ns, "ca-a")
	const user, password = "metrics", "metrics-password-1"
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: metricsSecret},
		StringData: map[string]string{"username": user, "password": password},
	}
	if err := k8s.Create(context.Background(), secret); err != nil {
		t.Fatal(err)
	}
	newClusterIn(t, ns, replicationTLSImage, 3, withIssuer(ca), func(spec *v1alpha1.ArcadeDBClusterSpec) {
		spec.Monitoring = &v1alpha1.MonitoringSpec{Enabled: true, CredentialsSecret: metricsSecret}
	})
	c := waitTLS(t, ns, 3, "a monitored cluster with TLS", func(c *v1alpha1.ArcadeDBCluster) bool {
		return c.Status.TLS.HTTPS && meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionMonitoringReady)
	})
	// As the README recommends: a user without any database.
	body, err := json.Marshal(map[string]string{
		"command": fmt.Sprintf(`create user {"name":%q,"password":%q,"databases":{}}`, user, password)})
	if err != nil {
		t.Fatal(err)
	}
	leader := c.Status.Leader
	if err := callServer(t, ns, leader, http.MethodPost, "/api/v1/server", "root", rootPassword, body); err != nil {
		t.Fatalf("create user: %v", err)
	}
	s := scraperOf(t, ns)
	if s.scheme != "https" || s.user != user {
		t.Fatalf("the ServiceMonitor scrapes with %s as %q, want https as %q", s.scheme, s.user, user)
	}
	for _, pod := range podNames(3) {
		s.wantMetrics(t, ns, pod)
		if status, _, err := s.scrape(t, ns, pod, "", ""); err != nil || status != http.StatusUnauthorized {
			t.Errorf("%s answers a scrape without a login with HTTP %d (error %v), want 401", pod, status, err)
		}
	}
}

// TestTurnMonitoringOnAndOff: a running cluster gets the endpoint by a restart of one member at a time, and loses it
// and the ServiceMonitor the same way.
func TestTurnMonitoringOnAndOff(t *testing.T) {
	ns := newCluster(t, "e2e-monitoring", startImage)
	waitAvailable(t, ns, 3)
	watch := watchReadiness(t, ns, 3)
	defer watch.stop()

	turn := func(patch string) {
		t.Helper()
		before := podIdentities(t, ns)
		patchCluster(t, ns, patch)
		waitFor(t, upgradeTimeout, "every member restarted", func() (bool, string) {
			after := podIdentities(t, ns)
			for pod, id := range before {
				if after[pod] == "" || after[pod] == id {
					return false, describe(getCluster(t, ns))
				}
			}
			return true, ""
		})
		waitAvailable(t, ns, 3)
	}
	turn(`{"spec":{"monitoring":{"enabled":true}}}`)
	if c := getCluster(t, ns); !meta.IsStatusConditionTrue(c.Status.Conditions, v1alpha1.ConditionMonitoringReady) {
		t.Errorf("MonitoringReady is not True: %s", describe(c))
	}
	s := scraperOf(t, ns)
	if s.scheme != "http" || s.user != "" {
		t.Fatalf("the ServiceMonitor scrapes with %s as %q, want http without a login", s.scheme, s.user)
	}
	for _, pod := range podNames(3) {
		s.wantMetrics(t, ns, pod)
	}

	turn(`{"spec":{"monitoring":null}}`)
	if _, err := getMonitor(ns); client.IgnoreNotFound(err) != nil || err == nil {
		t.Errorf("the ServiceMonitor is still there after monitoring was turned off (error %v)", err)
	}
	for _, pod := range podNames(3) {
		if status, _, err := s.scrape(t, ns, pod, "", ""); err != nil || status != http.StatusNotFound {
			t.Errorf("%s answers a scrape with HTTP %d (error %v) after monitoring was turned off, want 404", pod, status, err)
		}
	}
	if worst, when := watch.stop(); worst > 1 {
		t.Errorf("%d members were not Ready at once, at %s", worst, when)
	}
}

func getMonitor(ns string) (*unstructured.Unstructured, error) {
	m := &unstructured.Unstructured{}
	m.SetAPIVersion("monitoring.coreos.com/v1")
	m.SetKind("ServiceMonitor")
	return m, k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: clusterName}, m)
}

// scraper has what a ServiceMonitor tells Prometheus.
type scraper struct {
	scheme, path   string
	port           int
	user, password string
	client         *http.Client
}

// scraperOf reads the ServiceMonitor of the cluster and what it refers to.
func scraperOf(t *testing.T, ns string) *scraper {
	t.Helper()
	m, err := getMonitor(ns)
	if err != nil {
		t.Fatalf("get the ServiceMonitor: %v", err)
	}
	endpoints, _, err := unstructured.NestedSlice(m.Object, "spec", "endpoints")
	if err != nil || len(endpoints) != 1 {
		t.Fatalf("the ServiceMonitor has the endpoints %v (error %v), want one", endpoints, err)
	}
	endpoint := endpoints[0].(map[string]any)
	text := func(fields ...string) string {
		s, _, err := unstructured.NestedString(endpoint, fields...)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	key := func(fields ...string) string {
		name := text(append(fields, "name")...)
		if name == "" {
			return ""
		}
		secret := &corev1.Secret{}
		if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, secret); err != nil {
			t.Fatalf("read the Secret that the ServiceMonitor names: %v", err)
		}
		return string(secret.Data[text(append(fields, "key")...)])
	}
	s := &scraper{
		scheme: text("scheme"), path: text("path"), port: selectedPort(t, ns, m, text("port")),
		user: key("basicAuth", "username"), password: key("basicAuth", "password"),
		client: &http.Client{Timeout: 10 * time.Second},
	}
	if s.scheme == "https" {
		roots := pool()
		if !roots.AppendCertsFromPEM([]byte(key("tlsConfig", "ca", "secret"))) {
			t.Fatal("the ServiceMonitor names no CA")
		}
		s.client = httpsClient(roots, text("tlsConfig", "serverName"), 10*time.Second)
	}
	return s
}

// selectedPort is the number of the port with that name of the one Service the ServiceMonitor selects.
func selectedPort(t *testing.T, ns string, m *unstructured.Unstructured, name string) int {
	t.Helper()
	labels, _, err := unstructured.NestedStringMap(m.Object, "spec", "selector", "matchLabels")
	if err != nil {
		t.Fatal(err)
	}
	services := &corev1.ServiceList{}
	if err := k8s.List(context.Background(), services, client.InNamespace(ns), client.MatchingLabels(labels)); err != nil {
		t.Fatal(err)
	}
	if len(services.Items) != 1 {
		t.Fatalf("the ServiceMonitor selects %d Services, want one, or members are scraped twice", len(services.Items))
	}
	for _, port := range services.Items[0].Spec.Ports {
		if port.Name == name {
			return int(port.Port)
		}
	}
	t.Fatalf("Service %s has no port %q", services.Items[0].Name, name)
	return 0
}

// scrape sends one scrape to pod, with a login when user is set, and retries for a minute while there is no answer.
func (s *scraper) scrape(t *testing.T, ns, pod, user, password string) (status int, body string, err error) {
	t.Helper()
	pf := startPortForwardTo(t, ns, "pod/"+pod, s.port)
	defer pf.stop()
	err = retry(time.Minute, func() error {
		req, err := http.NewRequest(http.MethodGet, s.scheme+"://"+pf.addr()+s.path, nil)
		if err != nil {
			return err
		}
		if user != "" {
			req.SetBasicAuth(user, password)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		answer, err := io.ReadAll(resp.Body)
		status, body = resp.StatusCode, string(answer)
		return err
	})
	return status, body, err
}

// wantMetrics scrapes pod with the login of the ServiceMonitor. A new user reaches the other members a moment later.
func (s *scraper) wantMetrics(t *testing.T, ns, pod string) {
	t.Helper()
	err := retry(time.Minute, func() error {
		status, body, err := s.scrape(t, ns, pod, s.user, s.password)
		if err != nil {
			return err
		}
		if status != http.StatusOK || !strings.Contains(body, "# TYPE arcadedb_") {
			return fmt.Errorf("HTTP %d: %.200s", status, body)
		}
		return nil
	})
	if err != nil {
		t.Errorf("scrape %s: %v", pod, err)
	}
}
