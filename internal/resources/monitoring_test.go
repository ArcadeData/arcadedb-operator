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

package resources

import (
	"maps"
	"slices"
	"testing"

	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	metricsSecret = "metrics"
	pluginArg     = "-Darcadedb.server.plugins=PrometheusMetricsPlugin"
	noLoginArg    = "-Darcadedb.serverMetrics.prometheus.requireAuthentication=false"
)

func monitored(m v1alpha1.MonitoringSpec, extraArgs ...string) *v1alpha1.ArcadeDBCluster {
	c := cluster(3)
	c.Spec.Monitoring = &m
	c.Spec.HA.ExtraArgs = extraArgs
	return c
}

// The template differs from the one without monitoring in these arguments only, and they are before the cluster name.
func TestMonitoringArguments(t *testing.T) {
	for name, tc := range map[string]struct {
		monitoring v1alpha1.MonitoringSpec
		want       []string
	}{
		"off":              {v1alpha1.MonitoringSpec{CredentialsSecret: metricsSecret}, nil},
		"without a Secret": {v1alpha1.MonitoringSpec{Enabled: true}, []string{pluginArg, noLoginArg}},
		"with a Secret":    {v1alpha1.MonitoringSpec{Enabled: true, CredentialsSecret: metricsSecret}, []string{pluginArg}},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			want := template(cluster(3), Settings{})
			command := want.Spec.Containers[0].Command
			want.Spec.Containers[0].Command = slices.Insert(slices.Clone(command), slices.Index(command, clusterNameArg+cluster(3).Name), tc.want...)
			g.Expect(template(monitored(tc.monitoring), Settings{})).To(Equal(want))
		})
	}
}

func TestMonitoringKeepsThePluginsOfExtraArgs(t *testing.T) {
	const arg = "-Darcadedb.server.plugins="
	for name, tc := range map[string]struct{ args, want []string }{
		"empty":             {[]string{arg}, []string{pluginArg}},
		"one":               {[]string{arg + "Bolt"}, []string{arg + "Bolt,PrometheusMetricsPlugin"}},
		"several":           {[]string{"-Da=1", arg + "Bolt,Postgres:com.x.Postgres", "-Db=2"}, []string{"-Da=1", arg + "Bolt,Postgres:com.x.Postgres,PrometheusMetricsPlugin", "-Db=2"}},
		"repeated":          {[]string{arg + "Bolt", arg + "Postgres"}, []string{arg + "Bolt", arg + "Postgres,PrometheusMetricsPlugin"}},
		"named":             {[]string{arg + "PrometheusMetricsPlugin,Bolt"}, []string{arg + "PrometheusMetricsPlugin,Bolt"}},
		"named, and class":  {[]string{arg + "Prom:com.arcadedb.metrics.prometheus.PrometheusMetricsPlugin"}, []string{arg + "Prom:com.arcadedb.metrics.prometheus.PrometheusMetricsPlugin"}},
		"another like it":   {[]string{arg + "MyPrometheusMetricsPlugin"}, []string{arg + "MyPrometheusMetricsPlugin,PrometheusMetricsPlugin"}},
		"only in the first": {[]string{arg + "PrometheusMetricsPlugin", arg + "Bolt"}, []string{arg + "PrometheusMetricsPlugin", arg + "Bolt,PrometheusMetricsPlugin"}},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			c := monitored(v1alpha1.MonitoringSpec{Enabled: true}, tc.args...)
			spec := c.Spec.DeepCopy()
			command := template(c, Settings{}).Spec.Containers[0].Command
			at := slices.Index(command, clusterNameArg+cluster(3).Name)
			g.Expect(command[at+1:]).To(Equal(tc.want))
			g.Expect(command[:at]).NotTo(ContainElement(HavePrefix(arg)), "it is set once")
			g.Expect(command[:at]).To(ContainElement(noLoginArg))
			g.Expect(&c.Spec).To(Equal(spec), "the spec stays")
		})
	}
	t.Run("off", func(t *testing.T) {
		g := NewWithT(t)
		c := monitored(v1alpha1.MonitoringSpec{}, arg+"Bolt")
		g.Expect(template(c, Settings{}).Spec.Containers[0].Command).To(HaveExactElements(append(
			slices.Clone(template(cluster(3), Settings{}).Spec.Containers[0].Command), arg+"Bolt")))
	})
}

func TestOnlyTheLoginAndTheSwitchChangeTheTemplate(t *testing.T) {
	g := NewWithT(t)
	of := func(m v1alpha1.MonitoringSpec) any { return template(monitored(m), Settings{}) }
	g.Expect(of(v1alpha1.MonitoringSpec{Enabled: true, Labels: map[string]string{"a": "b"}})).To(Equal(of(v1alpha1.MonitoringSpec{Enabled: true})))
	g.Expect(of(v1alpha1.MonitoringSpec{Enabled: true, CredentialsSecret: "a"})).To(Equal(of(v1alpha1.MonitoringSpec{Enabled: true, CredentialsSecret: "b"})))
}

func TestWithSettingsOnAMonitoredCluster(t *testing.T) {
	const token = "-Darcadedb.ha.clusterToken=a"
	for name, extra := range map[string][]string{"plain": nil, "plugins and token": {"-Darcadedb.server.plugins=Bolt", token, "-Dlast=1"}} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			c := monitored(v1alpha1.MonitoringSpec{Enabled: true}, extra...)
			before := Settings{TokenArgs: TokenArgs(extra)}
			after := Settings{TLSSecret: "tls-a", HTTPS: true, Replication: true, TokenSecret: "token-a"}
			got, ok := WithSettings(StatefulSet(c, before).Spec.Template, after)
			g.Expect(ok).To(BeTrue())
			g.Expect(got).To(Equal(StatefulSet(c, after).Spec.Template))
			back, ok := WithSettings(got, before)
			g.Expect(ok).To(BeTrue())
			g.Expect(back.Spec.Containers[0].Command).To(ConsistOf(StatefulSet(c, before).Spec.Template.Spec.Containers[0].Command))
		})
	}
}

func TestServiceMonitor(t *testing.T) {
	https := Settings{TLSSecret: tlsSecret, HTTPS: true, Replication: true}
	key := func(secret, key string) map[string]any { return map[string]any{"name": secret, "key": key} }
	tlsConfig := map[string]any{"ca": map[string]any{"secret": key(tlsSecret, "ca.crt")}, "serverName": "db-0.db-headless.ns.svc"}
	login := map[string]any{"username": key(metricsSecret, "username"), "password": key(metricsSecret, "password")}
	// endpoint is one of /prometheus, on the port with the name of its scheme.
	endpoint := func(scheme string, more map[string]any) map[string]any {
		e := map[string]any{"port": scheme, "scheme": scheme, "path": "/prometheus"}
		maps.Copy(e, more)
		return e
	}
	for name, tc := range map[string]struct {
		secret   string
		settings Settings
		endpoint map[string]any
	}{
		"HTTP":                       {"", Settings{}, endpoint("http", nil)},
		"encrypted replication only": {"", Settings{TLSSecret: tlsSecret, Replication: true}, endpoint("http", nil)},
		"HTTPS":                      {"", https, endpoint("https", map[string]any{"tlsConfig": tlsConfig})},
		"HTTP with a login":          {metricsSecret, Settings{}, endpoint("http", map[string]any{"basicAuth": login})},
		"HTTPS with a login":         {metricsSecret, https, endpoint("https", map[string]any{"tlsConfig": tlsConfig, "basicAuth": login})},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			m := ServiceMonitor(monitored(v1alpha1.MonitoringSpec{Enabled: true, CredentialsSecret: tc.secret}), tc.settings)
			g.Expect(m.GetAPIVersion()).To(Equal("monitoring.coreos.com/v1"))
			g.Expect(m.GetKind()).To(Equal("ServiceMonitor"))
			g.Expect(m.GetName()).To(Equal("db"))
			g.Expect(m.GetNamespace()).To(Equal("ns"))
			g.Expect(m.Object["spec"]).To(Equal(map[string]any{
				"selector": map[string]any{"matchLabels": map[string]any{
					"app.kubernetes.io/name": "arcadedb", instanceLabel: "db", "arcadedb.com/service": "headless",
				}},
				"targetLabels": []any{instanceLabel},
				"endpoints":    []any{tc.endpoint},
			}))
			g.Expect(m.DeepCopy()).To(Equal(m), "only types that unstructured can copy")
		})
	}
}

func TestLabelsOfTheServiceMonitor(t *testing.T) {
	g := NewWithT(t)
	c := monitored(v1alpha1.MonitoringSpec{Enabled: true, Labels: map[string]string{"release": "prometheus", instanceLabel: "other"}})
	want := Labels(c)
	want["release"] = "prometheus"
	g.Expect(ServiceMonitor(c, Settings{}).GetLabels()).To(Equal(want))
	g.Expect(c.Spec.Monitoring.Labels).To(HaveLen(2), "the spec stays")
}

// With both Services every member would be scraped twice.
func TestServiceMonitorSelectsTheHeadlessServiceOnly(t *testing.T) {
	g := NewWithT(t)
	c := monitored(v1alpha1.MonitoringSpec{Enabled: true})
	match, _, err := unstructured.NestedStringMap(ServiceMonitor(c, Settings{}).Object, "spec", "selector", "matchLabels")
	g.Expect(err).NotTo(HaveOccurred())
	selector := labels.SelectorFromSet(match)
	headless, client := HeadlessService(c, Settings{}), ClientService(c, Settings{})
	g.Expect(selector.Matches(labels.Set(headless.Labels))).To(BeTrue())
	g.Expect(selector.Matches(labels.Set(client.Labels))).To(BeFalse())
	common := maps.Clone(headless.Labels)
	delete(common, "arcadedb.com/service")
	g.Expect(common).To(Equal(Labels(c)))
	g.Expect(headless.Spec.Selector).To(Equal(SelectorLabels(c)), "the pods do not have that label")
}
