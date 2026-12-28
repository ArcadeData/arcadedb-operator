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
	"slices"
	"strings"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	pluginsArg = "-Darcadedb.server.plugins="
	// prometheusPlugin serves /prometheus. The server takes a plugin by this name or by its class.
	prometheusPlugin      = "PrometheusMetricsPlugin"
	prometheusPluginClass = "com.arcadedb.metrics.prometheus." + prometheusPlugin
	openMetricsArg        = "-Darcadedb.serverMetrics.prometheus.requireAuthentication=false"
)

// Monitored reports whether the cluster asks for monitoring.
func Monitored(c *v1alpha1.ArcadeDBCluster) bool {
	return c.Spec.Monitoring != nil && c.Spec.Monitoring.Enabled
}

// monitoringArgs are the server arguments of spec.monitoring. The plugins of extraArgs come later and win, so with
// those withPrometheusPlugin adds the plugin there.
func monitoringArgs(c *v1alpha1.ArcadeDBCluster) []string {
	if !Monitored(c) {
		return nil
	}
	var args []string
	if !slices.ContainsFunc(c.Spec.HA.ExtraArgs, isPluginsArg) {
		args = append(args, pluginsArg+prometheusPlugin)
	}
	if c.Spec.Monitoring.CredentialsSecret == "" {
		args = append(args, openMetricsArg)
	}
	return args
}

func isPluginsArg(arg string) bool { return strings.HasPrefix(arg, pluginsArg) }

// withPrometheusPlugin adds the plugin to the last argument that sets the plugins, the one that counts, unless it is there.
func withPrometheusPlugin(extraArgs []string) []string {
	for i, arg := range slices.Backward(extraArgs) {
		if !isPluginsArg(arg) {
			continue
		}
		plugins := strings.TrimPrefix(arg, pluginsArg)
		if namesPrometheus(plugins) {
			return extraArgs
		}
		if plugins != "" {
			plugins += ","
		}
		args := slices.Clone(extraArgs)
		args[i] = pluginsArg + plugins + prometheusPlugin
		return args
	}
	return extraArgs
}

// namesPrometheus reads the list like the server: entries of a name, or of a name and a class, and no space is ignored.
func namesPrometheus(plugins string) bool {
	for entry := range strings.SplitSeq(plugins, ",") {
		parts := strings.Split(entry, ":")
		if slices.ContainsFunc(parts[:min(len(parts), 2)], func(p string) bool { return p == prometheusPlugin || p == prometheusPluginClass }) {
			return true
		}
	}
	return false
}
