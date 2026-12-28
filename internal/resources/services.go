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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

func ports(withRaft, https bool) []corev1.ServicePort {
	p := []corev1.ServicePort{{Name: httpPortName, Port: HTTPPort, TargetPort: intstr.FromString(httpPortName), Protocol: corev1.ProtocolTCP}}
	if withRaft {
		p = append(p, corev1.ServicePort{Name: "rpc", Port: RaftPort, TargetPort: intstr.FromString("rpc"), Protocol: corev1.ProtocolTCP})
	}
	if https {
		// By name: a member that does not serve HTTPS yet has no such port, and gets no HTTPS traffic.
		p = append(p, corev1.ServicePort{Name: httpsPortName, Port: HTTPSPort, TargetPort: intstr.FromString(httpsPortName), Protocol: corev1.ProtocolTCP})
	}
	return p
}

// HeadlessService gives every pod a stable DNS name; not-ready pods are
// published because Raft peers must resolve each other before they are Ready.
func HeadlessService(c *v1alpha1.ArcadeDBCluster, s Settings) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: HeadlessName(c), Namespace: c.Namespace, Labels: headlessLabels(Labels(c))},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 SelectorLabels(c),
			Ports:                    ports(true, s.HTTPS),
		},
	}
}

// ClientService is the in-cluster entry point for clients; it routes to ready pods only.
func ClientService(c *v1alpha1.ArcadeDBCluster, s Settings) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: c.Name, Namespace: c.Namespace, Labels: Labels(c)},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: SelectorLabels(c),
			Ports:    ports(false, s.HTTPS),
		},
	}
}
