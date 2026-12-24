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
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial"
)

const (
	// ClusterTokenKey is the key of the Secrets holding the cluster token.
	ClusterTokenKey = "clusterToken"
	// CABundleKey is the key of the certificate copy holding the CA bundle.
	CABundleKey = "ca.crt"

	httpPortName  = "http"
	httpsPortName = "https"

	storePasswordKey = "password"

	tlsVolume = "tls"

	tlsDir   = "/etc/arcadedb/tls"
	tokenDir = "/etc/arcadedb/token"

	// Not in extraArgs: this is the argument of the operator's own copy of the token.
	tokenCopyArg = "-Darcadedb.ha.clusterTokenPath=" + tokenDir + "/" + ClusterTokenKey

	replicationArg = "-Darcadedb.ha.tls.enabled=true"
	tokenVolume    = "cluster-token"
)

const (
	keyStoreEnv   = "arcadedb.ssl.keyStorePassword"
	trustStoreEnv = "arcadedb.ssl.trustStorePassword"
	// clusterNameArg is the last argument before those of the settings, see serverArgs.
	clusterNameArg = "-Darcadedb.ha.clusterName="
)

// Settings are the TLS and token settings a pod template is rendered with. They are not always those of the spec: a
// change waits for its turn while everything else follows the spec.
type Settings struct {
	// TLSSecret is the copy of the certificate. It is mounted when HTTPS or Replication is on.
	TLSSecret          string
	HTTPS, Replication bool
	// TokenSecret is the copy of the token.
	TokenSecret string
	// TokenArgs are the token arguments of extraArgs.
	TokenArgs []string
}

// UsesTLS reports whether any connection is encrypted. Only then do the pods mount the copy of the certificate.
func (s Settings) UsesTLS() bool { return s.HTTPS || s.Replication }

// InUse are the settings the cluster runs on: those of the status, and the token arguments of the live StatefulSet.
// Without a StatefulSet the token arguments are those of the spec.
func InUse(c *v1alpha1.ArcadeDBCluster, live *appsv1.StatefulSet) Settings {
	var s Settings
	if t := c.Status.TLS; t != nil {
		s.TLSSecret, s.HTTPS, s.Replication = t.SecretName, t.HTTPS, t.Replication
	}
	if t := c.Status.ClusterToken; t != nil {
		s.TokenSecret = t.SecretName
	}
	if live == nil {
		s.TokenArgs = TokenArgs(c.Spec.HA.ExtraArgs)
		return s
	}
	s.TokenArgs = templateTokenArgs(&live.Spec.Template.Spec)
	return s
}

// templateTokenArgs are the token arguments of extraArgs that a pod template was rendered with, nil without any.
func templateTokenArgs(spec *corev1.PodSpec) []string {
	var args []string
	for _, container := range spec.Containers {
		if container.Name == ContainerName {
			args = slices.DeleteFunc(TokenArgs(container.Command), func(arg string) bool { return arg == tokenCopyArg })
		}
	}
	if len(args) == 0 {
		return nil
	}
	return args
}

// PodTokenArgs are the token arguments of extraArgs that a member runs with, nil without any.
func PodTokenArgs(pod *corev1.Pod) []string { return templateTokenArgs(&pod.Spec) }

// OrderTokenArgs gives the template the arguments of the pod when they differ only in the place of those of the token, and
// reports whether they do. In another place they would be another revision.
func OrderTokenArgs(template *corev1.PodTemplateSpec, pod *corev1.Pod) bool {
	ofServer := func(c corev1.Container) bool { return c.Name == ContainerName }
	t, p := slices.IndexFunc(template.Spec.Containers, ofServer), slices.IndexFunc(pod.Spec.Containers, ofServer)
	if t < 0 || p < 0 {
		return false
	}
	to, from := &template.Spec.Containers[t], pod.Spec.Containers[p]
	rest := func(args []string) []string { return slices.DeleteFunc(slices.Clone(args), isTokenArg) }
	if !slices.Equal(TokenArgs(to.Command), TokenArgs(from.Command)) || !slices.Equal(rest(to.Command), rest(from.Command)) {
		return false
	}
	to.Command = slices.Clone(from.Command)
	return true
}

// TokenArgs are the arguments that set the cluster token or how it is read.
func TokenArgs(extraArgs []string) []string {
	var token []string
	for _, arg := range extraArgs {
		if isTokenArg(arg) {
			token = append(token, arg)
		}
	}
	return token
}

// isTokenArg follows the validation rule of spec.ha.clusterToken.
func isTokenArg(arg string) bool { return strings.HasPrefix(arg, "-Darcadedb.ha.clusterToken") }

// WithSettings returns a pod template that StatefulSet rendered with its settings replaced, and everything else as it is.
// ok is false for a template that does not look like one of those.
func WithSettings(live corev1.PodTemplateSpec, s Settings) (template corev1.PodTemplateSpec, ok bool) {
	template = *live.DeepCopy()
	pod := &template.Spec
	if len(pod.Containers) == 0 || pod.Containers[0].Name != ContainerName {
		return live, false
	}
	container, before := &pod.Containers[0], TemplateSettings(pod).args()
	// The arguments of the settings are between those of every cluster, which end with the cluster name, and extraArgs.
	at := slices.IndexFunc(container.Command, func(arg string) bool { return strings.HasPrefix(arg, clusterNameArg) }) + 1
	if at == 0 || len(container.Command) < at+len(before) || !slices.Equal(container.Command[at:at+len(before)], before) {
		return live, false
	}
	container.Command = slices.Concat(container.Command[:at], s.args(), s.extraArgs(container.Command[at+len(before):]))
	container.Ports = slices.DeleteFunc(container.Ports, func(p corev1.ContainerPort) bool { return p.Name == httpsPortName })
	container.Env = slices.DeleteFunc(container.Env, func(e corev1.EnvVar) bool { return e.Name == keyStoreEnv || e.Name == trustStoreEnv })
	container.VolumeMounts = slices.DeleteFunc(container.VolumeMounts, func(m corev1.VolumeMount) bool { return ofSettings(m.Name) })
	pod.Volumes = slices.DeleteFunc(pod.Volumes, func(v corev1.Volume) bool { return ofSettings(v.Name) })
	s.addTo(pod)
	return template, true
}

// ofSettings reports whether a volume is one that the settings add.
func ofSettings(volume string) bool { return volume == tlsVolume || volume == tokenVolume }

// args are the server arguments the settings add.
func (s Settings) args() []string {
	var args []string
	if s.HTTPS {
		args = append(args,
			"-Darcadedb.ssl.enabled=true",
			"-Darcadedb.ssl.keyStore="+tlsDir+"/keystore.p12",
			"-Darcadedb.ssl.trustStore="+tlsDir+"/truststore.p12",
			"-Djavax.net.ssl.keyStoreType=PKCS12",
			"-Djavax.net.ssl.trustStoreType=PKCS12",
			fmt.Sprintf("-Darcadedb.server.httpsIncomingPort=%d", HTTPSPort),
		)
	}
	if s.Replication {
		args = append(args,
			replicationArg,
			"-Darcadedb.ha.tls.mutualAuth=true",
			"-Darcadedb.ha.tls.certChainFile="+tlsDir+"/tls.crt",
			"-Darcadedb.ha.tls.privateKeyFile="+tlsDir+"/tls.key",
			"-Darcadedb.ha.tls.trustCertCollectionFile="+tlsDir+"/ca.crt",
		)
	}
	if s.TokenSecret != "" {
		args = append(args, tokenCopyArg)
	}
	return args
}

// extraArgs are those of the spec with the token arguments of the settings, in the place of the first one.
func (s Settings) extraArgs(spec []string) []string {
	if slices.Equal(TokenArgs(spec), s.TokenArgs) {
		return spec
	}
	first := slices.IndexFunc(spec, isTokenArg)
	if first < 0 {
		first = len(spec)
	}
	rest := slices.DeleteFunc(slices.Clone(spec[first:]), isTokenArg)
	return slices.Concat(spec[:first], s.TokenArgs, rest)
}

// addTo adds to the pod what the arguments refer to. The HTTP port, which the probes use, stays.
func (s Settings) addTo(pod *corev1.PodSpec) {
	container := &pod.Containers[0]
	if s.HTTPS {
		container.Ports = append(container.Ports, corev1.ContainerPort{Name: httpsPortName, ContainerPort: HTTPSPort, Protocol: corev1.ProtocolTCP})
		// The server has no file setting for these. It reads a variable that is named like the setting.
		container.Env = append(container.Env, s.storePassword(keyStoreEnv), s.storePassword(trustStoreEnv))
	}
	if s.UsesTLS() {
		mountSecret(pod, tlsVolume, s.TLSSecret, tlsDir)
	}
	if s.TokenSecret != "" {
		mountSecret(pod, tokenVolume, s.TokenSecret, tokenDir)
	}
}

func (s Settings) storePassword(env string) corev1.EnvVar {
	return corev1.EnvVar{Name: env, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: s.TLSSecret}, Key: storePasswordKey,
	}}}
}

func mountSecret(pod *corev1.PodSpec, volume, secret, dir string) {
	mode := int32(0o400)
	pod.Volumes = append(pod.Volumes, corev1.Volume{Name: volume, VolumeSource: corev1.VolumeSource{
		Secret: &corev1.SecretVolumeSource{SecretName: secret, DefaultMode: &mode},
	}})
	container := &pod.Containers[0]
	container.VolumeMounts = append(container.VolumeMounts, corev1.VolumeMount{Name: volume, MountPath: dir, ReadOnly: true})
}

// ServesHTTPS reports whether the pod was started with HTTPS, which may differ from the template during a roll. Only the
// container of the server counts: an injected one can have a port of the same name.
func ServesHTTPS(p *corev1.Pod) bool {
	for _, container := range p.Spec.Containers {
		if container.Name == ContainerName {
			return slices.ContainsFunc(container.Ports, func(port corev1.ContainerPort) bool { return port.Name == httpsPortName })
		}
	}
	return false
}

// TLSSecretOf is the copy of the certificate that a pod, or a pod template, mounts. It is empty without TLS.
func TLSSecretOf(spec *corev1.PodSpec) string {
	for _, volume := range spec.Volumes {
		if volume.Name == tlsVolume && volume.Secret != nil {
			return volume.Secret.SecretName
		}
	}
	return ""
}

// TemplateSettings reads back the settings a pod template was rendered with.
func TemplateSettings(spec *corev1.PodSpec) Settings {
	s := Settings{TokenArgs: templateTokenArgs(spec)}
	for _, container := range spec.Containers {
		if container.Name == ContainerName {
			s.HTTPS = slices.ContainsFunc(container.Ports, func(port corev1.ContainerPort) bool { return port.Name == httpsPortName })
			s.Replication = slices.Contains(container.Command, replicationArg)
		}
	}
	s.TLSSecret = TLSSecretOf(spec)
	for _, volume := range spec.Volumes {
		if volume.Name == tokenVolume && volume.Secret != nil {
			s.TokenSecret = volume.Secret.SecretName
		}
	}
	return s
}

// MountsSecret reports whether a pod, or a pod template, has a volume of the Secret.
func MountsSecret(spec *corev1.PodSpec, name string) bool {
	return slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Secret != nil && v.Secret.SecretName == name })
}

// CertificateNames are the DNS names of the Certificate. The wildcards cover every member, so scaling needs no new one.
func CertificateNames(c *v1alpha1.ArcadeDBCluster) []string {
	service := c.Name + "." + c.Namespace
	members := "*." + HeadlessName(c) + "." + c.Namespace + ".svc"
	names := []string{
		c.Name, service, service + ".svc", service + ".svc.cluster.local",
		members, members + ".cluster.local",
		"localhost",
	}
	if c.Spec.TLS != nil {
		names = append(names, c.Spec.TLS.ExtraDNSNames...)
	}
	return names
}

// TLSSourceName is the Secret cert-manager writes the certificate to.
func TLSSourceName(c *v1alpha1.ArcadeDBCluster) string { return c.Name + "-tls-source" }

// Certificate renders the cert-manager Certificate of a cluster with spec.tls.issuerRef, which must be set. It is
// unstructured because the operator does not depend on cert-manager. It has no commonName, which is limited to 64
// characters, and leaves the duration to cert-manager.
func Certificate(c *v1alpha1.ArcadeDBCluster) *unstructured.Unstructured {
	issuer := c.Spec.TLS.IssuerRef
	names := CertificateNames(c)
	dnsNames := make([]any, len(names))
	for i, name := range names {
		dnsNames[i] = name
	}
	cert := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"secretName": TLSSourceName(c),
			"issuerRef":  map[string]any{"name": issuer.Name, "kind": issuer.Kind, "group": issuer.Group},
			"privateKey": map[string]any{"algorithm": "ECDSA", "size": int64(256), "encoding": "PKCS8"},
			// Members are both ends of a Raft connection. The operator's own check needs the first one.
			"usages":   []any{"digital signature", "server auth", "client auth"},
			"dnsNames": dnsNames,
		},
	}}
	cert.SetGroupVersionKind(schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Certificate"})
	cert.SetName(c.Name)
	cert.SetNamespace(c.Namespace)
	cert.SetLabels(Labels(c))
	return cert
}

// TLSCopyName is the name of the copy that holds the material.
func TLSCopyName(c *v1alpha1.ArcadeDBCluster, m *tlsmaterial.Material) string {
	return c.Name + "-tls-" + m.Hash()
}

// TLSCopy renders the Secret the pods mount. Its name depends on the certificates, so other ones are another pod template.
func TLSCopy(c *v1alpha1.ArcadeDBCluster, m *tlsmaterial.Material, password string) (*corev1.Secret, error) {
	data, err := m.Secret(password)
	if err != nil {
		return nil, err
	}
	return immutableSecret(c, TLSCopyName(c, m), data), nil
}

// TokenCopy renders the Secret the pods mount. The suffix is random: a name that depends on the token would tell about it.
func TokenCopy(c *v1alpha1.ArcadeDBCluster, token, suffix string) *corev1.Secret {
	return immutableSecret(c, TokenCopyName(c, suffix), map[string][]byte{ClusterTokenKey: []byte(token)})
}

// TokenCopyName is the name of the copy of the token with the suffix.
func TokenCopyName(c *v1alpha1.ArcadeDBCluster, suffix string) string {
	return c.Name + "-cluster-token-" + suffix
}

// GeneratedTokenName is the Secret that holds the token the operator generated.
func GeneratedTokenName(c *v1alpha1.ArcadeDBCluster) string { return c.Name + "-cluster-token" }

// GeneratedToken renders the Secret of the generated token. It is not immutable: the user may replace the token, which
// then waits for a full restart like any other.
func GeneratedToken(c *v1alpha1.ArcadeDBCluster, token string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: GeneratedTokenName(c), Namespace: c.Namespace, Labels: Labels(c)},
		Data:       map[string][]byte{ClusterTokenKey: []byte(token)},
	}
}

func immutableSecret(c *v1alpha1.ArcadeDBCluster, name string, data map[string][]byte) *corev1.Secret {
	yes := true
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace, Labels: Labels(c)},
		Immutable:  &yes,
		Data:       data,
	}
}
