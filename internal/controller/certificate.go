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

package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial"
)

const (
	// Why the certificate of the source cannot be used: reasons of TLSReady.
	reasonSecretMissing      = "SecretMissing"
	reasonCertManagerMissing = "CertManagerMissing"
	reasonCertificatePending = "CertificatePending"
	reasonCertificateInvalid = "CertificateInvalid"

	reasonCertificateExpiring    = "CertificateExpiring"
	reasonCertificateNameMissing = "CertificateNameMissing"
	// reasonCertificateCopyUnusable: without the copy the operator cannot verify the members, and they cannot restart.
	reasonCertificateCopyUnusable = "CertificateCopyUnusable"

	// expiryWarning is how long before the expiry of the certificate in use the cluster is Degraded.
	expiryWarning = 14 * 24 * time.Hour

	storePasswordBytes = 32
	// namedHosts is how many DNS names a message lists.
	namedHosts = 4
	// quotedCertificateMessage is how much of what cert-manager says the cluster repeats.
	quotedCertificateMessage = 512
)

// sourceProblem reports whether a reason of TLSReady is about the source of the certificate.
func sourceProblem(reason string) bool {
	switch reason {
	case reasonSecretMissing, reasonCertManagerMissing, reasonCertificatePending, reasonCertificateInvalid:
		return true
	}
	return false
}

// copyError is a copy that cannot be used as it is. Trying again does not help.
type copyError struct {
	message string
	missing bool
}

func (e *copyError) Error() string { return e.message }

// source reads and checks the material; reason is one of the TLSReady reasons, "" when good. members is the number of
// members the certificate has to cover.
func (r *ArcadeDBClusterReconciler) source(ctx context.Context, c *v1alpha1.ArcadeDBCluster, src v1alpha1.TLSSpec, members int32) (
	m *tlsmaterial.Material, reason, msg string, err error,
) {
	name, note := src.SecretName, ""
	if src.IssuerRef != nil {
		name = resources.TLSSourceName(c)
		if reason, msg, note = r.ensureCertificate(ctx, c, src); reason != "" {
			return nil, reason, msg, nil
		}
	}
	if name == "" {
		return nil, reasonSecretMissing, "the Secret of the certificate is not known any more", nil
	}
	secret := &corev1.Secret{}
	err = r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, secret)
	if client.IgnoreNotFound(err) != nil {
		return nil, "", "", fmt.Errorf("read the certificate Secret %q: %w", name, err)
	}
	switch {
	case src.IssuerRef != nil && (err != nil || len(secret.Data[corev1.TLSCertKey]) == 0 || len(secret.Data[corev1.TLSPrivateKeyKey]) == 0):
		return nil, reasonCertificatePending, fmt.Sprintf("waiting for cert-manager to write the certificate to Secret %q%s", name, note), nil
	case err != nil:
		return nil, reasonSecretMissing, fmt.Sprintf("the certificate Secret %q does not exist", name), nil
	}
	m, err = tlsmaterial.Parse(secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey], secret.Data[resources.CABundleKey])
	if err == nil {
		err = m.Check(r.requirements(c, members, src.Replication == nil || *src.Replication))
	}
	if err != nil {
		return nil, reasonCertificateInvalid, fmt.Sprintf("Secret %q: %v", name, err), nil
	}
	return m, "", "", nil
}

// requirements are what a certificate of the cluster has to fulfil now.
func (r *ArcadeDBClusterReconciler) requirements(c *v1alpha1.ArcadeDBCluster, members int32, replication bool) tlsmaterial.Requirements {
	names := make([]string, 0, 2*members)
	for i := range members {
		names = append(names, resources.PodNames(c, i)...)
	}
	return tlsmaterial.Requirements{Now: r.now(), Replication: replication, Names: names}
}

// ensureCertificate creates the Certificate of cert-manager or brings it in line with the source. No problem with it is an
// error: cert-manager or its webhook may be away for long, and everything else has to go on. note is what to add to a message
// about the Secret when it is not good. Without a reason the Secret may be good all the same.
func (r *ArcadeDBClusterReconciler) ensureCertificate(ctx context.Context, c *v1alpha1.ArcadeDBCluster, src v1alpha1.TLSSpec) (reason, msg, note string) {
	// The source can be the one of the status, after tls was removed from the spec.
	of := c.DeepCopy()
	of.Spec.TLS = &src
	want := resources.Certificate(of)
	have := &unstructured.Unstructured{}
	have.SetGroupVersionKind(want.GroupVersionKind())
	err := r.reader().Get(ctx, client.ObjectKeyFromObject(want), have)
	switch {
	case apierrors.IsNotFound(err):
		if err = controllerutil.SetControllerReference(c, want, r.Scheme); err == nil {
			err = r.Create(ctx, want)
		}
		if apierrors.IsNotFound(err) {
			// The CRD was removed after this process had seen it.
			return certManagerMissing()
		}
	case err == nil && !metav1.IsControlledBy(have, c):
		return reasonCertificateInvalid, fmt.Sprintf("a Certificate %q exists and does not belong to this cluster", want.GetName()), ""
	case err == nil:
		err = r.updateCertificate(ctx, have, want)
	}
	switch {
	case meta.IsNoMatchError(err):
		return certManagerMissing()
	case err != nil:
		// Also said in the log: nobody hears of the note when the Secret is good.
		logf.FromContext(ctx).Info("cannot read or write the Certificate", "certificate", want.GetName(), "error", err.Error())
		return "", "", "; the Certificate cannot be read or written: " + bounded(err.Error(), quotedCertificateMessage)
	}
	return "", "", certificateState(have)
}

func certManagerMissing() (reason, msg, note string) {
	return reasonCertManagerMissing, "tls.issuerRef needs cert-manager, which is not installed: install it, or use tls.secretName", ""
}

// updateCertificate patches the fields the operator sets. What cert-manager adds to the spec stays.
func (r *ArcadeDBClusterReconciler) updateCertificate(ctx context.Context, have, want *unstructured.Unstructured) error {
	patched := have.DeepCopy()
	spec, _ := patched.Object["spec"].(map[string]any)
	patched.Object["spec"] = overlaid(spec, want.Object["spec"].(map[string]any))
	if apiequality.Semantic.DeepEqual(patched.Object, have.Object) {
		return nil
	}
	return r.Patch(ctx, patched, client.MergeFrom(have))
}

// overlaid is base with the values of top, object by object. Lists are replaced.
func overlaid(base, top map[string]any) map[string]any {
	if base == nil {
		base = map[string]any{}
	}
	for k, v := range top {
		if object, ok := v.(map[string]any); ok {
			below, _ := base[k].(map[string]any)
			v = overlaid(below, object)
		}
		base[k] = v
	}
	return base
}

// certificateState is what cert-manager says about a Certificate that is not ready, as an addition to a message.
func certificateState(cert *unstructured.Unstructured) string {
	conditions, _, _ := unstructured.NestedSlice(cert.Object, "status", "conditions")
	for _, item := range conditions {
		cond, _ := item.(map[string]any)
		if text, _ := cond["message"].(string); cond["type"] == "Ready" && cond["status"] != "True" && text != "" {
			return ": " + bounded(text, quotedCertificateMessage)
		}
	}
	return ""
}

// readCopy reads a copy of the operator. It is a *copyError when it is missing or cannot be used.
func readCopy(ctx context.Context, reader client.Reader, c *v1alpha1.ArcadeDBCluster, name string) (*corev1.Secret, error) {
	secret := &corev1.Secret{}
	err := reader.Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, secret)
	switch {
	case apierrors.IsNotFound(err):
		// After a new CA the copy trusts the old one as well, so it can be missing although the source has the certificate.
		return nil, &copyError{missing: true, message: fmt.Sprintf("the copy %q of the certificate the members run on is missing, and cannot be "+
			"rebuilt from the source as it is. Restore that Secret from a backup, with its owner reference, or put the same certificate and "+
			"key back into the source, with the same CAs in %s: after a change of the CA these are both CAs, the new and the old one",
			name, resources.CABundleKey)}
	case err != nil:
		return nil, fmt.Errorf("read the certificate copy %q: %w", name, err)
	case !metav1.IsControlledBy(secret, c):
		return nil, foreignCopy(name)
	case len(secret.Data[resources.CABundleKey]) == 0:
		return nil, &copyError{message: fmt.Sprintf("the certificate copy %q has no key %q", name, resources.CABundleKey)}
	}
	return secret, nil
}

func foreignCopy(name string) *copyError {
	return &copyError{message: fmt.Sprintf("Secret %s exists and does not belong to this cluster; it has the name of a copy of the certificate: delete it", name)}
}

// caBundle returns the CA bundle of the copy the members run on, nil without TLS. A copy that is missing is an error: to
// go on without it would look like a cluster without TLS.
func caBundle(ctx context.Context, reader client.Reader, c *v1alpha1.ArcadeDBCluster) ([]byte, error) {
	if c.Status.TLS == nil || c.Status.TLS.SecretName == "" {
		return nil, nil
	}
	secret, err := readCopy(ctx, reader, c, c.Status.TLS.SecretName)
	if err != nil {
		return nil, err
	}
	return secret.Data[resources.CABundleKey], nil
}

// ensureCopy writes the copy with the material unless it is there. It is a *copyError when the name is taken.
func (r *ArcadeDBClusterReconciler) ensureCopy(ctx context.Context, c *v1alpha1.ArcadeDBCluster, m *tlsmaterial.Material) error {
	name := resources.TLSCopyName(c, m)
	have := &corev1.Secret{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, have)
	switch {
	case err == nil && metav1.IsControlledBy(have, c):
		return nil
	case err == nil:
		return foreignCopy(name)
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("read the certificate copy %q: %w", name, err)
	}
	password := make([]byte, storePasswordBytes)
	if _, err := rand.Read(password); err != nil {
		return fmt.Errorf("make the password of the stores: %w", err)
	}
	secret, err := resources.TLSCopy(c, m, hex.EncodeToString(password))
	if err != nil {
		return err
	}
	if err := controllerutil.SetControllerReference(c, secret, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, secret); err != nil {
		return fmt.Errorf("create the certificate copy %q: %w", name, err)
	}
	return nil
}

// copiesInUse reads the copy of the status and those that the pods mount, by name. One that cannot be used has no material.
// source is the good material of the source, or nil: a copy that somebody deleted is written again from it.
func (r *ArcadeDBClusterReconciler) copiesInUse(ctx context.Context, c *v1alpha1.ArcadeDBCluster, pods []corev1.Pod, source *tlsmaterial.Material) (
	map[string]*tlsmaterial.Material, error,
) {
	copies := map[string]*tlsmaterial.Material{}
	names := make([]string, 0, len(pods)+1)
	if c.Status.TLS != nil {
		names = append(names, c.Status.TLS.SecretName)
	}
	for i := range pods {
		names = append(names, resources.TLSSecretOf(&pods[i].Spec))
	}
	for _, name := range names {
		if _, seen := copies[name]; seen || name == "" {
			continue
		}
		copies[name] = nil
		secret, err := readCopy(ctx, r.reader(), c, name)
		var problem *copyError
		if errors.As(err, &problem) && problem.missing && source != nil && resources.TLSCopyName(c, source) == name {
			if err = r.ensureCopy(ctx, c, source); err == nil {
				secret, err = readCopy(ctx, r.reader(), c, name)
			}
		}
		if isCopyError(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if m, err := tlsmaterial.FromSecret(secret.Data); err == nil {
			copies[name] = m
		}
	}
	return copies, nil
}

func isCopyError(err error) bool {
	var e *copyError
	return errors.As(err, &e)
}

// retire notes a copy for deletion. name is the one that takes its place, which may have been noted before.
func retire(c *v1alpha1.ArcadeDBCluster, old, name string) {
	c.Status.RetiredSecrets = slices.DeleteFunc(c.Status.RetiredSecrets, func(s string) bool { return s == name })
	if old != "" && old != name && !slices.Contains(c.Status.RetiredSecrets, old) {
		c.Status.RetiredSecrets = append(c.Status.RetiredSecrets, old)
	}
	if len(c.Status.RetiredSecrets) == 0 {
		c.Status.RetiredSecrets = nil
	}
}

// deleteRetired deletes the copies nobody refers to any more. The names are in the status because the operator may not
// list Secrets. stored are those of the status as it is stored: one that was noted only now may still be in use there.
func (r *ArcadeDBClusterReconciler) deleteRetired(ctx context.Context, c *v1alpha1.ArcadeDBCluster, sts *appsv1.StatefulSet, stored []string) error {
	if len(c.Status.RetiredSecrets) == 0 || len(stored) == 0 || sts.Status.ObservedGeneration < sts.Generation {
		// The StatefulSet controller may still make a pod from the template of before.
		return nil
	}
	pods, err := r.memberPods(ctx, c)
	if err != nil {
		return err
	}
	var kept []string
	for _, name := range c.Status.RetiredSecrets {
		if !slices.Contains(stored, name) || secretInUse(c, name) || resources.MountsSecret(&sts.Spec.Template.Spec, name) ||
			slices.ContainsFunc(pods, func(p corev1.Pod) bool { return resources.MountsSecret(&p.Spec, name) }) {
			kept = append(kept, name)
			continue
		}
		if err := r.deleteCopy(ctx, c, name); err != nil {
			return err
		}
	}
	c.Status.RetiredSecrets = kept
	return nil
}

// secretInUse reports whether the status needs the copy, to run on or to go back to.
func secretInUse(c *v1alpha1.ArcadeDBCluster, name string) bool {
	tls, token := []*v1alpha1.TLSStatus{c.Status.TLS}, []*v1alpha1.ClusterTokenStatus{c.Status.ClusterToken}
	if f := c.Status.FullRestart; f != nil {
		tls, token = append(tls, f.PreviousTLS), append(token, f.PreviousToken)
	}
	return slices.ContainsFunc(tls, func(t *v1alpha1.TLSStatus) bool { return t != nil && t.SecretName == name }) ||
		slices.ContainsFunc(token, func(t *v1alpha1.ClusterTokenStatus) bool { return t != nil && t.SecretName == name })
}

func (r *ArcadeDBClusterReconciler) deleteCopy(ctx context.Context, c *v1alpha1.ArcadeDBCluster, name string) error {
	secret := &corev1.Secret{}
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: c.Namespace, Name: name}, secret)
	if err == nil && metav1.IsControlledBy(secret, c) {
		err = r.Delete(ctx, secret, client.Preconditions{UID: &secret.UID})
	}
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete the copy %q, which is not used any more: %w", name, err)
	}
	return nil
}

// missingServiceNames are the names of the client Service that the certificate does not cover. Members do not need them.
func missingServiceNames(c *v1alpha1.ArcadeDBCluster, m *tlsmaterial.Material) []string {
	service := c.Name + "." + c.Namespace + ".svc"
	return slices.DeleteFunc([]string{service, service + ".cluster.local"}, m.Covers)
}

// uncoveredMembers returns why the members from one ordinal up to another cannot join, "" when they can: the others would
// refuse a member that the certificate in use does not cover.
func (r *ArcadeDBClusterReconciler) uncoveredMembers(ctx context.Context, c *v1alpha1.ArcadeDBCluster, from, to int32) (string, error) {
	if t := c.Status.TLS; t == nil || (!t.HTTPS && !t.Replication) {
		return "", nil
	}
	secret, err := readCopy(ctx, r.reader(), c, c.Status.TLS.SecretName)
	var m *tlsmaterial.Material
	if err == nil {
		m, err = tlsmaterial.FromSecret(secret.Data)
		if err != nil {
			err = &copyError{message: fmt.Sprintf("the certificate copy %q cannot be read", c.Status.TLS.SecretName)}
		}
	}
	if isCopyError(err) {
		return err.Error(), nil
	}
	if err != nil {
		return "", err
	}
	var names []string
	for i := from; i < to; i++ {
		names = append(names, slices.DeleteFunc(resources.PodNames(c, i), m.Covers)...)
	}
	if len(names) == 0 {
		return "", nil
	}
	list := strings.Join(names[:min(len(names), namedHosts)], ", ")
	if len(names) > namedHosts {
		list += andMore
	}
	return fmt.Sprintf("the certificate in use does not cover these DNS names of new members: %s; renew it with them", list), nil
}

// reportExpiry publishes when the first certificate that a member runs on expires, and marks the cluster Degraded from two
// weeks before. It is called last: the Upgrading condition shows a paused upgrade as well, and nothing else shows this.
func (r *ArcadeDBClusterReconciler) reportExpiry(c *v1alpha1.ArcadeDBCluster, expiry time.Time) {
	setExpiryMetric(c.Namespace, c.Name, expiry)
	now := r.now()
	if expiry.IsZero() || now.Before(expiry.Add(-expiryWarning)) {
		return
	}
	state := "expires"
	if now.After(expiry) {
		state = "expired"
	}
	msg := fmt.Sprintf("the certificate in use %s on %s, and no renewal has reached every member", state, expiry.UTC().Format(time.RFC3339))
	if cur := meta.FindStatusCondition(c.Status.Conditions, v1alpha1.ConditionDegraded); cur != nil && cur.Status == metav1.ConditionTrue {
		msg += "; also " + cur.Reason + ": " + cur.Message
	}
	setScaleDegraded(c, reasonCertificateExpiring, msg)
}
