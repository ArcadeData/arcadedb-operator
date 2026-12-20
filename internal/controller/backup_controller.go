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
	"errors"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/resources"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

const kindBackup = "ArcadeDBBackup"

// ArcadeDBBackupReconciler runs ArcadeDBBackup objects.
type ArcadeDBBackupReconciler struct {
	RunReconciler
}

// Least privilege: each verb below has a caller.
// - arcadedbbackups: watched and read; patch adds and removes the finalizer.
// - arcadedbbackups/finalizers update: the owner references of the Jobs and ConfigMaps set blockOwnerDeletion.
// - jobs: watched, created, and deleted to stop a run. configmaps: created, and read when one exists already.
// - pods are listed and the StatefulSet is read with the permissions of the cluster controller; the Secrets of the object store are never read.
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackups,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackups/status,verbs=update
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbbackups/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;create

// Reconcile moves one backup towards its end.
func (r *ArcadeDBBackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	b := &v1alpha1.ArcadeDBBackup{}
	if err := r.APIReader.Get(ctx, req.NamespacedName, b); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return r.reconcileRun(ctx, backupRun{b})
}

// SetupWithManager sets up the controller with the Manager. Status writes do not trigger a reconcile: every waiting
// state asks for its own next look, and a message that changes on each try must not turn into a loop.
func (r *ArcadeDBBackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ArcadeDBBackup{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&batchv1.Job{}).
		Named("arcadedbbackup").
		Complete(r)
}

// backupRun is an ArcadeDBBackup as a Run.
type backupRun struct {
	b *v1alpha1.ArcadeDBBackup
}

var _ Run = backupRun{}

func (r backupRun) Object() client.Object          { return r.b }
func (r backupRun) Kind() string                   { return kindBackup }
func (r backupRun) ClusterName() string            { return r.b.Spec.ClusterRef }
func (r backupRun) Timeout() time.Duration         { return r.b.Spec.Timeout.Duration }
func (r backupRun) RunStatus() *v1alpha1.RunStatus { return &r.b.Status.RunStatus }
func (r backupRun) location(prefix string) worker.Location {
	return worker.Location{Prefix: prefix, Namespace: r.b.Namespace, Cluster: r.b.Spec.ClusterRef, Run: resources.RunID(r.b.Name, r.b.UID)}
}

// Destination is the one of the backup, or else the default of the cluster.
func (r backupRun) Destination(c *v1alpha1.ArcadeDBCluster) (*v1alpha1.S3Destination, error) {
	switch {
	case r.b.Spec.Destination != nil:
		return r.b.Spec.Destination.DeepCopy(), nil
	case c.Spec.Backup != nil:
		return c.Spec.Backup.Destination.DeepCopy(), nil
	}
	return nil, &runError{reasonNoDestination, "neither the backup nor spec.backup of the cluster has a destination"}
}

// checkVersion returns a *runError when the server is too old for the run or does not say its version.
func checkVersion(ctx context.Context, cl arcade.BackupClient, endpoint string, supported func(version string) error) error {
	version, err := cl.ServerVersion(ctx, endpoint)
	if err != nil {
		return err
	}
	err = supported(version)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, arcade.ErrUnsupported):
		return &runError{reasonServerTooOld, err.Error()}
	}
	return &runError{reasonServerVersionUnknown, err.Error()}
}

// Databases checks the version of the server and returns the explicit list, or every database of the server. A cluster
// without any gets an error: a backup that stored nothing must not read as a success.
func (r backupRun) Databases(ctx context.Context, cl arcade.BackupClient, endpoint string) ([]v1alpha1.DatabaseResult, error) {
	err := checkVersion(ctx, cl, endpoint, arcade.BackupSupported)
	if err != nil {
		return nil, err
	}
	names := r.b.Spec.Databases
	if len(names) == 0 {
		if names, err = cl.ListDatabases(ctx, endpoint); err != nil {
			return nil, err
		}
		if len(names) == 0 {
			return nil, &runError{reasonNoDatabases, "the cluster has no databases: there is nothing to back up"}
		}
	}
	dbs := make([]v1alpha1.DatabaseResult, len(names))
	for i, name := range names {
		dbs[i].Name = name
	}
	return dbs, nil
}

// MayBeLeft names the archive the worker did not delete from the database pod.
func (r backupRun) MayBeLeft() string {
	return "; an archive of this run may be left on the database pods"
}

// WorkerConfig is what the Jobs of this backup share.
func (r backupRun) WorkerConfig() worker.Config {
	return worker.Config{Mode: worker.ModeBackup, BackupName: r.b.Name, Location: r.location(r.b.Status.Destination.Prefix)}
}
