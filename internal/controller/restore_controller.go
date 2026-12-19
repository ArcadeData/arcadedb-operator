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
	"cmp"
	"context"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

const (
	kindRestore = "ArcadeDBRestore"

	reasonWaitingForBackup = "WaitingForBackup"
	reasonBackupNotFound   = "BackupNotFound"
	reasonEmptyBackup      = "EmptyBackup"
	reasonIncompleteBackup = "IncompleteBackup"
	reasonInvalidSource    = "InvalidSource"
)

// ArcadeDBRestoreReconciler runs ArcadeDBRestore objects.
type ArcadeDBRestoreReconciler struct {
	RunReconciler
}

// A restore needs its own object, as a backup does, and reads the backup it names. Everything else is shared with the
// backup controller.
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbrestores,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbrestores/status,verbs=update
// +kubebuilder:rbac:groups=arcadedb.com,resources=arcadedbrestores/finalizers,verbs=update

// Reconcile moves one restore towards its end.
func (r *ArcadeDBRestoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	run := restoreRun{r: &v1alpha1.ArcadeDBRestore{}}
	if err := r.APIReader.Get(ctx, req.NamespacedName, run.r); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// Once the restore has started, its status has all it took from the backup, which may be deleted then.
	if ref := run.r.Spec.Source.BackupRef; ref != "" && run.r.Status.StartTime == nil {
		b := &v1alpha1.ArcadeDBBackup{}
		err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: ref}, b)
		switch {
		case err == nil:
			run.backup = b
		case !apierrors.IsNotFound(err):
			return ctrl.Result{}, fmt.Errorf("get backup %s: %w", ref, err)
		}
	}
	return r.reconcileRun(ctx, run)
}

// SetupWithManager sets up the controller with the Manager, like the one of the backups.
func (r *ArcadeDBRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.ArcadeDBRestore{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&batchv1.Job{}).
		Named("arcadedbrestore").
		Complete(r)
}

// restoreRun is an ArcadeDBRestore as a Run.
type restoreRun struct {
	r *v1alpha1.ArcadeDBRestore
	// backup is the one source.backupRef names, nil when there is none. Only Destination and the start of the run need it.
	backup *v1alpha1.ArcadeDBBackup
}

var _ Run = restoreRun{}

func (r restoreRun) Object() client.Object          { return r.r }
func (r restoreRun) Kind() string                   { return kindRestore }
func (r restoreRun) ClusterName() string            { return r.r.Spec.ClusterRef }
func (r restoreRun) Timeout() time.Duration         { return r.r.Spec.Timeout.Duration }
func (r restoreRun) RunStatus() *v1alpha1.RunStatus { return &r.r.Status.RunStatus }
func (r restoreRun) whole() bool                    { return len(r.r.Spec.Databases) == 0 }

// Destination is the bucket of the source. A backup that is not finished is waited for. One that is incomplete can only
// be restored with a list of databases: without one the user expects all of them.
func (r restoreRun) Destination(*v1alpha1.ArcadeDBCluster) (*v1alpha1.S3Destination, error) {
	if s3 := r.r.Spec.Source.S3; s3 != nil {
		if strings.Trim(s3.Path, "/") == "" {
			return nil, &runError{reasonInvalidSource, fmt.Sprintf("the path %q of the source is empty", s3.Path)}
		}
		return s3.S3Destination.DeepCopy(), nil
	}
	name := r.r.Spec.Source.BackupRef
	if r.backup == nil {
		return nil, &runError{reasonBackupNotFound, fmt.Sprintf("backup %s does not exist; source.s3 restores an archive without its backup object", name)}
	}
	st := &r.backup.Status
	switch {
	case !runFinished(st.Phase):
		return nil, &runWait{reasonWaitingForBackup, fmt.Sprintf("waiting for backup %s to finish", name)}
	case st.Destination == nil || st.Location == "":
		return nil, &runError{reasonEmptyBackup, fmt.Sprintf("backup %s ended before it started to store anything", name)}
	case st.Phase != v1alpha1.PhaseSucceeded && r.whole():
		msg := fmt.Sprintf("backup %s is %s; list the databases to restore in spec.databases", name, st.Phase)
		var missing []string
		for _, d := range st.Databases {
			if d.Result != v1alpha1.ResultSucceeded {
				missing = append(missing, d.Name)
			}
		}
		if len(missing) > 0 {
			msg += ". It does not have: " + strings.Join(missing, ", ")
		}
		return nil, &runError{reasonIncompleteBackup, msg}
	}
	return st.Destination.DeepCopy(), nil
}

// Databases checks the version of the server and returns the list of the spec. There is none for a whole backup: run.json
// has it, in a bucket the operator has no credentials for.
func (r restoreRun) Databases(ctx context.Context, cl arcade.BackupClient, endpoint string) ([]v1alpha1.DatabaseResult, error) {
	if err := checkVersion(ctx, cl, endpoint, arcade.RestoreSupported); err != nil {
		return nil, err
	}
	dbs := make([]v1alpha1.DatabaseResult, len(r.r.Spec.Databases))
	for i, db := range r.r.Spec.Databases {
		dbs[i] = v1alpha1.DatabaseResult{Name: db.Name, TargetName: cmp.Or(db.TargetName, db.Name)}
	}
	return dbs, nil
}

// WorkerConfig is what the Jobs of this restore share.
func (r restoreRun) WorkerConfig() worker.Config {
	return worker.Config{Mode: worker.ModeRestore, Location: worker.Location{Prefix: r.path()}, Whole: r.whole()}
}

// path is the key prefix of the backup: from the status of the restore once it has started, before that from the source.
func (r restoreRun) path() string {
	st := &r.r.Status.RunStatus
	switch {
	case st.Location != "":
		return strings.TrimPrefix(st.Location, locationURL(st.Destination.Bucket, ""))
	case r.r.Spec.Source.S3 != nil:
		return r.r.Spec.Source.S3.Path
	case r.backup != nil && r.backup.Status.Destination != nil:
		return strings.TrimPrefix(r.backup.Status.Location, locationURL(r.backup.Status.Destination.Bucket, ""))
	}
	return ""
}

// MayBeLeft says what a worker that is gone cannot stop: the server goes on with a restore without its client.
func (r restoreRun) MayBeLeft() string {
	return "; the server may still finish a restore that this run had started"
}
