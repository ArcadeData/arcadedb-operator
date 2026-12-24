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
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/replacement"
)

// nextRun decides which of the Pending runs of a cluster goes next: the oldest, then the first by name.
func nextRun(pending []Run) Run {
	if len(pending) == 0 {
		return nil
	}
	return slices.MinFunc(pending, func(a, b Run) int {
		return cmp.Or(a.Object().GetCreationTimestamp().Compare(b.Object().GetCreationTimestamp().Time),
			strings.Compare(a.Object().GetName(), b.Object().GetName()))
	})
}

// pendingRuns returns the runs of the cluster that did not start yet, also those no reconcile has seen. A restore whose
// backup is not finished is not among them: it may wait for hours, and even for one of the runs it would hold back.
func (r *RunReconciler) pendingRuns(ctx context.Context, c *v1alpha1.ArcadeDBCluster) ([]Run, error) {
	backups := &v1alpha1.ArcadeDBBackupList{}
	if err := r.APIReader.List(ctx, backups, client.InNamespace(c.Namespace)); err != nil {
		return nil, fmt.Errorf("list backups: %w", err)
	}
	restores := &v1alpha1.ArcadeDBRestoreList{}
	if err := r.APIReader.List(ctx, restores, client.InNamespace(c.Namespace)); err != nil {
		return nil, fmt.Errorf("list restores: %w", err)
	}
	var runs []Run
	add := func(run Run) {
		phase := run.RunStatus().Phase
		if run.ClusterName() == c.Name && run.Object().GetDeletionTimestamp().IsZero() && (phase == "" || phase == v1alpha1.PhasePending) {
			runs = append(runs, run)
		}
	}
	finished := map[string]bool{}
	for i := range backups.Items {
		b := &backups.Items[i]
		finished[b.Name] = runFinished(b.Status.Phase)
		add(backupRun{b})
	}
	for i := range restores.Items {
		rs := &restores.Items[i]
		if ref := rs.Spec.Source.BackupRef; ref == "" || finished[ref] {
			add(restoreRun{r: rs})
		}
	}
	return runs, nil
}

// blocked returns why ref may not hold the claim on the cluster now, or "". This is the only place that decides it. The backup
// before an upgrade waits for a lost member, as the upgrade does: it is the newest state before it. When the StatefulSet waits for
// its token nothing can replace the member.
func (r *RunReconciler) blocked(c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) (reason, msg string) {
	if c.Status.ActiveRun == nil && ownBackup(c, ref) && !waitsForLostToken(&c.Status) &&
		replacement.Engaged(&c.Status, r.Now(), stepTimeout(c)) {
		return reasonWaitingForNodeReplacement, "waiting for " + waitsForNodeReplacement
	}
	return runBlocked(c, ref)
}

// runBlocked returns why ref may not hold the claim on the cluster now, or "": another run holds it, pods are being
// removed, upgraded or restarted all at once, or such a change waits for the run before this one and goes first, so that a queue of runs cannot
// hold it up. A paused upgrade restarts nothing, so it does not block, and neither does an upgrade or a scale-down while the
// StatefulSet waits for its token: see waitForLostToken. The backup before an upgrade goes ahead of both the
// upgrade and every other run. Only blocked calls it, with what takes a clock to decide.
func runBlocked(c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) (reason, msg string) {
	still := waitsForLostToken(&c.Status)
	switch {
	case c.Status.ActiveRun != nil && *c.Status.ActiveRun != ref:
		return reasonWaitingForRun, "waiting for " + describeRun(c.Status.ActiveRun) + " to finish"
	case c.Status.ActiveRun != nil:
		// ref holds the claim already: what waits, waits for it.
		return "", ""
	case c.Status.ScaleDown != nil && !still:
		return reasonWaitingForScaleDown, "waiting for the scale-down of the cluster to finish"
	case c.Status.Upgrade != nil && !paused(c) && !still:
		return reasonWaitingForUpgrade, "waiting for the upgrade of the cluster to finish"
	case restartRuns(c):
		return reasonWaitingForFullRestart, "waiting for the full restart of the cluster to finish"
	case still && (isPreUpgradeBackup(c, ref) || !preUpgradeGoesFirst(c)):
		// No other change goes first, as none can start, and the conditions may be those of before. But the backup before an
		// upgrade stays the newest state before it.
		return "", ""
	case waitsForRun(c, v1alpha1.ConditionProgressing):
		return reasonWaitingForScaleDown, "the scale-down of the cluster goes first"
	case restartWaitsForRun(c):
		return reasonWaitingForFullRestart, "the full restart of the cluster goes first"
	case isPreUpgradeBackup(c, ref):
		// The upgrade waits for this one.
		return "", ""
	case preUpgradeGoesFirst(c):
		return reasonWaitingForUpgrade, "the upgrade of the cluster goes first, with its backup " + c.Status.PreUpgrade.BackupName
	case waitsForRun(c, v1alpha1.ConditionUpgrading):
		return reasonWaitingForUpgrade, "the upgrade of the cluster goes first"
	}
	return "", ""
}

// waitsForRun reports whether the change behind the condition waits for a run. The release of the claim makes the cluster
// controller look again: it starts the change, or gives the condition another reason.
func waitsForRun(c *v1alpha1.ArcadeDBCluster, condition string) bool {
	cond := meta.FindStatusCondition(c.Status.Conditions, condition)
	return cond != nil && cond.Reason == reasonWaitingForRun
}

// claimRun records ref as the active run of the cluster and reports whether ref holds the claim. It is one write from
// the resourceVersion c was read with. An upgrade or a scale-down starts, and a paused upgrade goes on, with such a write
// too, before it touches a pod: of two that decided on the same read, one gets a conflict, and nothing happens twice.
func (r *RunReconciler) claimRun(ctx context.Context, c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) (bool, error) {
	if reason, _ := r.blocked(c, ref); reason != "" {
		return false, nil
	}
	if c.Status.ActiveRun != nil {
		return true, nil
	}
	c.Status.ActiveRun = &ref
	claimedLate(c, ref, metav1.NewTime(r.Now()))
	if err := r.Status().Update(ctx, c); err != nil {
		return false, fmt.Errorf("claim cluster %s: %w", c.Name, err)
	}
	return true, nil
}

// releaseRun gives the claim back if ref holds it. Like claimRun, it fails on a stale read.
func (r *RunReconciler) releaseRun(ctx context.Context, c *v1alpha1.ArcadeDBCluster, ref v1alpha1.RunRef) error {
	if c.Status.ActiveRun == nil || *c.Status.ActiveRun != ref {
		return nil
	}
	c.Status.ActiveRun = nil
	if err := r.Status().Update(ctx, c); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("release cluster %s: %w", c.Name, err)
	}
	return nil
}
