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

	appsv1 "k8s.io/api/apps/v1"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

// reconcileScale is filled by Task 6 (scale-down and scale-up state machine).
func (r *ArcadeDBClusterReconciler) reconcileScale(_ context.Context, _ *v1alpha1.ArcadeDBCluster, _ *appsv1.StatefulSet) (done bool, err error) {
	return true, nil
}
