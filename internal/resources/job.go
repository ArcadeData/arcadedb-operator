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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/objectstore"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

const (
	// WorkerContainerName is the container of a worker pod; its termination message is the report.
	WorkerContainerName = "worker"
	// RootUser is the ArcadeDB user the operator and the workers log in as.
	RootUser = "root"
	// RunUIDLabel, on the Jobs of a run and their pods, holds the uid of the run.
	RunUIDLabel = "arcadedb.com/run-uid"
	// JobLabel, on a worker pod, holds the name of its Job.
	JobLabel = "arcadedb.com/job"

	// StopMargin is the time a worker gets after its deadline to clean up and report. The operator stops a Job that is
	// still there after it.
	StopMargin = time.Minute
	// JobMargin is how long after the deadline Kubernetes stops the Job. It is the last resort for an operator that is not
	// running, so it comes after StopMargin. From then on the operator waits for no pod of the run either.
	JobMargin = 2 * StopMargin

	workerGraceSeconds = int64(60)
	// workerID is the uid and gid the operator image runs as (see the Dockerfile).
	workerID = int64(65532)

	workerConfigDir   = "/etc/arcadedb-worker/config"
	workerConfigFile  = "config.json"
	workerPasswordDir = "/etc/arcadedb-worker/password"
	workerS3Dir       = "/etc/arcadedb-worker/s3"

	maxNameLength = 63
	shortUID      = 8
)

// RunInfo is what the Jobs of a backup or restore are built from.
type RunInfo struct {
	// Owner is the run, and Kind its kind. The Jobs and ConfigMaps belong to it and go with it.
	Owner metav1.Object
	Kind  string
	// PasswordSecret is the Secret with the root password of the cluster.
	PasswordSecret string
	Destination    v1alpha1.S3Destination
	// Worker is the configuration the Jobs of the run share. WorkerJob fills in the part of the Job and the mounted files.
	Worker worker.Config
	// Now is the time the Job is created.
	Now time.Time
}

// RunID names a run in the object store: the uid keeps a re-created run of the same name apart.
func RunID(name string, uid types.UID) string {
	return name + "-" + string(uid[:min(len(uid), shortUID)])
}

// JobName is the name of the Job with the given index, and of its ConfigMap. It depends on the run only, so that a
// restarted operator finds what it created. The name of the run is shortened where needed, never the rest. Dots are
// replaced, because the name is also a host name.
func JobName(run string, uid types.UID, index int) string {
	suffix := RunID("", uid) + fmt.Sprintf("-%d", index)
	base := strings.ReplaceAll(run, ".", "-")
	base = base[:min(len(base), maxNameLength-len(suffix))]
	return strings.TrimRight(base, "-") + suffix
}

// WorkerJob renders the Job that processes up to worker.MaxDatabases databases of a run, and the ConfigMap it reads.
// Neither holds a secret: the pod mounts the Secrets as files.
func WorkerJob(run RunInfo, index int, image string) (*batchv1.Job, *corev1.ConfigMap) {
	name := JobName(run.Owner.GetName(), run.Owner.GetUID(), index)
	meta := metav1.ObjectMeta{
		Name: name, Namespace: run.Owner.GetNamespace(), Labels: workerLabels(run, name),
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(run.Owner, v1alpha1.SchemeGroupVersion.WithKind(run.Kind))},
	}

	mounts := []corev1.VolumeMount{
		{Name: "config", MountPath: workerConfigDir, ReadOnly: true},
		{Name: "password", MountPath: workerPasswordDir, ReadOnly: true},
	}
	mode, yes, no := int32(0o440), true, false
	volumes := []corev1.Volume{
		{Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: name},
		}}},
		{Name: "password", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: run.PasswordSecret, DefaultMode: &mode,
			Items: []corev1.KeyToPath{{Key: RootPasswordKey, Path: RootPasswordKey}},
		}}},
	}

	cfg := run.Worker
	cfg.User, cfg.PasswordFile = RootUser, workerPasswordDir+"/"+RootPasswordKey
	cfg.Offset, cfg.Limit = index*worker.MaxDatabases, worker.MaxDatabases
	cfg.S3 = objectstore.Config{
		Bucket: run.Destination.Bucket, Region: run.Destination.Region,
		Endpoint: run.Destination.Endpoint, ForcePathStyle: run.Destination.ForcePathStyle,
	}
	if secret := run.Destination.CredentialsSecretRef; secret != "" {
		cfg.S3.CredentialsDir = workerS3Dir
		mounts = append(mounts, corev1.VolumeMount{Name: "s3", MountPath: workerS3Dir, ReadOnly: true})
		volumes = append(volumes, corev1.Volume{Name: "s3", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
			DefaultMode: &mode,
			Sources: []corev1.VolumeProjection{
				secretKeys(secret, false, "accessKeyId", "secretAccessKey"),
				secretKeys(secret, true, "sessionToken"),
			},
		}}})
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		panic(err) // strings, numbers and a time
	}

	var backoff int32
	grace, id := workerGraceSeconds, workerID
	deadline := int64(math.Ceil((cfg.Deadline.Sub(run.Now) + JobMargin).Seconds()))
	job := &batchv1.Job{
		ObjectMeta: meta,
		Spec: batchv1.JobSpec{
			BackoffLimit:          &backoff,
			ActiveDeadlineSeconds: &deadline,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: workerLabels(run, name)},
				Spec: corev1.PodSpec{
					RestartPolicy:                 corev1.RestartPolicyNever,
					TerminationGracePeriodSeconds: &grace,
					AutomountServiceAccountToken:  &no,
					ServiceAccountName:            run.Destination.ServiceAccountName,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: &yes, RunAsUser: &id, RunAsGroup: &id, FSGroup: &id,
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:            WorkerContainerName,
						Image:           image,
						Args:            []string{"worker"},
						Env:             []corev1.EnvVar{{Name: worker.ConfigEnv, Value: workerConfigDir + "/" + workerConfigFile}},
						VolumeMounts:    mounts,
						SecurityContext: containerSecurityContext(),
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("128Mi")},
							// One part of an upload is in memory: about 600 MiB for the largest archive S3 takes.
							Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
						},
					}},
					Volumes: volumes,
				},
			},
		},
	}
	return job, &corev1.ConfigMap{ObjectMeta: *meta.DeepCopy(), Immutable: &yes, Data: map[string]string{workerConfigFile: string(data)}}
}

// NameConfigByContent gives the ConfigMap of a Job a name that depends on its content, for when the usual one is taken by
// another content.
func NameConfigByContent(job *batchv1.Job, cm *corev1.ConfigMap) {
	hash := sha256.Sum256([]byte(cm.Data[workerConfigFile]))
	cm.Name += "-" + hex.EncodeToString(hash[:])[:10]
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.ConfigMap != nil {
			v.ConfigMap.Name = cm.Name
		}
	}
}

// workerLabels must not match SelectorLabels: the Services and the StatefulSet of the cluster would take the pod for a
// member.
func workerLabels(run RunInfo, job string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "arcadedb-worker",
		"app.kubernetes.io/managed-by": "arcadedb-operator",
		RunUIDLabel:                    string(run.Owner.GetUID()),
		JobLabel:                       job,
	}
}

// secretKeys projects keys of a Secret to files of the same name. Optional keys may be missing.
func secretKeys(secret string, optional bool, keys ...string) corev1.VolumeProjection {
	items := make([]corev1.KeyToPath, len(keys))
	for i, k := range keys {
		items[i] = corev1.KeyToPath{Key: k, Path: k}
	}
	p := &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: secret}, Items: items}
	if optional {
		p.Optional = &optional
	}
	return corev1.VolumeProjection{Secret: p}
}
