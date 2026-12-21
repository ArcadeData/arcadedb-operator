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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/worker"
)

const (
	runUID      = "0a1b2c3d-1111-2222-3333-444455556666"
	workerImage = "example.com/operator:1"
)

var jobNow = time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

func runInfo(databases int) RunInfo {
	names := make([]string, databases)
	for i := range names {
		names[i] = fmt.Sprintf("db%02d", i)
	}
	owner := &v1alpha1.ArcadeDBBackup{ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: "ns", UID: runUID}}
	return RunInfo{
		Owner: owner, Kind: "ArcadeDBBackup",
		PasswordSecret: "root-secret",
		Destination: v1alpha1.S3Destination{
			Bucket: "b", Prefix: "p", Region: "eu", Endpoint: "http://s3", ForcePathStyle: true, CredentialsSecretRef: "s3-secret",
		},
		Worker: worker.Config{
			Mode: worker.ModeBackup, Members: map[string]string{"db-0": "http://db-0"}, BackupName: "nightly",
			Location:  worker.Location{Prefix: "p", Namespace: "ns", Cluster: "db", Run: RunID("nightly", runUID)},
			Databases: names, Deadline: jobNow.Add(time.Hour),
		},
		Now: jobNow,
	}
}

func volume(pod corev1.PodSpec, path string) *corev1.Volume {
	for _, m := range pod.Containers[0].VolumeMounts {
		if m.MountPath != path {
			continue
		}
		for i := range pod.Volumes {
			if pod.Volumes[i].Name == m.Name {
				return &pod.Volumes[i]
			}
		}
	}
	return nil
}

func TestWorkerJobNamesAndOwner(t *testing.T) {
	g := NewWithT(t)
	job, cm := WorkerJob(runInfo(25), 2, workerImage)
	g.Expect(job.Name).To(Equal("nightly-0a1b2c3d-2"))
	g.Expect(cm.Name).To(Equal(job.Name))
	for _, o := range []metav1.Object{job, cm} {
		g.Expect(o.GetNamespace()).To(Equal("ns"))
		ref := metav1.GetControllerOf(o)
		g.Expect(ref).NotTo(BeNil())
		g.Expect(ref.APIVersion).To(Equal("arcadedb.com/v1alpha1"))
		g.Expect(ref.Kind).To(Equal("ArcadeDBBackup"))
		g.Expect(string(ref.UID)).To(Equal(runUID))
	}
	again, _ := WorkerJob(runInfo(25), 2, workerImage)
	g.Expect(again).To(Equal(job))
}

func TestJobNameIsAlwaysALabelValueAndKeepsTheUID(t *testing.T) {
	g := NewWithT(t)
	for _, name := range []string{"a", "with.dots.in-it", strings.Repeat("a", 253), strings.Repeat("a", 49) + ".-" + strings.Repeat("b", 60)} {
		for _, index := range []int{0, 7, 1234} {
			got := JobName(name, runUID, index)
			g.Expect(validation.IsDNS1123Label(got)).To(BeEmpty(), got)
			g.Expect(got).To(HaveSuffix(fmt.Sprintf("-0a1b2c3d-%d", index)))
		}
	}
	g.Expect(RunID("with.dots", runUID)).To(Equal("with.dots-0a1b2c3d"))
}

func TestWorkerJobConfigIsOneTheWorkerAccepts(t *testing.T) {
	g := NewWithT(t)
	_, cm := WorkerJob(runInfo(25), 2, workerImage)
	path := filepath.Join(t.TempDir(), "config.json")
	g.Expect(cm.Data).To(HaveLen(1))
	for _, v := range cm.Data {
		g.Expect(os.WriteFile(path, []byte(v), 0o600)).To(Succeed())
	}
	cfg, err := worker.LoadConfig(path)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cfg.Offset).To(Equal(20))
	g.Expect(cfg.Limit).To(Equal(worker.MaxDatabases))
	g.Expect(cfg.Databases).To(HaveLen(25))
	g.Expect(cfg.User).To(Equal("root"))
	g.Expect(cfg.Deadline).To(BeTemporally("==", jobNow.Add(time.Hour)))
	g.Expect(cfg.S3.Bucket).To(Equal("b"))
	g.Expect(cfg.S3.Region).To(Equal("eu"))
	g.Expect(cfg.S3.Endpoint).To(Equal("http://s3"))
	g.Expect(cfg.S3.ForcePathStyle).To(BeTrue())
	g.Expect(cm.Immutable).To(HaveValue(BeTrue()))
}

func TestWorkerJobEndsAfterTheWorkerStoppedItself(t *testing.T) {
	g := NewWithT(t)
	job, _ := WorkerJob(runInfo(1), 0, workerImage)
	pod := job.Spec.Template.Spec
	end := jobNow.Add(time.Duration(*job.Spec.ActiveDeadlineSeconds) * time.Second)
	g.Expect(end).To(BeTemporally(">=", jobNow.Add(time.Hour+StopMargin)))
	g.Expect(StopMargin).To(BeNumerically(">=", time.Minute))
	g.Expect(pod.TerminationGracePeriodSeconds).To(HaveValue(BeEquivalentTo(60)))
	g.Expect(job.Spec.BackoffLimit).To(HaveValue(BeEquivalentTo(0)))
	g.Expect(pod.RestartPolicy).To(Equal(corev1.RestartPolicyNever))
	g.Expect(job.Spec.TTLSecondsAfterFinished).To(BeNil())

	info := runInfo(1)
	info.Now = jobNow.Add(500 * time.Millisecond)
	later, _ := WorkerJob(info, 0, workerImage)
	end = info.Now.Add(time.Duration(*later.Spec.ActiveDeadlineSeconds) * time.Second)
	g.Expect(end).To(BeTemporally(">=", jobNow.Add(time.Hour+StopMargin)), "a fraction of a second is rounded up")
}

func TestWorkerJobPodIsRestricted(t *testing.T) {
	g := NewWithT(t)
	job, _ := WorkerJob(runInfo(1), 0, workerImage)
	pod := job.Spec.Template.Spec
	g.Expect(pod.AutomountServiceAccountToken).To(HaveValue(BeFalse()))
	g.Expect(pod.ServiceAccountName).To(BeEmpty())
	g.Expect(pod.SecurityContext.RunAsNonRoot).To(HaveValue(BeTrue()))
	g.Expect(pod.SecurityContext.SeccompProfile.Type).To(Equal(corev1.SeccompProfileTypeRuntimeDefault))
	g.Expect(pod.Containers).To(HaveLen(1))
	c := pod.Containers[0]
	g.Expect(c.Name).To(Equal(WorkerContainerName))
	g.Expect(c.Image).To(Equal(workerImage))
	g.Expect(c.Command).To(BeEmpty())
	g.Expect(c.Args).To(Equal([]string{"worker"}))
	g.Expect(c.SecurityContext.AllowPrivilegeEscalation).To(HaveValue(BeFalse()))
	g.Expect(c.SecurityContext.ReadOnlyRootFilesystem).To(HaveValue(BeTrue()))
	g.Expect(c.SecurityContext.Capabilities.Drop).To(ConsistOf(corev1.Capability("ALL")))
	g.Expect(c.Resources.Requests.Memory().String()).To(Equal("128Mi"))
	g.Expect(c.Resources.Limits.Memory().String()).To(Equal("1Gi"))

	// The pod must never be selected as a member of the cluster.
	set := labels.Set(job.Spec.Template.Labels)
	c1 := &v1alpha1.ArcadeDBCluster{ObjectMeta: metav1.ObjectMeta{Name: "db"}}
	g.Expect(labels.SelectorFromSet(SelectorLabels(c1)).Matches(set)).To(BeFalse())
	g.Expect(set).To(HaveKeyWithValue(RunUIDLabel, runUID))
	g.Expect(set).To(HaveKeyWithValue(JobLabel, job.Name))
	g.Expect(job.Labels).To(HaveKeyWithValue(RunUIDLabel, runUID))
}

func TestWorkerJobMountsTheSecretsAsFiles(t *testing.T) {
	g := NewWithT(t)
	job, cm := WorkerJob(runInfo(1), 0, workerImage)
	pod := job.Spec.Template.Spec
	var cfg worker.Config
	g.Expect(json.Unmarshal([]byte(cm.Data[workerConfigFile]), &cfg)).To(Succeed())

	password := volume(pod, filepath.Dir(cfg.PasswordFile))
	g.Expect(password).NotTo(BeNil())
	g.Expect(password.Secret.SecretName).To(Equal("root-secret"))
	g.Expect(password.Secret.Items).To(Equal([]corev1.KeyToPath{{Key: RootPasswordKey, Path: filepath.Base(cfg.PasswordFile)}}))

	s3 := volume(pod, cfg.S3.CredentialsDir)
	g.Expect(s3).NotTo(BeNil())
	var required, optional []string
	for _, src := range s3.Projected.Sources {
		g.Expect(src.Secret.Name).To(Equal("s3-secret"))
		for _, it := range src.Secret.Items {
			g.Expect(it.Path).To(Equal(it.Key))
			if src.Secret.Optional != nil && *src.Secret.Optional {
				optional = append(optional, it.Key)
			} else {
				required = append(required, it.Key)
			}
		}
	}
	g.Expect(required).To(ConsistOf("accessKeyId", "secretAccessKey"))
	g.Expect(optional).To(ConsistOf("sessionToken"), "a Secret without it must still mount")

	env := pod.Containers[0].Env
	g.Expect(env).To(HaveLen(1), "only the path of the configuration")
	g.Expect(env[0].Name).To(Equal(worker.ConfigEnv))
	g.Expect(volume(pod, filepath.Dir(env[0].Value)).ConfigMap.Name).To(Equal(cm.Name))
	for _, m := range pod.Containers[0].VolumeMounts {
		g.Expect(m.ReadOnly).To(BeTrue(), m.Name)
	}
}

func TestWorkerJobWithAServiceAccountHasNoCredentialFiles(t *testing.T) {
	g := NewWithT(t)
	info := runInfo(1)
	info.Destination.CredentialsSecretRef, info.Destination.ServiceAccountName = "", "backup-sa"
	job, cm := WorkerJob(info, 0, workerImage)
	pod := job.Spec.Template.Spec
	g.Expect(pod.ServiceAccountName).To(Equal("backup-sa"))
	g.Expect(pod.AutomountServiceAccountToken).To(HaveValue(BeFalse()))
	for _, v := range pod.Volumes {
		g.Expect(v.Projected).To(BeNil())
	}
	var cfg worker.Config
	g.Expect(json.Unmarshal([]byte(cm.Data[workerConfigFile]), &cfg)).To(Succeed())
	g.Expect(cfg.S3.CredentialsDir).To(BeEmpty())
}

func TestBackupSettingLeavesThePodTemplateAlone(t *testing.T) {
	g := NewWithT(t)
	before, err := json.Marshal(StatefulSet(cluster(3), Settings{}).Spec.Template)
	g.Expect(err).NotTo(HaveOccurred())
	c := cluster(3)
	c.Spec.Backup = &v1alpha1.BackupDefaults{Destination: v1alpha1.S3Destination{Bucket: "b", CredentialsSecretRef: "s3"}}
	after, err := json.Marshal(StatefulSet(c, Settings{}).Spec.Template)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(string(after)).To(Equal(string(before)))
}
