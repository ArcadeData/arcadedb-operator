//go:build e2e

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

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/arcade"
)

// The S3 store of test/e2e/s3.yaml, which has the same keys.
const (
	s3Namespace      = "e2e-s3"
	s3Endpoint       = "http://seaweedfs." + s3Namespace + ".svc:8333"
	s3Port           = 8333
	s3Bucket         = "arcadedb-backups"
	s3AdminID        = "e2e-admin-id"
	s3AdminSecret    = "e2e-admin-fake-secret-value"
	s3OperatorID     = "e2e-operator-id"
	s3OperatorSecret = "e2e-operator-fake-secret-value"
	// The identity that may write run.json and no archive.
	s3NoArchiveID     = "e2e-no-archive-id"
	s3NoArchiveSecret = "e2e-no-archive-fake-secret-value"
	// s3WrongSecret belongs to no identity.
	s3WrongSecret = "e2e-this-is-not-the-secret"
	// s3SecretName is the Secret with the keys of the operator, in the namespace of each test.
	s3SecretName = "s3-credentials"
	s3Prefix     = "e2e"
)

const (
	workerSelector = "app.kubernetes.io/name=arcadedb-worker"
	// memberSelector selects the member pods, by the label resources.SelectorLabels gives them.
	memberSelector = "app.kubernetes.io/name=arcadedb"
	recordType     = "Rec"
	commandKey     = "command"
	// runTimeout bounds the wait for a backup or a restore of a test, not the run itself.
	runTimeout = 5 * time.Minute
)

// destination is the test bucket, with the keys in the Secret s3SecretName.
func destination() v1alpha1.S3Destination {
	return v1alpha1.S3Destination{
		Bucket: s3Bucket, Prefix: s3Prefix, Region: "us-east-1", Endpoint: s3Endpoint, ForcePathStyle: true,
		CredentialsSecretRef: s3SecretName,
	}
}

// fetchesLocalURLs lets the servers restore from the store of the tests, which has a private address.
func fetchesLocalURLs(spec *v1alpha1.ArcadeDBClusterSpec) {
	spec.HA.ExtraArgs = append(spec.HA.ExtraArgs, "-Darcadedb.server.restoreImportAllowLocalUrls=true")
}

// setS3Secret creates or changes the Secret with the keys of the operator. Only the right secret gives access.
func setS3Secret(t *testing.T, ns, secret string) {
	t.Helper()
	setS3Keys(t, ns, s3OperatorID, secret)
}

func setS3Keys(t *testing.T, ns, id, secret string) {
	t.Helper()
	obj := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: s3SecretName}}
	if err := k8s.Delete(context.Background(), obj); client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	obj = &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: s3SecretName},
		StringData: map[string]string{"accessKeyId": id, "secretAccessKey": secret},
	}
	if err := k8s.Create(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

// store looks into the test bucket, as its owner.
type store struct {
	t  *testing.T
	pf *portForward
	s3 *s3.Client
}

// enforcesPolicy checks that the store refuses the operator what its policy does not allow, which the README says is
// everything else. Otherwise the tests would not prove that the policy is enough.
func (s *store) enforcesPolicy(key string) {
	s.t.Helper()
	_, err := s3Client(s.pf, s3OperatorID, s3OperatorSecret).DeleteObject(context.Background(),
		&s3.DeleteObjectInput{Bucket: aws.String(s3Bucket), Key: &key})
	if apiErr, ok := errors.AsType[smithy.APIError](err); !ok || apiErr.ErrorCode() != "AccessDenied" {
		s.t.Errorf("the keys of the operator may delete %s (error %v)", key, err)
	}
}

// s3Client returns a client with the given keys for the store behind pf.
func s3Client(pf *portForward, id, secret string) *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint: aws.String(pf.url()), UsePathStyle: true, Region: "us-east-1",
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: id, SecretAccessKey: secret}, nil
		}),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
}

// openStore connects to the store, creates the bucket if it is not there, and aborts the uploads that an earlier test
// or run left in it. A test calls it before it starts a backup, and the tests do not run in parallel, so none is
// in use, except by a schedule in a namespace that E2E_KEEP_NAMESPACES keeps: then they stay.
func openStore(t *testing.T) *store {
	t.Helper()
	pf := startPortForwardTo(t, s3Namespace, "svc/seaweedfs", s3Port)
	t.Cleanup(pf.stop)
	s := &store{t: t, pf: pf, s3: s3Client(pf, s3AdminID, s3AdminSecret)}
	err := retry(time.Minute, func() error {
		_, err := s.s3.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(s3Bucket)})
		if _, ok := errors.AsType[*types.BucketAlreadyOwnedByYou](err); ok {
			return nil
		}
		if _, ok := errors.AsType[*types.BucketAlreadyExists](err); ok {
			return nil
		}
		return err
	})
	if err != nil {
		t.Fatalf("create bucket %s: %v", s3Bucket, err)
	}
	if os.Getenv("E2E_KEEP_NAMESPACES") != "true" {
		s.abortUploads()
	}
	return s
}

// abortUploads aborts every multipart upload in the test bucket.
func (s *store) abortUploads() {
	s.t.Helper()
	for _, u := range s.uploads("") {
		_, err := s.s3.AbortMultipartUpload(context.Background(),
			&s3.AbortMultipartUploadInput{Bucket: aws.String(s3Bucket), Key: u.Key, UploadId: u.UploadId})
		if apiErr, ok := errors.AsType[smithy.APIError](err); err != nil && (!ok || apiErr.ErrorCode() != "NoSuchUpload") {
			s.t.Fatalf("abort the multipart upload of %s: %v", aws.ToString(u.Key), err)
		}
		s.t.Logf("aborted the multipart upload of %s, left by an earlier test", aws.ToString(u.Key))
	}
}

// uploads lists the multipart uploads under prefix that are neither completed nor aborted.
func (s *store) uploads(prefix string) []types.MultipartUpload {
	s.t.Helper()
	var uploads []types.MultipartUpload
	pages := s3.NewListMultipartUploadsPaginator(s.s3,
		&s3.ListMultipartUploadsInput{Bucket: aws.String(s3Bucket), Prefix: &prefix})
	for pages.HasMorePages() {
		page, err := pages.NextPage(context.Background())
		if err != nil {
			s.t.Fatalf("list the multipart uploads: %v", err)
		}
		uploads = append(uploads, page.Uploads...)
	}
	return uploads
}

// keys lists the objects under prefix.
func (s *store) keys(prefix string) []string {
	s.t.Helper()
	var keys []string
	pages := s3.NewListObjectsV2Paginator(s.s3, &s3.ListObjectsV2Input{Bucket: aws.String(s3Bucket), Prefix: &prefix})
	for pages.HasMorePages() {
		page, err := pages.NextPage(context.Background())
		if err != nil {
			s.t.Fatalf("list the bucket: %v", err)
		}
		for _, o := range page.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
	}
	return keys
}

func (s *store) get(key string) []byte {
	s.t.Helper()
	out, err := s.s3.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(s3Bucket), Key: &key})
	if err != nil {
		s.t.Fatalf("get %s: %v", key, err)
	}
	defer func() { _ = out.Body.Close() }()
	body, err := io.ReadAll(out.Body)
	if err != nil {
		s.t.Fatalf("read %s: %v", key, err)
	}
	return body
}

func (s *store) put(key string, body []byte) {
	s.t.Helper()
	_, err := s.s3.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(s3Bucket), Key: &key, Body: bytes.NewReader(body),
	})
	if err != nil {
		s.t.Fatalf("put %s: %v", key, err)
	}
}

func (s *store) remove(key string) {
	s.t.Helper()
	_, err := s.s3.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(s3Bucket), Key: &key})
	if err != nil {
		s.t.Fatalf("delete %s: %v", key, err)
	}
}

// noUnfinishedUploads checks that every multipart upload under prefix was completed or aborted.
func (s *store) noUnfinishedUploads(prefix string) {
	s.t.Helper()
	for _, u := range s.uploads(prefix) {
		s.t.Errorf("the multipart upload of %s was neither completed nor aborted", aws.ToString(u.Key))
	}
}

// holds checks that the bucket has every archive that the status of a backup names, with that size and digest.
func (s *store) holds(st *v1alpha1.RunStatus) {
	s.t.Helper()
	for _, db := range st.Databases {
		if db.Result != v1alpha1.ResultSucceeded {
			continue
		}
		body := s.get(db.Key)
		sum := sha256.Sum256(body)
		if int64(len(body)) != db.Size || hex.EncodeToString(sum[:]) != db.SHA256 || db.Size == 0 {
			s.t.Errorf("%s has %d bytes and SHA-256 %x, the status says %d and %s", db.Key, len(body), sum, db.Size, db.SHA256)
		}
	}
	s.noUnfinishedUploads(locationPath(st))
}

// locationPath is the key prefix of a run.
func locationPath(st *v1alpha1.RunStatus) string {
	return strings.TrimPrefix(st.Location, "s3://"+s3Bucket+"/")
}

// request sends body, JSON encoded, to a server as root and decodes the answer into out, unless that is nil.
func request(base, path string, body map[string]any, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, base+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.SetBasicAuth("root", rootPassword)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: time.Minute}).Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, answer[:min(len(answer), 500)])
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(answer, out)
}

// createDatabase creates a database on the leader with the given number of records. Each has payload random bytes,
// which hardly compress, so that payload times records is near the size of the archive.
func createDatabase(t *testing.T, ns, db string, records, payload int) {
	t.Helper()
	pf := startPortForward(t, ns, "pod/"+getCluster(t, ns).Status.Leader)
	defer pf.stop()
	command := func(language, text string, params map[string]any) {
		t.Helper()
		body := map[string]any{"language": language, commandKey: text, "params": params}
		if err := request(pf.url(), "/api/v1/command/"+url.PathEscape(db), body, nil); err != nil {
			t.Fatalf("database %q: %s: %v", db, text, err)
		}
	}
	if err := request(pf.url(), "/api/v1/server", map[string]any{commandKey: "create database " + db}, nil); err != nil {
		t.Fatalf("create database %q: %v", db, err)
	}
	command("sql", "CREATE VERTEX TYPE "+recordType, nil)
	const batch = 1 << 20 // bytes per request
	perRequest := max(1, min(1000, batch/max(1, payload)))
	random := make([]byte, payload*3/4)
	for done := 0; done < records; {
		rows := make([]map[string]any, min(perRequest, records-done))
		for i := range rows {
			_, _ = rand.Read(random)
			rows[i] = map[string]any{"n": done + i, "p": base64.StdEncoding.EncodeToString(random)}
		}
		// One text for all requests: the server keeps the statements it has parsed, and its heap is small here.
		command("cypher", "UNWIND $rows AS r CREATE (:"+recordType+" {n: r.n, p: r.p})", map[string]any{"rows": rows})
		done += len(rows)
	}
}

func dropDatabase(t *testing.T, ns, db string) {
	t.Helper()
	pf := startPortForward(t, ns, "pod/"+getCluster(t, ns).Status.Leader)
	defer pf.stop()
	if err := request(pf.url(), "/api/v1/server", map[string]any{commandKey: "drop database " + db}, nil); err != nil {
		t.Fatalf("drop database %q: %v", db, err)
	}
}

// checkRecords checks on every pod that each database has the given number of records. A member may still be catching
// up, so each gets a while.
func checkRecords(t *testing.T, ns string, pods []string, want map[string]int) {
	t.Helper()
	for _, pod := range pods {
		pf := startPortForward(t, ns, "pod/"+pod)
		for db, records := range want {
			err := retry(2*time.Minute, func() error { return holdsRecords(pf.url(), db, records) })
			if err != nil {
				t.Errorf("database %q on %s: %v", db, pod, err)
			}
		}
		pf.stop()
	}
}

// holdsRecords asks the server at base once, and returns an error when the database has another number of records.
func holdsRecords(base, db string, records int) error {
	var answer struct {
		Result []struct {
			N int `json:"n"`
		} `json:"result"`
	}
	query := map[string]any{"language": "sql", commandKey: "SELECT count(*) AS n FROM " + recordType}
	if err := request(base, "/api/v1/query/"+url.PathEscape(db), query, &answer); err != nil {
		return err
	}
	if len(answer.Result) != 1 || answer.Result[0].N != records {
		return fmt.Errorf("it has %+v records, want %d", answer.Result, records)
	}
	return nil
}

// listDatabases asks one pod, which answers for itself.
func listDatabases(t *testing.T, ns, pod string) []string {
	t.Helper()
	pf := startPortForward(t, ns, "pod/"+pod)
	defer pf.stop()
	var names []string
	err := retry(time.Minute, func() (err error) {
		names, err = arcade.NewDriversClient("root", rootPassword, nil).ListDatabases(context.Background(), pf.url())
		return err
	})
	if err != nil {
		t.Fatalf("list the databases of %s: %v", pod, err)
	}
	return names
}

// archivesOn returns the files in the backup directory of a pod, unfinished ones included.
func archivesOn(t *testing.T, ns, pod string) []string {
	t.Helper()
	var out string
	err := retry(time.Minute, func() (err error) {
		out, err = kubectl("-n", ns, "exec", pod, "-c", "arcadedb", "--", "sh", "-c",
			"if [ -d /home/arcadedb/data/backups ]; then find /home/arcadedb/data/backups -type f; fi")
		return err
	})
	if err != nil {
		t.Fatalf("look for archives on %s: %v: %s", pod, err, out)
	}
	return lines(out)
}

// noArchiveLeft checks that no pod has an archive, finished or not, except those that a result says may have one.
func noArchiveLeft(t *testing.T, ns string, replicas int, results ...v1alpha1.DatabaseResult) {
	t.Helper()
	var said []string
	for _, r := range results {
		if r.LeftOnNode != "" {
			said = append(said, strings.Split(r.LeftOnNode, ",")...)
		}
	}
	for _, pod := range podNames(replicas) {
		switch files := archivesOn(t, ns, pod); {
		case len(files) == 0:
		case slices.Contains(said, pod):
			t.Logf("%s has %v, as leftOnNode says", pod, files)
		default:
			t.Errorf("archives left on %s, and no result says so: %v", pod, files)
		}
	}
}

// ofRun selects the Jobs and the pods of a run.
func ofRun(run client.Object) client.MatchingLabels {
	return client.MatchingLabels{"arcadedb.com/run-uid": string(run.GetUID())}
}

// jobsOf returns the Jobs of a run.
func jobsOf(t *testing.T, run client.Object) []batchv1.Job {
	t.Helper()
	jobs := &batchv1.JobList{}
	if err := k8s.List(context.Background(), jobs, client.InNamespace(run.GetNamespace()), ofRun(run)); err != nil {
		t.Fatal(err)
	}
	return jobs.Items
}

// createBackup creates an ArcadeDBBackup with the destination of the cluster, or with dest.
func createBackup(t *testing.T, ns, name string, dest *v1alpha1.S3Destination) *v1alpha1.ArcadeDBBackup {
	t.Helper()
	b := &v1alpha1.ArcadeDBBackup{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       v1alpha1.ArcadeDBBackupSpec{ClusterRef: clusterName, Destination: dest},
	}
	if err := k8s.Create(context.Background(), b); err != nil {
		t.Fatalf("create backup %s: %v", name, err)
	}
	return b
}

func createRestore(
	t *testing.T, ns, name string, source v1alpha1.RestoreSource, databases ...v1alpha1.RestoreDatabase,
) *v1alpha1.ArcadeDBRestore {
	t.Helper()
	r := &v1alpha1.ArcadeDBRestore{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       v1alpha1.ArcadeDBRestoreSpec{ClusterRef: clusterName, Source: source, Databases: databases},
	}
	if err := k8s.Create(context.Background(), r); err != nil {
		t.Fatalf("create restore %s: %v", name, err)
	}
	return r
}

// statusOf returns the status in an ArcadeDBBackup or ArcadeDBRestore.
func statusOf(run client.Object) *v1alpha1.RunStatus {
	switch r := run.(type) {
	case *v1alpha1.ArcadeDBBackup:
		return &r.Status.RunStatus
	case *v1alpha1.ArcadeDBRestore:
		return &r.Status.RunStatus
	}
	panic(fmt.Sprintf("%T is no run", run))
}

func describeStatus(st *v1alpha1.RunStatus) string {
	reason, message := "", ""
	if c := meta.FindStatusCondition(st.Conditions, v1alpha1.ConditionSucceeded); c != nil {
		reason, message = c.Reason, c.Message
	}
	return fmt.Sprintf("phase=%s (%s: %s) databases=%+v", st.Phase, reason, message, st.Databases)
}

func finished(phase string) bool {
	return phase == v1alpha1.PhaseSucceeded || phase == v1alpha1.PhasePartiallyFailed || phase == v1alpha1.PhaseFailed
}

// waitFinished waits for the end of a run and returns its status.
func waitFinished(t *testing.T, run client.Object) *v1alpha1.RunStatus {
	t.Helper()
	st := statusOf(run)
	waitFor(t, runTimeout, "the end of "+run.GetName(), func() (bool, string) {
		if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(run), run); err != nil {
			t.Fatal(err)
		}
		return finished(st.Phase), describeStatus(st)
	})
	t.Logf("%s: %s", run.GetName(), describeStatus(st))
	return st
}

// wantPhase waits for the end of a run and fails the test when it did not end as expected, with a reason or a message
// that says want.
func wantPhase(t *testing.T, run client.Object, phase, want string) *v1alpha1.RunStatus {
	t.Helper()
	st := waitFinished(t, run)
	cond := meta.FindStatusCondition(st.Conditions, v1alpha1.ConditionSucceeded)
	if st.Phase != phase || cond == nil || !strings.Contains(cond.Reason+": "+cond.Message, want) {
		t.Fatalf("%s is not %s with %q: %s", run.GetName(), phase, want, describeStatus(st))
	}
	return st
}

// claimReleased waits until no run holds the claim on the cluster, which it gives back right after its end.
func claimReleased(t *testing.T, ns string) {
	t.Helper()
	waitFor(t, time.Minute, "a cluster without an active run", func() (bool, string) {
		ref := getCluster(t, ns).Status.ActiveRun
		return ref == nil, fmt.Sprintf("%+v", ref)
	})
}

// secretPattern finds what signs a presigned URL, unless it was cut out.
var secretPattern = regexp.MustCompile(`X-Amz-(Signature|Credential|Security-Token)=[^<]`)

// noSecretShown checks that no credentials and no presigned URL are in the log of the operator or of a worker, in an
// Event, in the status of a run, or in anything a run creates. used are S3 secrets the test gave to ns, besides the one
// of the operator.
func noSecretShown(t *testing.T, ns string, used ...string) {
	t.Helper()
	for what, args := range map[string][]string{
		"the operator log": {"-n", operatorNS, "logs", "deploy/arcadedb-operator", "--tail=-1"},
		"a worker log":     {"-n", ns, "logs", "-l", workerSelector, "--tail=-1"},
		"an Event":         {"-n", ns, kubectlGet, "events", "-o", "yaml"},
		"a resource": {"-n", ns, kubectlGet, "-o", "yaml",
			"arcadedbclusters,arcadedbbackups,arcadedbrestores,arcadedbbackupschedules,jobs,pods,configmaps"},
	} {
		out, err := kubectl(args...)
		if err != nil {
			t.Fatalf("read %s: %v: %s", what, err, out)
		}
		noSecretIn(t, what, out, used...)
	}
}

func noSecretIn(t *testing.T, what, text string, used ...string) {
	t.Helper()
	for _, secret := range append([]string{s3OperatorSecret, s3AdminSecret, rootPassword}, used...) {
		if strings.Contains(text, secret) {
			t.Errorf("%s shows the secret %q", what, secret)
		}
	}
	if at := secretPattern.FindStringIndex(text); at != nil {
		t.Errorf("%s shows a presigned URL: %s", what, text[max(0, at[0]-100):at[1]])
	}
}

// followOperatorLog reads the log of the operator pod until the pod ends, which takes the log with it. The returned
// function waits for that end.
func followOperatorLog(t *testing.T) (wholeLog func() string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var out bytes.Buffer
	cmd := exec.CommandContext(ctx, "kubectl", "--kubeconfig", kubeconfig, "-n", operatorNS,
		"logs", "-f", operatorDeploy, "--tail=-1")
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatalf("follow the operator log: %v", err)
	}
	return func() string {
		t.Helper()
		defer time.AfterFunc(time.Minute, cancel).Stop()
		if err := cmd.Wait(); err != nil {
			t.Errorf("follow the operator log: %v: %s", err, out.String()[max(0, out.Len()-500):])
		}
		return out.String()
	}
}
