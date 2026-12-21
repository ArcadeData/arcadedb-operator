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

package worker

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	stdlog "log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

func writeConfig(t *testing.T, cfg Config) string {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfigRefusesWhatWouldBackUpNothing(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"mode":              func(c *Config) { c.Mode = "other" },
		"no members":        func(c *Config) { c.Members = nil },
		"no databases":      func(c *Config) { c.Databases = nil },
		"offset at the end": func(c *Config) { c.Offset = len(c.Databases) },
		"negative offset":   func(c *Config) { c.Offset = -1 },
		"no limit":          func(c *Config) { c.Limit = 0 },
		"limit over ten":    func(c *Config) { c.Limit = 11 },
		"no run":            func(c *Config) { c.Location.Run = "" },
		"no backup name":    func(c *Config) { c.BackupName = "" },
	} {
		cfg := newEnv(t, "orders").cfg
		change(&cfg)
		if _, err := LoadConfig(writeConfig(t, cfg)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := LoadConfig(writeConfig(t, newEnv(t, "orders").cfg)); err != nil {
		t.Errorf("valid configuration: %v", err)
	}
}

func TestMainWithoutAConfigurationExitsNonZeroAndWritesNoReport(t *testing.T) {
	out := filepath.Join(t.TempDir(), "termination-log")
	if code := Main(context.Background(), filepath.Join(t.TempDir(), "missing"), out); code == 0 {
		t.Fatal("exit code 0 without a report")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("a report was written: %v", err)
	}
}

func TestMainReportsAMissingPasswordFileAndExitsZero(t *testing.T) {
	cfg := newEnv(t, "orders", "users").cfg
	cfg.PasswordFile = filepath.Join(t.TempDir(), "missing")
	rep := runMain(t, logr.Discard(), cfg)
	if len(rep.Items) != 2 || rep.Total != 2 {
		t.Fatalf("report %+v", rep)
	}
	for _, it := range rep.Items {
		if it.Result != v1alpha1.ResultFailed || it.Message == "" {
			t.Fatalf("item %+v", it)
		}
	}
}

func TestMainObeysTheDeadlineOfTheConfiguration(t *testing.T) {
	cfg := newEnv(t, "orders", "users").cfg
	cfg.PasswordFile = filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(cfg.PasswordFile, []byte("pw"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.S3.Bucket, cfg.S3.Region = "b", "us-east-1"
	cfg.Deadline = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rep := runMain(t, logr.Discard(), cfg)
	if len(rep.Items) != 2 {
		t.Fatalf("report %+v", rep)
	}
	for _, it := range rep.Items {
		if it.Result != v1alpha1.ResultFailed || !strings.Contains(it.Message, "time limit") {
			t.Fatalf("item %+v", it)
		}
	}
}

// Names no server can hold are too long for a report. The termination message is then an error text, which the reader
// takes as the failure of every database of the Job, and the Job fails as well.
func TestMainFailsLoudlyWhenTheResultsDoNotFit(t *testing.T) {
	names := make([]string, 10)
	for i := range names {
		names[i] = fmt.Sprint(i) + strings.Repeat("𝔸", 127)
	}
	cfg := newEnv(t, names...).cfg
	cfg.PasswordFile = filepath.Join(t.TempDir(), "missing")
	out := filepath.Join(t.TempDir(), "termination-log")
	if code := Main(context.Background(), writeConfig(t, cfg), out); code == 0 {
		t.Fatal("exit code 0 without the results")
	}
	b, err := os.ReadFile(out)
	if err != nil || len(b) == 0 {
		t.Fatalf("empty termination message, %v", err)
	}
	if _, err := DecodeReport(b); err == nil || !strings.Contains(err.Error(), "10 databases") {
		t.Fatalf("%v", err)
	}
}

func runMain(t *testing.T, log logr.Logger, cfg Config) Report {
	t.Helper()
	out := filepath.Join(t.TempDir(), "termination-log")
	if code := Main(logr.NewContext(context.Background(), log), writeConfig(t, cfg), out); code != 0 {
		t.Fatalf("exit code %d", code)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := DecodeReport(b)
	if err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	return rep
}

// The real clients, against a server that answers as a leader and an S3 endpoint that refuses the login and repeats the
// secrets: neither the log nor the report may show them, and nothing is triggered.
func TestSecretsReachNeitherTheLogNorTheReport(t *testing.T) {
	const password, secretKey = "hunter2-password", "s3cr3t-access-key"
	var commands int
	db := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pw, _ := r.BasicAuth(); pw != password {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/cluster":
			_, _ = w.Write([]byte(`{"localPeerId":"p0","isLeader":true,"leaderId":"p0","raftState":"RUNNING"}`))
		case "/api/v1/server":
			if r.Method == http.MethodPost {
				commands++
			}
			_, _ = w.Write([]byte(`{"version":"27.1.1-SNAPSHOT (build x/1/main)"}`))
		}
	}))
	defer db.Close()
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>refused ` + secretKey +
			` https://b/k?X-Amz-Signature=sig-value</Message></Error>`))
	}))
	defer bucket.Close()

	dir := t.TempDir()
	for name, v := range map[string]string{"password": password, "accessKeyId": "AKIA", "secretAccessKey": secretKey} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := newEnv(t, "orders").cfg
	cfg.Members = map[string]string{db0: db.URL}
	cfg.PasswordFile = filepath.Join(dir, "password")
	cfg.S3.Bucket, cfg.S3.Region, cfg.S3.Endpoint = "b", "us-east-1", bucket.URL
	cfg.S3.ForcePathStyle, cfg.S3.CredentialsDir = true, dir

	var logged strings.Builder
	rep := runMain(t, funcr.New(func(prefix, args string) { logged.WriteString(prefix + args + "\n") }, funcr.Options{}), cfg)
	if rep.Items[0].Result != v1alpha1.ResultFailed || !strings.Contains(rep.Items[0].Message, "AccessDenied") {
		t.Fatalf("report %+v", rep)
	}
	if commands != 0 {
		t.Fatalf("%d commands sent although run.json was refused", commands)
	}
	all := logged.String() + rep.Items[0].Message
	for _, secret := range []string{password, secretKey, "sig-value"} {
		if strings.Contains(all, secret) {
			t.Errorf("%q leaked:\n%s", secret, all)
		}
	}
}

// The members are asked over verified HTTPS with the bundle of the configuration, and not at all with another one.
func TestWorkerTrustsTheBundleOfItsConfiguration(t *testing.T) {
	ca := tlstest.NewCA(t, "ca")
	pair := ca.Issue(tlstest.Options{DNSNames: []string{"localhost"}})
	cert, err := tls.X509KeyPair(pair.CertPEM, pair.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	var asked atomic.Int32
	db := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	db.Config.ErrorLog = stdlog.New(io.Discard, "", 0)
	db.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	db.StartTLS()
	defer db.Close()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "password"), []byte("pw"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := newEnv(t, "orders").cfg
	cfg.Members = map[string]string{db0: strings.Replace(db.URL, "127.0.0.1", "localhost", 1)}
	cfg.PasswordFile = filepath.Join(dir, "password")
	cfg.S3.Bucket, cfg.S3.Region = "b", "eu-west-1"
	for _, c := range []struct {
		name, ca string
		asked    bool
	}{
		{"its CA", string(ca.PEM()), true},
		{"another CA", string(tlstest.NewCA(t, "other").PEM()), false},
		{"no bundle", "", false},
		{"not a bundle", "x", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			asked.Store(0)
			cfg.CA = c.ca
			// The refusal is not a leader, so the run only ends here by its deadline.
			cfg.Deadline = time.Now().Add(2 * time.Second)
			rep := runMain(t, logr.Discard(), cfg)
			if len(rep.Items) != 1 || rep.Items[0].Result != v1alpha1.ResultFailed || (asked.Load() > 0) != c.asked {
				t.Fatalf("%d requests, report %+v", asked.Load(), rep)
			}
			if c.ca == "x" && !strings.Contains(rep.Items[0].Message, "no PEM certificate") {
				t.Fatalf("message %q", rep.Items[0].Message)
			}
		})
	}
}

func TestConfigWithoutBundleHasNoField(t *testing.T) {
	b, err := json.Marshal(Config{})
	if err != nil || strings.Contains(string(b), `"ca"`) {
		t.Fatalf("%s, %v", b, err)
	}
}
