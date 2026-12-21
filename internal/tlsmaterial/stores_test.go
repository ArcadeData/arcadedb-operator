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

package tlsmaterial

import (
	"crypto/x509"
	"encoding/pem"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

const password = "0123456789abcdef0123456789abcdef"

func TestSecret(t *testing.T) {
	ca, other := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b")
	m := material(t, ca.Intermediate("intermediate").Issue(tlstest.Options{}), ca, other)
	data, err := m.Secret(password)
	if err != nil {
		t.Fatal(err)
	}

	want := strings.Fields("ca.crt keystore.p12 password tls.crt tls.key truststore.p12")
	if got := slices.Sorted(maps.Keys(data)); !slices.Equal(got, want) {
		t.Errorf("keys %v, want %v", got, want)
	}
	if string(data["password"]) != password {
		t.Error("another password")
	}
	block, rest := pem.Decode(data["tls.key"])
	if block == nil || block.Type != "PRIVATE KEY" || len(rest) != 0 {
		t.Fatal("tls.key is not one PEM block of PKCS#8")
	}
	if _, err := x509.ParsePKCS8PrivateKey(block.Bytes); err != nil {
		t.Error("tls.key is not PKCS#8")
	}

	back, err := FromSecret(data)
	if err != nil {
		t.Fatal(err)
	}
	if back.Hash() != m.Hash() {
		t.Error("the material read back has another hash")
	}
	if err := back.Check(Requirements{Now: now, Replication: true}); err != nil {
		t.Errorf("the material read back is refused: %v", err)
	}
}

func TestStoresReadByJava(t *testing.T) {
	requireKeytool(t)
	ca := tlstest.NewCA(t, "same name")
	// A CA that was replaced usually keeps its name: Java must not take the two for one.
	replaced := tlstest.NewCA(t, "same name")
	data, err := material(t, ca.Intermediate("intermediate").Issue(tlstest.Options{}), ca, replaced).Secret(password)
	if err != nil {
		t.Fatal(err)
	}

	keystore := keytoolList(t, data["keystore.p12"])
	if got := strings.Count(keystore, "PrivateKeyEntry"); got != 1 {
		t.Errorf("%d private keys in the key store, want 1:\n%s", got, keystore)
	}
	if !strings.Contains(keystore, "Certificate chain length: 2") {
		t.Errorf("the key store does not have the intermediate in the chain:\n%s", keystore)
	}
	truststore := keytoolList(t, data["truststore.p12"])
	if got := strings.Count(truststore, "trustedCertEntry"); got != 2 {
		t.Errorf("%d CAs in the trust store, want 2:\n%s", got, truststore)
	}
}

// requireKeytool skips the test where there is no Java, but not in CI. It runs keytool,
// because macOS and jenv have one in the path that only says there is no Java.
func requireKeytool(t *testing.T) {
	t.Helper()
	out, err := exec.Command("keytool", "-help").CombinedOutput()
	if err == nil {
		return
	}
	if os.Getenv("REQUIRE_KEYTOOL") == "1" {
		t.Fatalf("keytool does not run: %v\n%s", err, out)
	}
	t.Skipf("keytool does not run: %v", err)
}

func keytoolList(t *testing.T, store []byte) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "store.p12")
	if err := os.WriteFile(file, store, 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("keytool", "-J-Duser.language=en", "-list", "-v", "-storetype", "PKCS12",
		"-keystore", file, "-storepass", password).CombinedOutput()
	if err != nil {
		t.Fatalf("keytool: %v\n%s", err, out)
	}
	return string(out)
}
