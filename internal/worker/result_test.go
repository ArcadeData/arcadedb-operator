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
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	sha64 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	// s3Max is the size of the largest object S3 stores.
	s3Max = int64(5) << 40
)

// tenItems returns ten items named after the number and unit, repeated to 128 characters.
func tenItems(unit string, fill func(*Item)) []Item {
	items := make([]Item, 10)
	for i := range items {
		items[i].Name = fmt.Sprint(i) + strings.Repeat(unit, 127)
		fill(&items[i])
	}
	return items
}

func decode(t *testing.T, rep Report) Report {
	t.Helper()
	b := rep.Encode()
	if len(b) > MaxReport {
		t.Fatalf("report has %d bytes, the limit is %d", len(b), MaxReport)
	}
	if !utf8.Valid(b) {
		t.Fatal("report is not valid UTF-8")
	}
	got, err := DecodeReport(b)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return got
}

func withoutMessages(items []Item) []Item {
	out := append([]Item(nil), items...)
	for i := range out {
		out[i].Message = ""
	}
	return out
}

func TestReportRoundTrip(t *testing.T) {
	rep := Report{Total: 12, Items: []Item{
		{Name: "orders", Result: v1alpha1.ResultSucceeded, Size: 42, SHA256: sha64},
		{Name: `a "b" <c> é`, Result: v1alpha1.ResultFailed, Message: "line 1\nline 2 \"x\""},
		{Name: "left", Result: v1alpha1.ResultSucceeded, Size: 1, SHA256: sha64, LeftOnNode: db1, Message: "warning"},
		{Name: "two", Result: v1alpha1.ResultFailed, LeftOnNode: db0and1},
	}}
	if got := decode(t, rep); !reflect.DeepEqual(got, rep) {
		t.Fatalf("got %+v\nwant %+v", got, rep)
	}
}

func TestRefusalRoundTripAndLimit(t *testing.T) {
	rep := Report{Total: 12, Refused: "the backup is incomplete: \"a\""}
	if got := decode(t, rep); !reflect.DeepEqual(got, rep) {
		t.Fatalf("got %+v\nwant %+v", got, rep)
	}
	rep.Refused = "incomplete: " + strings.Repeat("é\"", 5000)
	got := decode(t, rep)
	if !strings.HasPrefix(got.Refused, "incomplete: é") || !strings.HasSuffix(got.Refused, "...") || len(got.Refused) < 2000 || got.Total != 12 {
		t.Fatalf("refused %q", got.Refused)
	}
	if rep, err := DecodeReport([]byte(`{"t":1,"r":"no","i":[["orders","S"]]}`)); err == nil {
		t.Fatalf("a refusal with results decoded as %+v", rep)
	}
}

// worstNames are the longest names a server can have: a database is a directory, so its name has at most 255 bytes.
func worstNames(t *testing.T) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for i := range 10 {
		n := fmt.Sprint(i)
		out["255 bytes in two-byte characters"] = append(out["255 bytes in two-byte characters"], n+strings.Repeat("é", 127))
		out["255 bytes in four-byte characters"] = append(out["255 bytes in four-byte characters"], n+"ab"+strings.Repeat("𝔸", 63))
		out["128 quotes"] = append(out["128 quotes"], n+strings.Repeat(`"`, 127))
	}
	for kind, names := range out {
		if strings.HasPrefix(kind, "255") && len(names[0]) != 255 {
			t.Fatalf("%s: %d bytes", kind, len(names[0]))
		}
	}
	return out
}

// longPod is a pod name of 55 characters, the longest a StatefulSet gives its first hundred pods.
func longPod(i int) string { return fmt.Sprintf("%s-1%d", strings.Repeat("p", 52), i) }

func TestReportOfTenLongFailuresFitsTheLimit(t *testing.T) {
	long := strings.Repeat("é\"", 10<<10/3)
	for kind, names := range worstNames(t) {
		for state, filled := range map[string]Item{
			"failed":    {Result: v1alpha1.ResultFailed, Message: long},
			"succeeded": {Result: v1alpha1.ResultSucceeded, Size: s3Max, SHA256: sha64, Message: long},
			// the most an item can hold: also an archive left on a pod with a name of 55 characters
			"succeeded, archive left": {Result: v1alpha1.ResultSucceeded, Size: s3Max, SHA256: sha64, Message: long,
				LeftOnNode: longPod(0)},
			"succeeded, archives left on two pods": {Result: v1alpha1.ResultSucceeded, Size: s3Max, SHA256: sha64, Message: long,
				LeftOnNode: longPod(0) + "," + longPod(1)},
			"succeeded, archives left on five pods": {Result: v1alpha1.ResultSucceeded, Size: s3Max, SHA256: sha64, Message: long,
				LeftOnNode: strings.Join([]string{longPod(0), longPod(1), longPod(2), longPod(3), longPod(4)}, ",")},
		} {
			t.Run(kind+"/"+state, func(t *testing.T) {
				items := make([]Item, len(names))
				for i := range items {
					items[i] = filled
					items[i].Name = names[i]
				}
				rep := Report{Items: items, Total: 1000, Digest: listDigest(names)}
				t.Logf("%d bytes without messages", len(rep.encode(0)))
				got := decode(t, rep)
				if got.Total != 1000 || got.Digest != rep.Digest || got.Digest == "" || !reflect.DeepEqual(withoutMessages(got.Items), withoutMessages(items)) {
					t.Fatalf("something other than a message changed: %+v", got)
				}
				if state != "failed" {
					return
				}
				for _, it := range got.Items {
					if len(it.Message) < 50 || !strings.HasSuffix(it.Message, "...") || !strings.HasPrefix(it.Message, "é\"é") {
						t.Fatalf("the message is not a usable shortened one: %q", it.Message)
					}
				}
			})
		}
	}
}

func TestShortMessagesAreKeptWhenOnlyOneIsLong(t *testing.T) {
	items := tenItems("x", func(it *Item) { it.Result, it.Message = v1alpha1.ResultFailed, "disk full" })
	items[3].Message = strings.Repeat("z", 10<<10)
	for i, it := range decode(t, Report{Items: items, Total: 10}).Items {
		if i != 3 && it.Message != "disk full" {
			t.Fatalf("item %d: %q", i, it.Message)
		}
	}
}

// Ten names of 128 four-byte characters take 5120 bytes on their own. No server can hold such a name (a file name has at
// most 255 bytes), and the report says so instead of leaving names out.
func TestReportThatCannotFitIsAnErrorNotAPartialReport(t *testing.T) {
	b := Report{Items: tenItems("𝔸", func(it *Item) { it.Result = v1alpha1.ResultFailed }), Total: 10}.Encode()
	if len(b) > MaxReport {
		t.Fatalf("%d bytes", len(b))
	}
	if rep, err := DecodeReport(b); err == nil || len(rep.Items) != 0 || !strings.Contains(err.Error(), "4096") {
		t.Fatalf("want an error with the numbers, got %+v, %v", rep, err)
	}
}

func TestDecodeReportRefusesWhatIsNotAReport(t *testing.T) {
	for _, s := range []string{
		"", "null", "{}", `{"t":3,"i":[]}`, "panic: boom", `{"t":1,"i":[["orders",1`, `{"t":1,"i":[["orders","?"]]}`,
		`{"t":1,"i":[["orders","F",0,"","3"]]}`, `{"t":1,"i":[["orders","F",0,"","x"]]}`,
		`{"t":1,"i":[["","S"]]}`, `{"t":1,"i":[["orders"]]}`,
	} {
		if rep, err := DecodeReport([]byte(s)); err == nil {
			t.Errorf("%q decoded as %+v", s, rep)
		}
	}
}
