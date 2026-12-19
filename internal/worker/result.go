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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

// MaxReport is the size limit of a container termination message.
const MaxReport = 4096

// Item is the outcome of one database.
type Item struct {
	// Name is the database, for a restore the name it is restored under: one archive can be restored twice.
	Name string
	// Result is v1alpha1.ResultSucceeded or v1alpha1.ResultFailed.
	Result string
	// Size and SHA256 describe the stored archive; they are set only on success.
	Size   int64
	SHA256 string
	// Message is the reason of a failure, or a warning.
	Message string
	// LeftOnNode names the pods, separated by commas, that hold or may hold an archive this run did not delete.
	LeftOnNode string
}

// Report is what a Job says about its databases. It has an item for every database the Job was given. The names of the
// stored objects are not in it: the reader derives them.
type Report struct {
	Items []Item
	// Total is the number of databases of the whole run, not only of this Job.
	Total int
	// Digest stands for the ordered list of all databases. The first Job of a whole restore sets it, and the later ones
	// compare the list they read with it.
	Digest string
	// Refused is why a Job of a whole restore worked on no database, and there are no items then: the names are in the
	// bucket only, and the Job could not learn them or must not use them.
	Refused string
}

// wireReport is the encoded form. An item is the array [name, "S" or "F", size, sha256, leftOnNode, message], without
// its trailing empty values: field names in every item would not leave room for the names in the worst case. For the same
// reason leftOnNode is a list of positions in Pods, "0,1", so that a pod name is there only once.
type wireReport struct {
	Total  int      `json:"t"`
	Pods   []string `json:"p,omitempty"`
	Items  [][]any  `json:"i"`
	Digest string   `json:"d,omitempty"`
	// Refused is shortened like a message.
	Refused string `json:"r,omitempty"`
	// Error replaces the items when they do not fit.
	Error string `json:"e,omitempty"`
}

var wireResults = map[string]string{v1alpha1.ResultSucceeded: "S", v1alpha1.ResultFailed: "F"}

// Encode returns the report in at most MaxReport bytes. Only messages are shortened, the longest first; nothing else is
// ever left out. Ten names of 255 bytes, the longest a directory can have, or of 128 characters that need an escape fit
// with sizes, hashes and a left archive in every item.
//
// When the rest does not fit even without messages, the result is an error that DecodeReport returns: the reader must
// not take a shortened list for the whole one.
func (r Report) Encode() []byte {
	longest := len(r.Refused)
	for _, it := range r.Items {
		longest = max(longest, len(it.Message))
	}
	if b := r.encode(longest); len(b) <= MaxReport {
		return b
	}
	bare := r.encode(0)
	if len(bare) > MaxReport {
		return marshal(wireReport{Total: r.Total, Error: fmt.Sprintf(
			"the results of %d databases need %d bytes without any message, the limit is %d", len(r.Items), len(bare), MaxReport)})
	}
	// The largest message length that fits: low fits, high does not.
	best, low, high := bare, 0, longest
	for high-low > 1 {
		mid := (low + high) / 2
		if b := r.encode(mid); len(b) <= MaxReport {
			best, low = b, mid
		} else {
			high = mid
		}
	}
	return best
}

// encode returns the report with every message cut to maxMessage bytes.
func (r Report) encode(maxMessage int) []byte {
	w := wireReport{Total: r.Total, Items: make([][]any, 0, len(r.Items)), Digest: r.Digest, Refused: shorten(r.Refused, maxMessage)}
	for _, it := range r.Items {
		fields := []any{it.Name, wireResults[it.Result], it.Size, it.SHA256, w.positions(it.LeftOnNode), shorten(it.Message, maxMessage)}
		for len(fields) > 2 && (fields[len(fields)-1] == "" || fields[len(fields)-1] == int64(0)) {
			fields = fields[:len(fields)-1]
		}
		w.Items = append(w.Items, fields)
	}
	return marshal(w)
}

// positions replaces each pod in a comma separated list by its position in Pods, adding the new ones.
func (w *wireReport) positions(pods string) string {
	if pods == "" {
		return ""
	}
	names := strings.Split(pods, ",")
	for i, name := range names {
		at := slices.Index(w.Pods, name)
		if at < 0 {
			at = len(w.Pods)
			w.Pods = append(w.Pods, name)
		}
		names[i] = strconv.Itoa(at)
	}
	return strings.Join(names, ",")
}

// podNames is the inverse of positions.
func podNames(pods []string, positions string) (string, error) {
	if positions == "" {
		return "", nil
	}
	names := strings.Split(positions, ",")
	for i, position := range names {
		at, err := strconv.Atoi(position)
		if err != nil || at < 0 || at >= len(pods) {
			return "", fmt.Errorf("no pod at position %q", position)
		}
		names[i] = pods[at]
	}
	return strings.Join(names, ","), nil
}

// marshal encodes w without the escapes of <, > and &, which take six bytes each.
func marshal(w wireReport) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(w); err != nil {
		panic(err) // strings and numbers only
	}
	return bytes.TrimSpace(b.Bytes())
}

// shorten cuts s to at most limit bytes at a character boundary, ending in "...".
func shorten(s string, limit int) string {
	s = strings.ToValidUTF8(s, "?")
	const dots = "..."
	if len(s) <= limit {
		return s
	}
	if limit <= len(dots) {
		return ""
	}
	cut := limit - len(dots)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + dots
}

// DecodeReport reads what Encode wrote. Anything else is an error: an empty message, a cut one, a report with neither
// items nor a refusal, or with both, or an item without a known result. After an error every database of the Job counts
// as failed, with the error as the reason. The reader still compares the names with the databases it gave to the Job.
func DecodeReport(b []byte) (Report, error) {
	var w struct {
		Total   int                 `json:"t"`
		Pods    []string            `json:"p"`
		Items   [][]json.RawMessage `json:"i"`
		Digest  string              `json:"d"`
		Refused string              `json:"r"`
		Error   string              `json:"e"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return Report{}, fmt.Errorf("not a worker report: %w", err)
	}
	if w.Error != "" {
		return Report{}, errors.New("the worker could not report: " + w.Error)
	}
	switch {
	case w.Refused != "" && len(w.Items) > 0:
		return Report{}, errors.New("the worker report has results and says there are none")
	case w.Refused != "":
		return Report{Total: w.Total, Refused: w.Refused}, nil
	case len(w.Items) == 0:
		return Report{}, errors.New("the worker report has no results")
	}
	rep := Report{Total: w.Total, Digest: w.Digest, Items: make([]Item, len(w.Items))}
	for i, fields := range w.Items {
		it := &rep.Items[i]
		var result string
		targets := []any{&it.Name, &result, &it.Size, &it.SHA256, &it.LeftOnNode, &it.Message}
		if len(fields) > len(targets) {
			return Report{}, fmt.Errorf("result %d of the worker report has %d fields", i, len(fields))
		}
		for j, field := range fields {
			if err := json.Unmarshal(field, targets[j]); err != nil {
				return Report{}, fmt.Errorf("result %d of the worker report: %w", i, err)
			}
		}
		var err error
		if it.LeftOnNode, err = podNames(w.Pods, it.LeftOnNode); err != nil {
			return Report{}, fmt.Errorf("result %d of the worker report: %w", i, err)
		}
		for name, code := range wireResults {
			if code == result {
				it.Result = name
			}
		}
		if it.Name == "" || it.Result == "" {
			return Report{}, fmt.Errorf("result %d of the worker report has no name or no known result", i)
		}
	}
	return rep, nil
}
