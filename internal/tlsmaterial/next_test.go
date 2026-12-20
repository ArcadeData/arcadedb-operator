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
	"testing"
	"time"

	"github.com/ArcadeData/arcadedb-operator/internal/tlsmaterial/tlstest"
)

func TestNext(t *testing.T) {
	a, b := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b")
	a1, a2 := a.Issue(tlstest.Options{}), a.Issue(tlstest.Options{})
	b1, b2 := b.Issue(tlstest.Options{}), b.Issue(tlstest.Options{})
	// Through an intermediate, which the members send along.
	i1 := a.Intermediate("intermediate").Issue(tlstest.Options{})
	// Expired, and A renewed with the same key only after that.
	expired := a.Issue(tlstest.Options{NotBefore: now.Add(-48 * time.Hour), NotAfter: now.Add(-24 * time.Hour)})
	renewedA := a.Renew(now.Add(-time.Hour), now.AddDate(10, 0, 0))

	type cas = []*tlstest.CA
	type side struct {
		pair tlstest.Pair
		cas  cas
	}
	for name, tc := range map[string]struct {
		inUse, source side
		want          side
		done          bool
	}{
		"nothing changed":              {inUse: side{a1, cas{a}}, source: side{a1, cas{a}}, done: true},
		"renewal":                      {inUse: side{a1, cas{a}}, source: side{a2, cas{a}}, want: side{a2, cas{a}}},
		"new CA, first roll":           {inUse: side{a1, cas{a}}, source: side{b1, cas{b}}, want: side{a1, cas{a, b}}},
		"new CA, second roll":          {inUse: side{a1, cas{a, b}}, source: side{b1, cas{b}}, want: side{b1, cas{a, b}}},
		"new CA, done":                 {inUse: side{b1, cas{a, b}}, source: side{b1, cas{b}}, done: true},
		"renewal drops the old CA":     {inUse: side{b1, cas{a, b}}, source: side{b2, cas{b}}, want: side{b2, cas{b}}},
		"back to the old CA":           {inUse: side{b1, cas{a, b}}, source: side{a1, cas{a}}, want: side{a1, cas{a, b}}},
		"CA added to the bundle":       {inUse: side{a1, cas{a}}, source: side{a1, cas{a, b}}, want: side{a1, cas{a, b}}},
		"renewal via an intermediate":  {inUse: side{a1, cas{a}}, source: side{i1, cas{a}}, want: side{i1, cas{a}}},
		"renewal from an intermediate": {inUse: side{i1, cas{a}}, source: side{a1, cas{a}}, want: side{a1, cas{a}}},
		"renewal after expiry":         {inUse: side{expired, cas{a}}, source: side{a2, cas{a}}, want: side{a2, cas{a}}},
		"renewal after expiry, CA renewed too": {
			inUse: side{expired, cas{a}}, source: side{a2, cas{renewedA}}, want: side{a2, cas{renewedA}}},
	} {
		t.Run(name, func(t *testing.T) {
			source := material(t, tc.source.pair, tc.source.cas...)
			got, done := Next(material(t, tc.inUse.pair, tc.inUse.cas...), source, now)
			if done != tc.done || (got == nil) != tc.done {
				t.Fatalf("got %v, done %v, want done %v", got, done, tc.done)
			}
			if done {
				return
			}
			want := material(t, tc.want.pair, tc.want.cas...)
			if got.Hash() != want.Hash() {
				t.Errorf("leaf of the source: %v, %d CAs, want leaf of the source: %v, %d CAs",
					got.Chain[0].Equal(source.Chain[0]), len(got.CAs), want.Chain[0].Equal(source.Chain[0]), len(want.CAs))
			}
			// The key goes with the leaf, also when the two come from different sides.
			if err := got.checkKey(); err != nil {
				t.Error(err)
			}
		})
	}
}

// However often the source changes, the rolls come to an end.
func TestNextEnds(t *testing.T) {
	a, b, c := tlstest.NewCA(t, "a"), tlstest.NewCA(t, "b"), tlstest.NewCA(t, "c")
	inUse := material(t, a.Issue(tlstest.Options{}), a)
	for _, ca := range []*tlstest.CA{b, c, a} {
		source := material(t, ca.Issue(tlstest.Options{}), ca)
		rolls := 0
		for {
			next, done := Next(inUse, source, now)
			if done {
				break
			}
			if rolls++; rolls > 2 {
				t.Fatal("more than two rolls for a new CA")
			}
			inUse = next
		}
		if !inUse.Chain[0].Equal(source.Chain[0]) {
			t.Error("the rolls ended without the new leaf")
		}
	}
}
