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
	"errors"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"github.com/robfig/cron/v3"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/ArcadeData/arcadedb-operator/api/v1alpha1"
)

const (
	everyMinute = "* * * * *"
	nightly     = "0 2 * * *"
	useTimeZone = "use timeZone"
	newYork     = "America/New_York"
	noZone      = "Mars/Olympus"
)

func utc(t *testing.T, s string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return at.UTC()
}

func mustParse(t *testing.T, expression, zone string) *dueTimes {
	t.Helper()
	due, err := parseDueTimes(expression, zone, utc(t, "2026-01-01T00:00:00Z"))
	if err != nil {
		t.Fatal(err)
	}
	return due
}

// dueBetween lists the due times after from, up to and including to.
func dueBetween(t *testing.T, due *dueTimes, from, to string) []string {
	t.Helper()
	var out []string
	for at := due.next(utc(t, from)); !at.IsZero() && !at.After(utc(t, to)); at = due.next(at) {
		out = append(out, at.UTC().Format("2006-01-02T15:04"))
	}
	return out
}

func TestDueTimesRefusesWhatCannotRun(t *testing.T) {
	for name, tc := range map[string]struct{ expression, zone, reason, says string }{
		"nonsense":                {"whenever", "", reasonInvalidSchedule, "whenever"},
		"six fields":              {"0 0 2 * * *", "", reasonInvalidSchedule, "5 fields"},
		"a descriptor":            {"@daily", "", reasonInvalidSchedule, "@daily"},
		"out of range":            {"61 * * * *", "", reasonInvalidSchedule, "61"},
		"TZ in the expression":    {"TZ=Europe/Rome 0 2 * * *", "", reasonInvalidSchedule, useTimeZone},
		"TZ and nothing else":     {"TZ=Europe/Rome", "", reasonInvalidSchedule, useTimeZone},
		"CRON_TZ":                 {" CRON_TZ=Europe/Rome 0 2 * * *", "", reasonInvalidSchedule, useTimeZone},
		"30 February":             {"0 0 30 2 *", "", reasonInvalidSchedule, "never"},
		"an empty list":           {", * * * *", "", reasonInvalidSchedule, "never"},
		"an unknown zone":         {nightly, noZone, reasonInvalidTimeZone, noZone},
		"the zone of the machine": {nightly, "Local", reasonInvalidTimeZone, "Local"},
		"a path":                  {nightly, "../etc/passwd", reasonInvalidTimeZone, "etc/passwd"},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			due, err := parseDueTimes(tc.expression, tc.zone, utc(t, "2026-12-19T10:00:00Z"))
			var invalid *runError
			g.Expect(errors.As(err, &invalid)).To(BeTrue(), "got %v", err)
			g.Expect(due).To(BeNil())
			g.Expect(invalid.reason).To(Equal(tc.reason))
			g.Expect(invalid.message).To(ContainSubstring(tc.says))
		})
	}
}

func TestDueTimesUseTheTimeZone(t *testing.T) {
	g := NewWithT(t)
	from, to := "2026-06-01T00:00:00Z", "2026-06-02T00:00:00Z"
	g.Expect(dueBetween(t, mustParse(t, nightly, ""), from, to)).To(Equal([]string{"2026-06-01T02:00"}))
	g.Expect(dueBetween(t, mustParse(t, nightly, newYork), from, to)).To(Equal([]string{"2026-06-01T06:00"}))
	g.Expect(mustParse(t, "0 2 29 2 *", "").next(utc(t, from))).To(BeTemporally("==", utc(t, "2028-02-29T02:00:00Z")))
}

func TestDueTimesAcrossDaylightSaving(t *testing.T) {
	for name, tc := range map[string]struct {
		expression, zone, from, to string
		want                       []string
	}{
		// New York: 2026-03-08 goes from 02:00 EST (07:00Z) to 03:00 EDT.
		"a time that does not exist gives no run": {"30 2 * * *", newYork, "2026-03-07T00:00:00Z", "2026-03-10T00:00:00Z",
			[]string{"2026-03-07T07:30", "2026-03-09T06:30"}},
		"the hours around the gap are there": {"0 * * * *", newYork, "2026-03-08T05:30:00Z", "2026-03-08T08:30:00Z",
			[]string{"2026-03-08T06:00", "2026-03-08T07:00", "2026-03-08T08:00"}},
		// 2026-11-01 goes from 02:00 EDT (06:00Z) back to 01:00 EST: 01:30 is 05:30Z and again 06:30Z.
		"a time that exists twice gives one run, the first": {"30 1 * * *", newYork, "2026-10-31T12:00:00Z", "2026-11-03T00:00:00Z",
			[]string{"2026-11-01T05:30", "2026-11-02T06:30"}},
		"every minute pauses in the repeated hour": {"*/30 * * * *", newYork, "2026-11-01T05:00:00Z", "2026-11-01T07:30:00Z",
			[]string{"2026-11-01T05:30", "2026-11-01T07:00", "2026-11-01T07:30"}},
		"asked within the repeated hour": {"30 1 * * *", newYork, "2026-11-01T06:10:00Z", "2026-11-03T00:00:00Z",
			[]string{"2026-11-02T06:30"}},
		// Lord Howe changes by half an hour: 2026-04-05 02:00 +11 (15:00Z on the 4th) goes back to 01:30 +10:30.
		"a change of half an hour": {"45 1 * * *", "Australia/Lord_Howe", "2026-04-03T20:00:00Z", "2026-04-06T00:00:00Z",
			[]string{"2026-04-04T14:45", "2026-04-05T15:15"}},
		// Santiago: 2026-09-06 has no midnight.
		"a midnight that does not exist": {"0 0 * * *", "America/Santiago", "2026-09-05T12:00:00Z", "2026-09-07T12:00:00Z",
			[]string{"2026-09-07T03:00"}},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			due := mustParse(t, tc.expression, tc.zone)
			g.Expect(dueBetween(t, due, tc.from, tc.to)).To(Equal(tc.want))
			g.Expect(due.last(utc(t, tc.from), utc(t, tc.to)).UTC().Format("2006-01-02T15:04")).To(Equal(tc.want[len(tc.want)-1]),
				"the search for the last one sees the same times")
		})
	}
}

func TestLastDueTime(t *testing.T) {
	g := NewWithT(t)
	last := func(expression, since, now string) time.Time {
		return mustParse(t, expression, "").last(utc(t, since), utc(t, now))
	}
	g.Expect(last(nightly, "2026-01-01T02:00:00Z", "2026-01-02T01:59:59Z")).To(BeZero(), "since is excluded")
	g.Expect(last(nightly, "2026-01-01T02:00:00Z", "2026-01-02T02:00:00Z")).To(BeTemporally("==", utc(t, "2026-01-02T02:00:00Z")), "now is included")
	g.Expect(last(nightly, "2026-01-01T02:00:00Z", "2026-01-09T12:00:00Z")).To(BeTemporally("==", utc(t, "2026-01-09T02:00:00Z")))
	g.Expect(last("* * 1 1 *", "2026-01-01T00:00:00Z", "2026-12-31T12:00:00Z")).To(BeTemporally("==", utc(t, "2026-01-01T23:59:00Z")))
	g.Expect(last(everyMinute, "2026-01-02T00:00:00Z", "2026-01-01T00:00:00Z")).To(BeZero(), "a clock that went back")
}

// countingSchedule counts the calls of a cron schedule.
type countingSchedule struct {
	cron.Schedule
	calls *int
}

func (c countingSchedule) Next(t time.Time) time.Time {
	*c.calls++
	return c.Schedule.Next(t)
}

func TestLastDueTimeIsBounded(t *testing.T) {
	g := NewWithT(t)
	due := mustParse(t, everyMinute, newYork)
	calls := 0
	due.spec = countingSchedule{due.spec, &calls}
	g.Expect(due.last(utc(t, "2025-01-01T00:00:00Z"), utc(t, "2026-12-19T10:00:30Z"))).To(BeTemporally("==", utc(t, "2026-12-19T10:00:00Z")))
	g.Expect(calls).To(BeNumerically("<", 50), "a year has half a million due times")
}

func TestScheduledResultNeverReadsAsHealthy(t *testing.T) {
	g := NewWithT(t)
	b := &v1alpha1.ArcadeDBBackup{}
	b.Status.Phase = v1alpha1.PhaseFailed
	b.Status.Databases = []v1alpha1.DatabaseResult{{Name: "a", Result: v1alpha1.ResultSucceeded}, {Name: "b"}}
	g.Expect(resultOf(b, time.Time{}).FailedDatabases).To(BeEquivalentTo(1), "no result is no success")
	b.Status.Databases = b.Status.Databases[:1]
	g.Expect(resultOf(b, time.Time{}).FailedDatabases).To(BeEquivalentTo(1), "the run says that it failed")
	b.Status.Databases, b.Spec.Databases = nil, []string{"a", "b", "c", "d", "e", "f"}
	g.Expect(resultOf(b, time.Time{}).FailedDatabases).To(BeEquivalentTo(6))
	g.Expect(resultOf(b, time.Time{}).FailedDatabaseNames).To(Equal([]string{"a", "b", "c", "d", "e"}))
}

func TestScheduledName(t *testing.T) {
	g := NewWithT(t)
	at := utc(t, "2026-12-19T02:00:00Z")
	g.Expect(scheduledName("nightly", at)).To(Equal("nightly-29960760"))
	g.Expect(dueOfName("nightly-29960760")).To(BeTemporally("==", at))
	g.Expect(dueOfName("nightly")).To(BeZero())

	long := strings.Repeat("a", 251)
	one, other := scheduledName(long+"x", at), scheduledName(long+"y", at)
	for _, n := range []string{one, other, scheduledName(strings.Repeat("a.", 126)+"a", at)} {
		g.Expect(validation.IsDNS1123Subdomain(n)).To(BeEmpty(), n)
		g.Expect(dueOfName(n)).To(BeTemporally("==", at))
	}
	g.Expect(one).NotTo(Equal(other))
	g.Expect(scheduledName(long+"x", at)).To(Equal(one))
	g.Expect(scheduledName(long+"x", at.Add(time.Minute))).NotTo(Equal(one))

	g.Expect(scheduledLabel("nightly")).To(Equal("nightly"))
	g.Expect(validation.IsValidLabelValue(scheduledLabel(long + "x"))).To(BeEmpty())
	g.Expect(scheduledLabel(long + "x")).NotTo(Equal(scheduledLabel(long + "y")))
}
