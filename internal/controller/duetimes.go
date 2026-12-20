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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // the operator image may have no time zone files

	"github.com/robfig/cron/v3"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	reasonInvalidSchedule = "InvalidSchedule"
	reasonInvalidTimeZone = "InvalidTimeZone"

	nameHashLength = 10
)

// dueTimes are the moments a cron expression is due in a time zone.
//
// The expression is evaluated on the wall clock, as if it had no changes, and each result is then looked up in the zone.
// So the change to daylight saving time works like this: a wall clock time that is left out gives no run that day, and one
// that occurs twice gives a run the first time only. An hourly schedule pauses for the repeated hour.
type dueTimes struct {
	spec cron.Schedule
	zone *time.Location
}

// parseDueTimes returns a *runError when the expression or the zone is invalid, or the expression is never due after now.
func parseDueTimes(expression, zone string, now time.Time) (*dueTimes, error) {
	expression = strings.TrimSpace(expression)
	// The parser would accept a zone in the expression, and panic on one without anything behind it.
	if strings.HasPrefix(expression, "TZ=") || strings.HasPrefix(expression, "CRON_TZ=") {
		return nil, &runError{reasonInvalidSchedule, fmt.Sprintf("schedule %q has a time zone in it: use timeZone", expression)}
	}
	spec, err := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow).Parse(expression)
	if err != nil {
		return nil, &runError{reasonInvalidSchedule, fmt.Sprintf("schedule %q is not a cron expression: %v", expression, err)}
	}
	if zone == "" {
		zone = "UTC"
	}
	loc, err := time.LoadLocation(zone)
	switch {
	case err != nil:
		return nil, &runError{reasonInvalidTimeZone, fmt.Sprintf("timeZone %q is not an IANA time zone: %v", zone, err)}
	case loc == time.Local:
		return nil, &runError{reasonInvalidTimeZone, fmt.Sprintf("timeZone %q is not an IANA time zone", zone)}
	}
	due := &dueTimes{spec: spec, zone: loc}
	if due.next(now).IsZero() {
		return nil, &runError{reasonInvalidSchedule, fmt.Sprintf("schedule %q is never due in the next five years", expression)}
	}
	return due, nil
}

// next returns the first due time after t, or zero when there is none within five years.
func (d *dueTimes) next(t time.Time) time.Time {
	l := t.In(d.zone)
	wall := time.Date(l.Year(), l.Month(), l.Day(), l.Hour(), l.Minute(), l.Second(), 0, time.UTC)
	for {
		// Goes round again only for the times within one clock change.
		if wall = d.spec.Next(wall); wall.IsZero() {
			return time.Time{}
		}
		if at, ok := d.moment(wall); ok && at.After(t) {
			return at
		}
	}
}

// moment returns when the clocks of the zone first show wall, and false when they never do.
func (d *dueTimes) moment(wall time.Time) (time.Time, bool) {
	at := time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), 0, 0, d.zone)
	if at.Day() != wall.Day() || at.Hour() != wall.Hour() || at.Minute() != wall.Minute() {
		return time.Time{}, false
	}
	// time.Date does not say which one it returns of a time that occurs twice.
	if change, _ := at.ZoneBounds(); !change.IsZero() {
		_, before := change.Add(-time.Second).Zone()
		_, after := at.Zone()
		if first := at.Add(time.Duration(after-before) * time.Second); first.Before(change) && before > after {
			return first, true
		}
	}
	return at, true
}

// last returns the latest due time after since and not after now, or zero. It bisects, so it takes some dozens of steps at
// most, also for a schedule that is due every minute and was not looked at for a year.
func (d *dueTimes) last(since, now time.Time) time.Time {
	var latest time.Time
	// No due time is in (until, now], and latest is the last one known. Two due times are at least a minute apart.
	for from, until := since, now; !until.Before(from); {
		at := d.next(from)
		if !at.IsZero() && !at.After(now) {
			latest, since = at, at
		} else {
			until = from
		}
		if until.Sub(since) < time.Minute {
			break
		}
		from = since.Add(until.Sub(since) / 2)
	}
	return latest
}

// scheduledName is the name of the backup of a schedule that is due at the given time. It depends on these two only, so
// that the same backup is never created twice.
func scheduledName(schedule string, due time.Time) string {
	suffix := "-" + strconv.FormatInt(due.Unix()/60, 10)
	return shortened(schedule, validation.DNS1123SubdomainMaxLength-len(suffix)) + suffix
}

// dueOfName is the due time in a name of scheduledName, zero for another name.
func dueOfName(backup string) time.Time {
	minute, err := strconv.ParseInt(backup[strings.LastIndex(backup, "-")+1:], 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.Unix(minute*60, 0)
}

// scheduledLabel is the value of a label that stands for the name of an object.
func scheduledLabel(name string) string { return shortened(name, validation.LabelValueMaxLength) }

// shortened returns name, or when it is longer than limit its beginning and a hash of all of it.
func shortened(name string, limit int) string {
	if len(name) <= limit {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return strings.TrimRight(name[:limit-nameHashLength-1], "-.") + "-" + hex.EncodeToString(sum[:])[:nameHashLength]
}
