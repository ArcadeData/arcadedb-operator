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

// Package security decides how a running cluster gets from the TLS and token settings in use to the wanted ones.
package security

import (
	"slices"
	"strings"

	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

// AnnotationAllowFullRestart allows one full restart. Without it no cluster of more than one member is stopped.
const AnnotationAllowFullRestart = "arcadedb.com/allow-full-restart"

// Mode is how a change is applied.
type Mode int

const (
	// None: there is nothing to change.
	None Mode = iota
	// Roll restarts one member at a time. Members on the old and on the new settings work together.
	Roll
	// FullRestart stops all members and starts them on the new settings.
	FullRestart
	// Blocked: a change waits for the annotation or for the cluster.
	Blocked
)

// The kinds of change. A full restart that makes several has the kind of the one that needs it most.
const (
	KindRenewal     = "Renewal"
	KindNewCA       = "NewCA"
	KindHTTPSOn     = "HTTPSOn"
	KindHTTPSOff    = "HTTPSOff"
	KindReplication = "Replication"
	KindToken       = "Token"
	KindExpired     = "Expired"
)

// Input is what the decision rests on. The material of every copy it names must have passed the checks: while the source is
// not good, the caller passes the TLS settings in use as the wanted ones.
type Input struct {
	// InUse and Want are compared. InUse is what every member runs, or is being rolled to: before the caller applies a
	// Renewal or NewCA step, InUse must have reached every member. Want.TLSSecret is the copy of the source as it is.
	InUse, Want resources.Settings
	// RollCopy is the copy the members may roll to next. It equals InUse.TLSSecret when there is none.
	RollCopy string
	// NewCA is true when RollCopy is not Want.TLSSecret.
	NewCA bool
	// Expired is true when a member runs on an expired certificate, no roll can replace it, and Want can start. The member may
	// be one that InUse has not reached, also when InUse has no TLS any more.
	Expired bool
	// Members is the number of running members. Only exactly one needs no permission: 0 is a number that is not known.
	Members int32
	// Allowed is true when the annotation is set.
	Allowed bool
	// Available is the condition of the cluster.
	Available bool
	// Failed is true when the last full restart failed.
	Failed bool
}

// Step is the next step, and the only one: what is left after it is found by the next call.
type Step struct {
	Mode Mode
	Kind string
	// Settings are those to render from now on. With None and Blocked they are those in use.
	Settings resources.Settings
	// Message tells the user what a Blocked change waits for.
	Message string
}

// change is one difference between the settings in use and the wanted ones.
type change struct{ kind, text string }

// Plan returns the next step.
func Plan(in Input) Step {
	changes, full := pending(in)
	if len(changes) == 0 {
		return Step{Mode: None, Settings: in.InUse}
	}
	// A single member has no peers to disagree with, so one restart does everything and needs no permission.
	single := in.Members == 1
	// No roll gets anywhere with a single member, an expired certificate or a failed full restart.
	noRoll := single || in.Failed || in.Expired
	full = full || noRoll

	allowed := in.Allowed || single
	if full && allowed && mayStart(in) {
		return Step{Mode: FullRestart, Kind: changes[0].kind, Settings: mounted(in.Want)}
	}
	if !noRoll {
		// A renewal is never held back by another change.
		if kind := renewal(in); kind != "" {
			s := in.InUse
			s.TLSSecret = in.RollCopy
			return Step{Mode: Roll, Kind: kind, Settings: s}
		}
		// HTTPS does not roll ahead of a full restart that is allowed and will turn it on or off as well.
		restartNext := full && allowed
		if kind := httpsChange(in); kind != "" && !restartNext && !in.InUse.Replication {
			s := in.InUse
			s.HTTPS, s.TLSSecret = in.Want.HTTPS, in.Want.TLSSecret
			return Step{Mode: Roll, Kind: kind, Settings: mounted(s)}
		}
	}
	return Step{Mode: Blocked, Kind: changes[0].kind, Settings: in.InUse, Message: message(in, changes, allowed)}
}

// pending are the changes to make, the one that gives a full restart its kind first. full is true when members with and
// without one of them cannot work together.
func pending(in Input) (changes []change, full bool) {
	if in.Expired {
		changes = append(changes, change{KindExpired, "replacing the expired certificate"})
	}
	if in.InUse.Replication != in.Want.Replication {
		changes = append(changes, change{KindReplication, "turning the encryption of the replication " + onOff(in.Want.Replication)})
		full = true
	}
	if in.InUse.TokenSecret != in.Want.TokenSecret || !slices.Equal(in.InUse.TokenArgs, in.Want.TokenArgs) {
		changes = append(changes, change{KindToken, "changing the cluster token"})
		full = true
	}
	if kind := httpsChange(in); kind != "" {
		changes = append(changes, change{kind, "turning HTTPS " + onOff(in.Want.HTTPS)})
		// With encrypted replication HTTPS does not roll, so it would wait for ever.
		full = full || in.InUse.Replication
	}
	if kind := renewal(in); kind != "" && !in.Expired {
		changes = append(changes, change{kind, "renewing the certificate"})
	}
	return changes, full
}

// renewal does not compare with Want.TLSSecret: after a new CA the members stay on a copy that trusts the old one too.
func renewal(in Input) string {
	switch {
	case !in.InUse.UsesTLS() || in.RollCopy == "" || in.RollCopy == in.InUse.TLSSecret:
		return ""
	case in.NewCA:
		return KindNewCA
	default:
		return KindRenewal
	}
}

func httpsChange(in Input) string {
	switch {
	case in.InUse.HTTPS == in.Want.HTTPS:
		return ""
	case in.Want.HTTPS:
		return KindHTTPSOn
	default:
		return KindHTTPSOff
	}
}

// mayStart: a full restart of a cluster that is not Available could hide what is wrong with it, unless it is the way out.
func mayStart(in Input) bool { return in.Available || in.Expired || in.Failed }

// mounted drops a copy of the certificate that no pod would mount.
func mounted(s resources.Settings) resources.Settings {
	if !s.UsesTLS() {
		s.TLSSecret = ""
	}
	return s
}

func message(in Input, changes []change, allowed bool) string {
	texts := make([]string, len(changes))
	for i, c := range changes {
		texts[i] = c.text
	}
	msg := "a full restart is needed for: " + strings.Join(texts, ", ") +
		". In it all members stop, and the databases are unavailable until they are back"
	if !allowed {
		msg += ". To allow it, set the annotation " + AnnotationAllowFullRestart + ": \"true\""
	}
	if !mayStart(in) {
		msg += ". It waits until the cluster is Available"
	}
	return msg
}

func onOff(on bool) string {
	if on {
		return "on"
	}
	return "off"
}
