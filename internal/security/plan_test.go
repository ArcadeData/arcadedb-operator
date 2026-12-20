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

package security

import (
	"fmt"
	"slices"
	"testing"

	. "github.com/onsi/gomega"

	"github.com/ArcadeData/arcadedb-operator/internal/resources"
)

const (
	oldCopy  = "demo-tls-old"
	newCopy  = "demo-tls-new"
	rollCopy = "demo-tls-roll"
	// bothCopy is the new certificate that still trusts the old CA: the end of a renewal with a new CA.
	bothCopy = "demo-tls-both"

	tokenA   = "demo-cluster-token-a"
	tokenB   = "demo-cluster-token-b"
	tokenArg = "-Darcadedb.ha.clusterToken=not-for-messages"

	annotation = "arcadedb.com/allow-full-restart"
	allStop    = "all members stop"
	available  = "Available"
)

func httpsOn(tls string) resources.Settings {
	return resources.Settings{TLSSecret: tls, HTTPS: true}
}

func encrypted(tls string) resources.Settings {
	return resources.Settings{TLSSecret: tls, HTTPS: true, Replication: true}
}

func replicating(tls string) resources.Settings {
	return resources.Settings{TLSSecret: tls, Replication: true}
}

func withToken(s resources.Settings, secret string, args ...string) resources.Settings {
	s.TokenSecret, s.TokenArgs = secret, args
	return s
}

func TestPlan(t *testing.T) {
	plain := resources.Settings{}
	both := []bool{false, true}
	no, yes := []bool{false}, []bool{true}

	tests := []struct {
		name    string
		in      Input // three members unless set; -1 stands for 0
		allowed []bool
		down    bool // not Available
		mode    Mode
		kind    string
		want    resources.Settings
	}{
		{name: "the same, plain", allowed: both, mode: None},
		{name: "the same, encrypted", in: Input{InUse: encrypted(oldCopy), Want: encrypted(oldCopy), RollCopy: oldCopy},
			allowed: both, mode: None, want: encrypted(oldCopy)},
		{name: "after a new CA the old one stays trusted", allowed: both, mode: None, want: encrypted(bothCopy),
			in: Input{InUse: encrypted(bothCopy), Want: encrypted(newCopy), RollCopy: bothCopy, NewCA: true}},
		{name: "no copy to roll to", allowed: both, mode: None, want: encrypted(oldCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(oldCopy)}},
		{name: "empty token arguments are no change", allowed: both, mode: None,
			in: Input{Want: resources.Settings{TokenArgs: []string{}}}},

		{name: "TLS on", in: Input{Want: encrypted(newCopy)}, allowed: no, mode: Roll, kind: KindHTTPSOn, want: httpsOn(newCopy)},
		{name: "TLS on", in: Input{Want: encrypted(newCopy)}, allowed: yes, mode: FullRestart, kind: KindReplication, want: encrypted(newCopy)},
		{name: "TLS on, not Available", in: Input{Want: encrypted(newCopy)}, allowed: yes, down: true, mode: Blocked, kind: KindReplication},
		{name: "replication on", in: Input{InUse: httpsOn(oldCopy), Want: encrypted(oldCopy), RollCopy: oldCopy},
			allowed: no, mode: Blocked, kind: KindReplication, want: httpsOn(oldCopy)},
		{name: "replication off, HTTPS stays", in: Input{InUse: encrypted(oldCopy), Want: httpsOn(oldCopy), RollCopy: oldCopy},
			allowed: yes, mode: FullRestart, kind: KindReplication, want: httpsOn(oldCopy)},
		{name: "HTTPS on", in: Input{Want: httpsOn(newCopy)}, allowed: both, mode: Roll, kind: KindHTTPSOn, want: httpsOn(newCopy)},
		{name: "HTTPS on keeps the token in use", allowed: no, mode: Roll, kind: KindHTTPSOn, want: withToken(httpsOn(newCopy), tokenA),
			in: Input{InUse: withToken(plain, tokenA), Want: withToken(httpsOn(newCopy), tokenB)}},
		{name: "HTTPS off", in: Input{InUse: httpsOn(oldCopy), RollCopy: oldCopy}, allowed: both, mode: Roll, kind: KindHTTPSOff},
		{name: "HTTPS on with replication in use", in: Input{InUse: replicating(oldCopy), Want: encrypted(oldCopy), RollCopy: oldCopy},
			allowed: no, mode: Blocked, kind: KindHTTPSOn, want: replicating(oldCopy)},
		{name: "HTTPS on with replication in use", in: Input{InUse: replicating(oldCopy), Want: encrypted(oldCopy), RollCopy: oldCopy},
			allowed: yes, mode: FullRestart, kind: KindHTTPSOn, want: encrypted(oldCopy)},
		{name: "an unknown number of members", in: Input{Want: withToken(plain, tokenA), Members: -1}, allowed: no, mode: Blocked, kind: KindToken},
		{name: "a copy nobody mounts is dropped", in: Input{InUse: httpsOn(oldCopy), Want: resources.Settings{TLSSecret: oldCopy}, RollCopy: oldCopy},
			allowed: both, mode: Roll, kind: KindHTTPSOff},
		{name: "TLS off", in: Input{InUse: encrypted(oldCopy), RollCopy: oldCopy}, allowed: no,
			mode: Blocked, kind: KindReplication, want: encrypted(oldCopy)},
		{name: "TLS off", in: Input{InUse: encrypted(oldCopy), Want: resources.Settings{TLSSecret: oldCopy}, RollCopy: oldCopy},
			allowed: yes, mode: FullRestart, kind: KindReplication},

		{name: "renewal", in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: newCopy},
			allowed: both, mode: Roll, kind: KindRenewal, want: encrypted(newCopy)},
		{name: "renewal with a new CA", in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: rollCopy, NewCA: true},
			allowed: both, mode: Roll, kind: KindNewCA, want: encrypted(rollCopy)},
		{name: "renewal and a token change", allowed: no, mode: Roll, kind: KindRenewal, want: withToken(encrypted(newCopy), tokenA),
			in: Input{InUse: withToken(encrypted(oldCopy), tokenA), Want: withToken(encrypted(newCopy), tokenB), RollCopy: newCopy}},
		{name: "renewal and a token change, not Available", allowed: both, down: true, mode: Roll, kind: KindRenewal,
			want: withToken(encrypted(newCopy), tokenA),
			in:   Input{InUse: withToken(encrypted(oldCopy), tokenA), Want: withToken(encrypted(newCopy), tokenB), RollCopy: newCopy}},
		{name: "renewal while TLS waits to go off", in: Input{InUse: encrypted(oldCopy), RollCopy: newCopy},
			allowed: no, mode: Roll, kind: KindRenewal, want: encrypted(newCopy)},
		{name: "renewal before HTTPS off", in: Input{InUse: httpsOn(oldCopy), RollCopy: newCopy},
			allowed: both, mode: Roll, kind: KindRenewal, want: httpsOn(newCopy)},
		{name: "new CA and a token change", allowed: yes, mode: FullRestart, kind: KindToken, want: withToken(encrypted(newCopy), tokenB),
			in: Input{InUse: withToken(encrypted(oldCopy), tokenA), Want: withToken(encrypted(newCopy), tokenB), RollCopy: rollCopy, NewCA: true}},

		{name: "another token", in: Input{InUse: withToken(plain, tokenA), Want: withToken(plain, tokenB)},
			allowed: no, mode: Blocked, kind: KindToken, want: withToken(plain, tokenA)},
		{name: "another token", in: Input{InUse: withToken(plain, tokenA), Want: withToken(plain, tokenB)},
			allowed: yes, mode: FullRestart, kind: KindToken, want: withToken(plain, tokenB)},
		{name: "from the derived token", in: Input{Want: withToken(plain, tokenA)}, allowed: no, mode: Blocked, kind: KindToken},
		{name: "from the derived token", in: Input{Want: withToken(plain, tokenA)}, allowed: yes, mode: FullRestart, kind: KindToken,
			want: withToken(plain, tokenA)},
		{name: "token argument", in: Input{Want: withToken(plain, "", tokenArg)}, allowed: no, mode: Blocked, kind: KindToken},
		{name: "token argument to a Secret", in: Input{InUse: withToken(plain, "", tokenArg), Want: withToken(plain, tokenA)},
			allowed: yes, mode: FullRestart, kind: KindToken, want: withToken(plain, tokenA)},
		{name: "a token change, not Available", in: Input{Want: withToken(plain, tokenA)}, allowed: yes, down: true, mode: Blocked, kind: KindToken},
		{name: "a token change after a failed restart", in: Input{Want: withToken(plain, tokenA), Failed: true}, allowed: yes, down: true,
			mode: FullRestart, kind: KindToken, want: withToken(plain, tokenA)},

		{name: "expired", allowed: no, mode: Blocked, kind: KindExpired, want: encrypted(oldCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: newCopy, Expired: true}},
		{name: "expired, new CA", allowed: yes, mode: FullRestart, kind: KindExpired, want: encrypted(newCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: rollCopy, NewCA: true, Expired: true}},
		// The renewal is recorded, or HTTPS goes off, but members still have the expired certificate.
		{name: "expired on some members", allowed: no, down: true, mode: Blocked, kind: KindExpired, want: encrypted(newCopy),
			in: Input{InUse: encrypted(newCopy), Want: encrypted(newCopy), RollCopy: newCopy, Expired: true}},
		{name: "expired on some members", allowed: yes, down: true, mode: FullRestart, kind: KindExpired, want: encrypted(newCopy),
			in: Input{InUse: encrypted(newCopy), Want: encrypted(newCopy), RollCopy: newCopy, Expired: true}},
		{name: "expired while HTTPS goes off", allowed: yes, down: true, mode: FullRestart, kind: KindExpired,
			in: Input{InUse: resources.Settings{TLSSecret: oldCopy}, RollCopy: oldCopy, Expired: true}},
		{name: "expired, not Available", allowed: no, down: true, mode: Blocked, kind: KindExpired, want: httpsOn(oldCopy),
			in: Input{InUse: httpsOn(oldCopy), Want: httpsOn(newCopy), RollCopy: newCopy, Expired: true}},
		{name: "expired, not Available", allowed: yes, down: true, mode: FullRestart, kind: KindExpired, want: httpsOn(newCopy),
			in: Input{InUse: httpsOn(oldCopy), Want: httpsOn(newCopy), RollCopy: newCopy, Expired: true}},

		// No roll runs while a failed full restart is open, and the template must not move without the annotation.
		{name: "HTTPS off after a failed restart", in: Input{InUse: httpsOn(oldCopy), RollCopy: oldCopy, Failed: true},
			allowed: no, down: true, mode: Blocked, kind: KindHTTPSOff, want: httpsOn(oldCopy)},
		{name: "HTTPS off after a failed restart", in: Input{InUse: httpsOn(oldCopy), RollCopy: oldCopy, Failed: true},
			allowed: yes, down: true, mode: FullRestart, kind: KindHTTPSOff},
		{name: "renewal after a failed restart", allowed: no, down: true, mode: Blocked, kind: KindRenewal, want: encrypted(oldCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: newCopy, Failed: true}},
		{name: "renewal after a failed restart", allowed: yes, down: true, mode: FullRestart, kind: KindRenewal, want: encrypted(newCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: newCopy, Failed: true}},
		{name: "nothing to undo after a failed restart", in: Input{InUse: httpsOn(oldCopy), Want: httpsOn(oldCopy), RollCopy: oldCopy, Failed: true},
			allowed: both, down: true, mode: None, want: httpsOn(oldCopy)},

		{name: "one member, everything", allowed: both, mode: FullRestart, kind: KindReplication, want: withToken(encrypted(newCopy), tokenA),
			in: Input{Want: withToken(encrypted(newCopy), tokenA), Members: 1}},
		{name: "one member, HTTPS on", in: Input{Want: httpsOn(newCopy), Members: 1}, allowed: both, mode: FullRestart, kind: KindHTTPSOn,
			want: httpsOn(newCopy)},
		{name: "one member, HTTPS off", in: Input{InUse: httpsOn(oldCopy), RollCopy: oldCopy, Members: 1}, allowed: both, mode: FullRestart,
			kind: KindHTTPSOff},
		{name: "one member, renewal", allowed: both, mode: FullRestart, kind: KindRenewal, want: encrypted(newCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: newCopy, Members: 1}},
		{name: "one member, new CA", allowed: both, mode: FullRestart, kind: KindNewCA, want: encrypted(newCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: rollCopy, NewCA: true, Members: 1}},
		{name: "one member, not Available", in: Input{Want: encrypted(newCopy), Members: 1}, allowed: both, down: true, mode: Blocked,
			kind: KindReplication},
		{name: "one member, not Available, expired", allowed: both, down: true, mode: FullRestart, kind: KindExpired, want: encrypted(newCopy),
			in: Input{InUse: encrypted(oldCopy), Want: encrypted(newCopy), RollCopy: newCopy, Expired: true, Members: 1}},
		{name: "one member, not Available, failed", in: Input{InUse: encrypted(oldCopy), RollCopy: oldCopy, Failed: true, Members: 1},
			allowed: both, down: true, mode: FullRestart, kind: KindReplication},
	}
	for _, tt := range tests {
		for _, allowed := range tt.allowed {
			t.Run(fmt.Sprintf("%s, allowed=%t", tt.name, allowed), func(t *testing.T) {
				g := NewWithT(t)
				in := tt.in
				in.Allowed, in.Available = allowed, !tt.down
				switch in.Members {
				case 0:
					in.Members = 3
				case -1:
					in.Members = 0
				}
				step := Plan(in)
				g.Expect(step.Mode).To(Equal(tt.mode))
				g.Expect(step.Kind).To(Equal(tt.kind))
				g.Expect(step.Settings).To(Equal(tt.want))
				checkMessage(g, in, step)
			})
		}
	}
}

// checkMessage checks what a user is told, which only a blocked change needs.
func checkMessage(g *WithT, in Input, step Step) {
	if step.Mode != Blocked {
		g.Expect(step.Message).To(BeEmpty())
		return
	}
	g.Expect(step.Message).NotTo(ContainSubstring("not-for-messages"), "the token")
	g.Expect(step.Message).To(ContainSubstring(allStop))
	if in.Allowed || in.Members == 1 {
		g.Expect(step.Message).NotTo(ContainSubstring(annotation), "nothing to set")
	} else {
		g.Expect(step.Message).To(ContainSubstring(annotation))
	}
	if !in.Available && !in.Expired && !in.Failed {
		g.Expect(step.Message).To(ContainSubstring(available))
	}
}

func TestPlanMessageNamesEveryChange(t *testing.T) {
	g := NewWithT(t)
	step := Plan(Input{
		InUse: encrypted(oldCopy), Want: withToken(resources.Settings{}, tokenA), RollCopy: oldCopy, Members: 3, Available: true,
	})
	g.Expect(step.Message).To(Equal("a full restart is needed for: turning the encryption of the replication off, " +
		"changing the cluster token, turning HTTPS off. In it all members stop, and the databases are unavailable until " +
		"they are back. To allow it, set the annotation arcadedb.com/allow-full-restart: \"true\""))
}

// simulation is what the caller does between two calls of Plan.
type simulation struct {
	in    Input
	rolls []string // the copies a renewal goes through, one roll each
}

func (s *simulation) observe() {
	s.in.RollCopy = s.in.InUse.TLSSecret
	if i := slices.Index(s.rolls, s.in.InUse.TLSSecret); i >= 0 && i < len(s.rolls)-1 {
		s.in.RollCopy = s.rolls[i+1]
	}
	s.in.NewCA = s.in.RollCopy != s.in.Want.TLSSecret
	s.in.Expired = s.in.Expired && s.in.InUse.TLSSecret == oldCopy
}

// follow applies the steps until there is none to take, and returns the last one and how many were taken.
func (s *simulation) follow(g *WithT) (last Step, taken int) {
	const limit = 4
	for ; taken <= limit; taken++ {
		s.observe()
		step, before := Plan(s.in), s.in
		where := fmt.Sprintf("%+v of %+v", step, before)
		checkMessage(g, before, step)
		switch step.Mode {
		case None, Blocked:
			g.Expect(step.Settings).To(Equal(before.InUse), where)
			return step, taken
		case Roll:
			g.Expect(before.Members).To(BeNumerically(">", 1), where)
			g.Expect(before.Failed || before.Expired).To(BeFalse(), where)
			// Members in the old and the new state work together.
			g.Expect(step.Settings.Replication).To(Equal(before.InUse.Replication), where)
			g.Expect(step.Settings.TokenSecret).To(Equal(before.InUse.TokenSecret), where)
			g.Expect(step.Settings.TokenArgs).To(Equal(before.InUse.TokenArgs), where)
			if step.Settings.HTTPS == before.InUse.HTTPS {
				g.Expect(step.Settings.TLSSecret).To(Equal(before.RollCopy), where)
				g.Expect(step.Settings.TLSSecret).NotTo(Equal(before.InUse.TLSSecret), where)
			} else {
				g.Expect(before.InUse.Replication).To(BeFalse(), where)
			}
		case FullRestart:
			g.Expect(before.Allowed || before.Members == 1).To(BeTrue(), where)
			g.Expect(before.Available || before.Expired || before.Failed).To(BeTrue(), where)
			s.in.Failed = false
		}
		g.Expect(step.Settings.UsesTLS()).To(Equal(step.Settings.TLSSecret != ""), where)
		s.in.InUse = step.Settings
	}
	g.Expect(taken).To(BeNumerically("<=", limit), "no end: %+v", s.in)
	return last, taken
}

// TestPlanEnds follows the steps from every plausible state to every plausible wish.
func TestPlanEnds(t *testing.T) {
	g := NewWithT(t)
	bools := []bool{false, true}
	tlsModes := []func(string) resources.Settings{
		func(string) resources.Settings { return resources.Settings{} }, httpsOn, encrypted, replicating,
	}
	tokens := []func(resources.Settings) resources.Settings{
		func(s resources.Settings) resources.Settings { return s },
		func(s resources.Settings) resources.Settings { return withToken(s, tokenA) },
		func(s resources.Settings) resources.Settings { return withToken(s, tokenB) },
		func(s resources.Settings) resources.Settings { return withToken(s, "", tokenArg) },
	}
	renewals := [][]string{
		{oldCopy},                     // none
		{oldCopy, newCopy},            // the same CA
		{oldCopy, rollCopy, bothCopy}, // a new CA
	}

	var inputs []simulation
	for _, inUseTLS := range tlsModes {
		for _, inUseToken := range tokens {
			for _, wantTLS := range tlsModes {
				for _, wantToken := range tokens {
					for _, rolls := range renewals {
						source := newCopy
						if len(rolls) == 1 {
							source = oldCopy
						}
						inUse := inUseToken(inUseTLS(oldCopy))
						for _, expired := range bools {
							if expired && (!inUse.UsesTLS() || len(rolls) == 1) {
								continue
							}
							for _, failed := range bools {
								inputs = append(inputs, simulation{rolls: rolls, in: Input{
									InUse: inUse, Want: wantToken(wantTLS(source)), Expired: expired, Failed: failed,
								}})
							}
						}
					}
				}
			}
		}
	}

	for _, input := range inputs {
		for _, members := range []int32{1, 2, 3, 5} {
			for _, allowed := range bools {
				for _, isAvailable := range bools {
					s := input
					s.in.Members, s.in.Allowed, s.in.Available = members, allowed, isAvailable
					start := s.in
					last, taken := s.follow(g)
					where := fmt.Sprintf("from %+v to %+v", start, s.in)

					if isAvailable && (allowed || members == 1) {
						g.Expect(last.Mode).To(Equal(None), where)
						// The two rolls of a new CA and HTTPS off.
						g.Expect(taken).To(BeNumerically("<=", 3), where)
					}
					if last.Mode == None {
						end := s.in.InUse
						end.TLSSecret = s.in.Want.TLSSecret // bothCopy stays until the next renewal
						g.Expect(end).To(Equal(s.in.Want), where)
					}
					if last.Mode == Blocked && members > 1 && !s.in.Expired && !s.in.Failed {
						g.Expect(s.in.InUse.TLSSecret).To(Equal(s.in.RollCopy), "a renewal was held back "+where)
					}
				}
			}
		}
	}
}
