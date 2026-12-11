// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// New in postgres_exporter_ng, 2026. No copyright line: this is newly written
// code and its holder is not settled, so none is asserted.

package slots

import (
	"testing"
	"time"
)

// one is the key these cases work on.
var one = Key{Kind: Profile, Name: "collector:a"}

// TestASlotNobodyReachedAServerUnderGoesBack is the case this rule exists for.
func TestASlotNobodyReachedAServerUnderGoesBack(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	release, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the admission was refused")
	}
	release(Unreached)

	if s.Holds(one) {
		t.Error("a slot whose only request reached no server is still held")
	}
	if s.Held(Profile) != 0 {
		t.Errorf("%d profile slots held, want none", s.Held(Profile))
	}
}

// TestASlotIsNotTakenWhileAnotherRequestHoldsIt keeps a failing request from
// discarding what a request still running may be about to record.
func TestASlotIsNotTakenWhileAnotherRequestHoldsIt(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	first, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	second, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the second admission was refused")
	}

	first(Unreached)
	if !s.Holds(one) {
		t.Fatal("the slot went while a second request was still holding it")
	}
	second(Reached)
}

// TestTwoRequestsThatBothReachedNothingLeaveNothing is the case the first
// version of this got wrong.
//
// Two requests arrive for a target nothing has been asked about before, they
// overlap, and neither gets through. Counting admissions cannot settle this:
// by the time either of them leaves, the name has been admitted twice, so
// each one sees a name it cannot call its own and leaves it for a window that
// on a build with no limits never comes.
//
// What settles it is that nothing was ever reached under the name. The first
// to leave finds the second still holding and leaves it alone, and the second
// finds itself alone and takes the name back.
func TestTwoRequestsThatBothReachedNothingLeaveNothing(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	first, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	second, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the second admission was refused")
	}

	first(Unreached)
	second(Unreached)

	if s.Holds(one) {
		t.Error("a slot two overlapping requests minted and neither reached a server under is still held")
	}
	if s.Held(Profile) != 0 {
		t.Errorf("%d profile slots held, want none", s.Held(Profile))
	}
}

// TestOneRequestReachingKeepsTheSlotForTheOneThatDidNot is the other half,
// and it is why the rule cannot be a count of what is in flight alone.
//
// Both orders, because the two requests end in whichever order they end in,
// and the answer has to be the same. The one that reached the server leaving
// last is the easy order. The one that reached leaving first is the order
// where the store has to have remembered it.
func TestOneRequestReachingKeepsTheSlotForTheOneThatDidNot(t *testing.T) {
	for _, c := range []struct {
		name  string
		first Outcome
		last  Outcome
	}{
		{"the request that reached the server leaves last", Unreached, Reached},
		{"the request that reached the server leaves first", Reached, Unreached},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

			first, _, ok := s.Admit(one)
			if !ok {
				t.Fatal("the first admission was refused")
			}
			second, _, ok := s.Admit(one)
			if !ok {
				t.Fatal("the second admission was refused")
			}

			first(c.first)
			second(c.last)

			if !s.Holds(one) {
				t.Error("the slot went even though one of the two requests reached the server")
			}
		})
	}
}

// TestASlotAnEarlierRequestReachedUnderIsNotTakenByALaterFailure keeps a
// server that has answered before from losing its place when one later
// request cannot reach it.
//
// A server that answered an hour ago and is unreachable now keeps its place
// in the rotation, and what releases that is the idle window.
func TestASlotAnEarlierRequestReachedUnderIsNotTakenByALaterFailure(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	first, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	first(Reached)

	second, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the second admission was refused")
	}
	second(Unreached)

	if !s.Holds(one) {
		t.Error("a slot an earlier request reached a server under was taken by a later one that did not")
	}
}

// TestARefusalLeavesNoHoldBehind keeps a refused request from pinning a name.
//
// A refused request is given back everything it took. If the hold it took on
// the way to the refusal stayed, the name's own request would release into a
// count that never reaches zero, and the name would sit there for as long as
// the process runs.
func TestARefusalLeavesNoHoldBehind(t *testing.T) {
	s := New(Limits{Profiles: 1, Idle: time.Hour}, nil)

	release, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}

	// A request wanting the held name and a new one, which cannot have the
	// new one and so is refused after taking the held one.
	other := Key{Kind: Profile, Name: "collector:b"}
	if _, refused, ok := s.Admit(one, other); ok {
		t.Fatal("a request past the limit was admitted")
	} else if refused != other {
		t.Fatalf("the refusal names %+v, want %+v", refused, other)
	}

	release(Unreached)
	if s.Holds(one) {
		t.Error("the name is still held after its only request reached no server, because a refusal touched it")
	}
}

// TestTheReleaseOfARefusedRequestDoesNothing covers the request that was
// refused before it reserved anything.
func TestTheReleaseOfARefusedRequestDoesNothing(t *testing.T) {
	s := New(Limits{Profiles: 1, Idle: time.Hour}, nil)

	held, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	refusedRelease, _, ok := s.Admit(Key{Kind: Profile, Name: "collector:b"})
	if ok {
		t.Fatal("a request past the limit was admitted")
	}

	refusedRelease(Unreached)
	if !s.Holds(one) {
		t.Error("a refused request's release took a slot it never held")
	}
	held(Reached)
}

// TestAReleaseCalledTwiceActsOnce guards the second call now that a release
// can retire a name.
//
// A release that ran its work again would decrement a hold it never took and
// retire a name a later request had just been admitted under, which is state
// deleted while its owner is using it.
func TestAReleaseCalledTwiceActsOnce(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	release, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	release(Reached)

	// A later request on the same name, still running.
	later, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the later admission was refused")
	}

	release(Unreached)
	if !s.Holds(one) {
		t.Error("a second call to a release took a slot a later request is holding")
	}
	later(Reached)
}

// TestTheReleaseSaysWhichOfTheTwoHappened is what the owner of the state
// behind a slot is told.
//
// A name that went quiet and a name that never reached its server both lose
// their slot, and they are not the same event. An operator reading the log
// has no other way to tell them apart.
func TestTheReleaseSaysWhichOfTheTwoHappened(t *testing.T) {
	var reasons []string
	s := New(Limits{Profiles: 1, Idle: time.Millisecond}, func(_ Key, reason string, _ map[Key]struct{}) {
		reasons = append(reasons, reason)
	})

	now := time.Now()
	s.WithClock(func() time.Time { return now })

	release, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	release(Unreached)
	if s.Holds(one) {
		t.Fatal("the slot of a request that reached no server is still held")
	}

	// A second name, reached and then left to go quiet.
	other := Key{Kind: Profile, Name: "collector:b"}
	release, _, ok = s.Admit(other)
	if !ok {
		t.Fatal("the second admission was refused")
	}
	release(Reached)
	now = now.Add(time.Hour)
	if swept := s.Sweep(); swept != 1 {
		t.Fatalf("%d slots swept, want the one that went quiet", swept)
	}

	want := []string{ReasonUnreached, ReasonIdle}
	if len(reasons) != len(want) || reasons[0] != want[0] || reasons[1] != want[1] {
		t.Errorf("the releases gave %q, want %q", reasons, want)
	}
}
