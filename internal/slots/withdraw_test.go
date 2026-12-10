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

// TestASlotOneRequestMintedAndNothingHoldsGoesBack is the case the withdrawal
// exists for.
func TestASlotOneRequestMintedAndNothingHoldsGoesBack(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	release, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	release()

	if !s.Withdraw(one) {
		t.Fatal("a slot one request minted and gave back was not withdrawn")
	}
	if s.Held(Profile) != 0 {
		t.Errorf("%d profile slots held after the withdrawal, want none", s.Held(Profile))
	}
}

// TestASlotStillHeldIsNotWithdrawn keeps a slot from going while a request is
// working under it.
//
// The name here has been admitted once and that one admission has not been
// given back, which is the case the other condition cannot catch. A caller
// that asks for the withdrawal before releasing its own hold is asking for a
// slot it is still using to be taken away, and the answer is no.
//
// Both handlers register the withdrawal before the release, so it runs after
// it. This is what happens if one stops doing that.
func TestASlotStillHeldIsNotWithdrawn(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	release, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the admission was refused")
	}

	if s.Withdraw(one) {
		t.Error("a slot its own request is still holding was withdrawn")
	}
	if !s.Holds(one) {
		t.Error("the slot went while a request was still holding it")
	}

	// And once the hold is back, it goes.
	release()
	if !s.Withdraw(one) {
		t.Error("the slot did not go once nothing was holding it")
	}
}

// TestASlotAnotherRequestIsHoldingIsNotWithdrawn is the same guard with two
// requests on one name.
//
// One failing and one succeeding on the same target is the whole reason this
// is here. Without it the failing one takes the slot the succeeding one is
// working under.
func TestASlotAnotherRequestIsHoldingIsNotWithdrawn(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	first, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	// A second request joins the same name and is still working.
	second, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the second admission was refused")
	}
	first()

	if s.Withdraw(one) {
		t.Error("a slot another request is holding was withdrawn")
	}
	if !s.Holds(one) {
		t.Error("the slot went while a request was still holding it")
	}
	second()
}

// TestASlotAnEarlierRequestEstablishedIsNotWithdrawn keeps a server that has
// answered before from losing its place when one later request cannot reach
// it.
func TestASlotAnEarlierRequestEstablishedIsNotWithdrawn(t *testing.T) {
	s := New(Limits{Profiles: 2, Idle: time.Hour}, nil)

	// An earlier request that reached the server.
	first, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the first admission was refused")
	}
	first()

	// A later one that did not, which gives its hold back and then asks for
	// the slot to go.
	second, _, ok := s.Admit(one)
	if !ok {
		t.Fatal("the second admission was refused")
	}
	second()

	if s.Withdraw(one) {
		t.Error("a slot an earlier request established was withdrawn by a later one")
	}
	if !s.Holds(one) {
		t.Error("the slot an earlier request established is gone")
	}
}

// TestARefusalDoesNotCountAsAnAdmission keeps a stream of refusals from
// making an established name look used.
//
// A refused request is given back everything it took. If the count it raised
// stayed raised, a name whose own creator later failed to reach the server
// could no longer take its slot back, and enough refusals would pin any name
// in the store for ever.
func TestARefusalDoesNotCountAsAnAdmission(t *testing.T) {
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

	release()
	if !s.Withdraw(one) {
		t.Error("the name its creator minted could not be taken back after a refusal touched it")
	}
}

// TestWithdrawingANameNothingHoldsDoesNothing covers the request that was
// refused before it reserved anything.
func TestWithdrawingANameNothingHoldsDoesNothing(t *testing.T) {
	s := New(Limits{Profiles: 1, Idle: time.Hour}, nil)

	if s.Withdraw(one) {
		t.Error("a name that holds no slot reported one withdrawn")
	}
	if s.Held(Profile) != 0 {
		t.Errorf("%d profile slots held, want none", s.Held(Profile))
	}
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
	release()
	if !s.Withdraw(one) {
		t.Fatal("the slot was not withdrawn")
	}

	// A second name, left to go quiet.
	other := Key{Kind: Profile, Name: "collector:b"}
	release, _, ok = s.Admit(other)
	if !ok {
		t.Fatal("the second admission was refused")
	}
	release()
	now = now.Add(time.Hour)
	if swept := s.Sweep(); swept != 1 {
		t.Fatalf("%d slots swept, want the one that went quiet", swept)
	}

	want := []string{ReasonUnreached, ReasonIdle}
	if len(reasons) != len(want) || reasons[0] != want[0] || reasons[1] != want[1] {
		t.Errorf("the releases gave %q, want %q", reasons, want)
	}
}
