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

// Package slots admits a bounded number of the things nothing else can bound.
//
// Most of what this exporter remembers between scrapes is bounded by what a
// server says it has, and a complete catalogue read is what removes the rest.
// Two things have no such authority. A collection profile is whatever set of
// collectors a request asks for, and a probe target is whatever connection a
// request names. Both are minted by whoever can reach the endpoint, so without
// a limit the state behind them grows for as long as the process runs.
//
// What this does is admission, not eviction. A name that holds a slot keeps it
// until it stops being asked for, and a name arriving when every slot is held
// is refused rather than let in at the cost of one already there.
//
// Least recently used was tried on paper and gives no guarantee at all. With
// two slots and three profiles asked for in turn, every one of them is regular
// and every one loses its state before its next request, and a stream of new
// names evicts an established one just as easily. An eviction rule that can be
// driven from outside is not a rule.
//
// What admission guarantees is that nothing another requester does takes a
// slot away. The only thing that frees one is its own holder going quiet for
// longer than the idle window.
//
// One name never gets that far. A slot every request that ever held it failed
// to reach the server under is about nothing, and it goes when the last of
// them leaves rather than waiting out a window that on a build with no limits
// configured never comes.
//
// That guarantee is conditional on the window, and the condition matters. A
// job whose interval is longer than the window loses its slot between its own
// requests, every time, and then competes for admission like a newcomer. The
// window belongs above the longest scrape interval the deployment supports.
package slots

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// The engines, which choose their collectors independently. A selection in one
// is not a selection in the other, so the engine is part of a profile's name.
const (
	// EngineQuery is the custom-query engine, whose jobs are the built-in
	// exporter and each resolution.
	EngineQuery = "query"
	// EngineCollector is the namespaced collectors, whose jobs are the
	// collectors themselves.
	EngineCollector = "collector"
)

// Selection is the canonical form of a set of collector names, which is what
// a profile is called.
//
// Sorted, so the same collectors in another order are the same profile and
// hold the same slot. Built from the names rather than from a count, so a set
// that gains or loses a collector is a different profile.
func Selection(names []string) string {
	sorted := make([]string, len(names))
	copy(sorted, names)
	sort.Strings(sorted)
	return strings.Join(sorted, ",")
}

// Kind separates the two things being admitted, so a profile and a connection
// context of the same name are not the same slot and do not share a limit.
type Kind string

const (
	// Profile is one engine's canonical set of collectors for a request.
	Profile Kind = "profile"
	// Context is one connection a request named, which is the probe path.
	Context Kind = "context"
)

// Why a slot was released, which the owner of the state behind it is told so
// it can say which of the two happened.
const (
	// ReasonIdle is a name nobody has asked about for longer than the window.
	// What it was keeping is history that stopped being read.
	ReasonIdle = "went quiet"
	// ReasonUnreached is a name whose only request never reached the server.
	// What it was keeping was never about anything.
	ReasonUnreached = "never reached its server"
)

// Outcome is what a request's work came to, which it says when it gives its
// slots back because the store cannot see it for itself.
//
// One question only: was a connection to the server opened. A collector that
// failed on a server somebody reached is an ordinary failure and the request
// still learned where that server's rotation had got to.
type Outcome int

const (
	// Unreached is a request whose work opened no connection. The zero value,
	// so a caller that says nothing says this, and what that leaves behind is
	// nothing. That is the safer way round: forgetting to say Reached costs a
	// schedule the next request rebuilds, and forgetting to say Unreached is
	// the unbounded state this is here to stop.
	Unreached Outcome = iota
	// Reached is a request that opened one. The name it holds is about a
	// server somebody has spoken to, so from then on the window decides when
	// it goes.
	Reached
)

// Key is one thing admitted.
type Key struct {
	Kind Kind
	Name string
}

// Limits is how many of each may hold a slot, and how long a slot survives
// without being asked for.
//
// Zero means no limit is configured, and then nothing is refused and nothing
// is released. A process takes the three from Defaults unless its
// configuration file says otherwise, so zero is what a caller building this
// by hand gets rather than what the exporter runs with.
type Limits struct {
	Profiles int
	Contexts int
	Idle     time.Duration
}

// Defaults are the three values the exporter runs with when nothing says
// otherwise, approved on 2026-12-11.
//
// They bound the two things nothing else bounds without refusing anything a
// known deployment asks for. A PMM-managed process takes one profile slot and
// no probe connections. The window is above any scrape interval PMM can be
// set to, and a job slower than the window does not break, it loses its
// schedule between its own requests and starts its database list again.
//
// What they cost is small. Measured through the real handlers, 64 profiles
// and 256 probe connections hold 1.35 MB of schedules over 100 databases and
// 12.42 MB over a thousand.
//
// Numbers rather than no limit, because a collection profile and a probe
// target are minted by whoever can reach the endpoint, and without a limit
// the state behind them grows for as long as the process runs. An operator
// whose deployment needs more writes more in the state section.
func Defaults() Limits {
	return Limits{
		Profiles: 64,
		Contexts: 256,
		Idle:     24 * time.Hour,
	}
}

// Validate checks the values and the relationship between them.
//
// At startup rather than at admission time. A configuration that cannot work
// should stop the exporter starting, not produce refusals nobody connects to
// what was written.
func (l Limits) Validate() error {
	if l.Profiles < 0 {
		return fmt.Errorf("profiles is %d: it cannot be negative", l.Profiles)
	}
	if l.Contexts < 0 {
		return fmt.Errorf("probe_connections is %d: it cannot be negative", l.Contexts)
	}
	if l.Idle < 0 {
		return fmt.Errorf("idle is %s: it cannot be negative", l.Idle)
	}
	if (l.Profiles > 0 || l.Contexts > 0) && l.Idle == 0 {
		// A cap with no window never gives a slot back, so the first names to
		// arrive hold theirs for the life of the process and every later one
		// is refused for ever. That is not a limit, it is a lockout.
		return fmt.Errorf("a limit is set and idle is not: without it no slot is ever released, " +
			"so once the limit is reached every new profile or probe connection is refused for as long as the process runs")
	}
	return nil
}

// Store holds the slots.
type Store struct {
	mtx    sync.Mutex
	limits Limits
	slots  map[Key]*slot
	// now is the clock, which tests replace. Times are only ever compared
	// with each other through Sub, which uses the monotonic reading, so a
	// system clock that steps does not release a slot early or hold one
	// forever.
	now func() time.Time
	// onRelease is told about a slot that is going, and why, so its owner can
	// drop what that name alone was keeping. The reason is passed because the
	// two ways a slot goes are not the same event: one name went quiet for
	// longer than the window, and the other never reached its server at all.
	//
	// It is handed the names that still hold a slot, because it runs with
	// this store's lock held and so cannot ask. Asking would mean reaching
	// back into here from the stores it is about to change, and those are the
	// stores this call reaches into, which is the pair of orders a deadlock
	// is made of.
	onRelease func(k Key, reason string, stillHeld map[Key]struct{})
}

type slot struct {
	// inFlight counts the requests holding this slot right now. A slot in use
	// is never released, whatever the window says.
	inFlight int
	// used is when a request last asked for this slot.
	used time.Time
	// reached records that some request holding this name opened a connection
	// to the server. Once it is set it stays set, because what it answers is
	// whether this name has ever been about a server anybody spoke to.
	//
	// A slot nothing is holding and nothing has reached under is a name this
	// process knows nothing about, and it goes with whatever it was keeping.
	// That is the whole of the ownership rule: not who minted it, which
	// cannot separate two requests that both failed on a new name, but
	// whether anything came of it.
	reached bool
}

// New returns a store. onRelease may be nil.
func New(l Limits, onRelease func(k Key, reason string, stillHeld map[Key]struct{})) *Store {
	return &Store{limits: l, slots: map[Key]*slot{}, now: time.Now, onRelease: onRelease}
}

// WithClock replaces the clock, for tests.
func (s *Store) WithClock(now func() time.Time) *Store {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	s.now = now
	return s
}

// Admit takes every slot a request needs, or none of them.
//
// All of them together, because a request that holds a profile slot and is
// then refused a context slot has reserved state it will never use, and
// repeating that is a way to fill the store with names nothing is scraping.
// On a refusal everything this call took is given back before it returns, so a
// rejected request leaks nothing.
//
// The same key twice in one call is one slot held once.
//
// It returns the key that could not be admitted, which is what a refusal
// should say. The release is safe to call once; calling it on a refusal does
// nothing.
//
// The release takes the request's outcome, and giving back the last hold on a
// name nothing ever reached a server under retires it there and then, with
// whatever it was keeping. The two happen under one lock on purpose. Marking
// the outcome and then releasing the hold leaves a gap in which a request
// that failed on the same name sees nothing holding it and nothing reached,
// and takes away the state the succeeding request is about to record.
func (s *Store) Admit(keys ...Key) (release func(Outcome), refused Key, ok bool) {
	if s == nil {
		return func(Outcome) {}, Key{}, true
	}
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return s.admit(keys)
}

// admit does the work. The caller holds the lock.
func (s *Store) admit(keys []Key) (release func(Outcome), refused Key, ok bool) {
	now := s.now()
	taken := make([]Key, 0, len(keys))
	// The slots this call brought into being, as against the ones it joined.
	// A rollback that only gave back the holds would leave those behind, so a
	// client sending requests that are always refused would still fill the
	// store with the names it asked for first.
	created := make(map[Key]struct{}, len(keys))
	rollback := func() {
		for _, k := range taken {
			if _, mine := created[k]; mine {
				delete(s.slots, k)
				continue
			}
			if held, ok := s.slots[k]; ok && held.inFlight > 0 {
				held.inFlight--
			}
		}
	}

	seen := make(map[Key]struct{}, len(keys))
	for _, k := range keys {
		if _, repeat := seen[k]; repeat {
			continue
		}
		seen[k] = struct{}{}

		if held, ok := s.slots[k]; ok {
			held.inFlight++
			held.used = now
			taken = append(taken, k)
			continue
		}
		if !s.admitNew(k, now) {
			rollback()
			return func(Outcome) {}, k, false
		}
		s.slots[k] = &slot{inFlight: 1, used: now}
		created[k] = struct{}{}
		taken = append(taken, k)
	}

	var once sync.Once
	return func(outcome Outcome) {
		once.Do(func() {
			s.mtx.Lock()
			defer s.mtx.Unlock()
			for _, k := range taken {
				held, ok := s.slots[k]
				if !ok {
					continue
				}
				if outcome == Reached {
					held.reached = true
				}
				if held.inFlight > 0 {
					held.inFlight--
				}
				// Nothing holds it and nothing ever reached a server under
				// it, so there is nothing here to remember. Every request
				// that held this name has now ended and none of them got
				// through, which is the one case two requests failing
				// together have to settle between them: the first to leave
				// finds the second still holding and leaves it alone, and
				// the second finds itself alone and takes it back.
				if held.inFlight == 0 && !held.reached {
					s.retire(k, ReasonUnreached)
				}
			}
		})
	}, Key{}, true
}

// admitNew makes room for a name that has no slot. The caller holds the lock.
func (s *Store) admitNew(k Key, now time.Time) bool {
	limit := s.limitFor(k.Kind)
	if limit <= 0 {
		// No limit configured, so nothing is refused.
		return true
	}
	if s.countOf(k.Kind) < limit {
		return true
	}
	// Full. A slot nobody has asked for in longer than the window, and which
	// no request is holding, can go. Oldest first, so the one that has been
	// quiet longest is the one that makes room.
	if s.limits.Idle <= 0 {
		return false
	}
	idle := s.idleOf(k.Kind, now)
	if len(idle) == 0 {
		return false
	}
	s.retire(idle[0], ReasonIdle)
	return true
}

// retire removes a slot and drops what that name alone was keeping, with the
// lock still held.
//
// Under the lock on purpose. Removing the slot and then dropping its state
// outside the lock leaves a gap in which another request can be admitted under
// the same name and publish, and the callback that follows then deletes what
// the new admission has just written while its lease is held. Keeping the two
// together means a name is never half retired.
//
// The lock order is this one first. What a release does is reach into the
// stores that hold records and schedules, and nothing in those reaches back
// here, so there is no second order for the two to be taken in.
func (s *Store) retire(k Key, reason string) {
	delete(s.slots, k)
	if s.onRelease == nil {
		return
	}
	held := make(map[Key]struct{}, len(s.slots))
	for name := range s.slots {
		held[name] = struct{}{}
	}
	s.onRelease(k, reason, held)
}

// idleOf returns the slots of one kind that nothing is holding and that have
// not been asked for within the window, oldest first. The caller holds the
// lock.
func (s *Store) idleOf(kind Kind, now time.Time) []Key {
	out := make([]Key, 0, len(s.slots))
	for k, held := range s.slots {
		if k.Kind != kind || held.inFlight > 0 {
			continue
		}
		if now.Sub(held.used) < s.limits.Idle {
			continue
		}
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := s.slots[out[i]].used, s.slots[out[j]].used
		if a.Equal(b) {
			return out[i].Name < out[j].Name
		}
		return a.Before(b)
	})
	return out
}

// Sweep releases every slot that has gone quiet, whether or not anything is
// waiting for room, and returns how many went.
//
// Admission alone would keep an idle name's state until some other name needed
// the room, which on a deployment that never fills its slots is for ever.
func (s *Store) Sweep() int {
	if s == nil || s.limits.Idle <= 0 {
		return 0
	}
	s.mtx.Lock()
	defer s.mtx.Unlock()

	now := s.now()
	var going []Key
	for _, kind := range []Kind{Profile, Context} {
		going = append(going, s.idleOf(kind, now)...)
	}
	for _, k := range going {
		s.retire(k, ReasonIdle)
	}
	return len(going)
}

// While runs f with the slots held still, handing it a way to ask what holds
// one.
//
// For a caller that has to act on the answer, not just read it. Asking and
// then acting leaves a gap, and a name admitted in that gap is a name whose
// state the caller is about to delete on the strength of an answer that was
// true before it arrived. Nothing can be admitted or retired while f runs.
//
// f may take the locks of the stores this one's releases reach into, which is
// the order those releases already take them in. It must not call back into
// this store.
func (s *Store) While(f func(holds func(Key) bool)) {
	if s == nil {
		f(func(Key) bool { return false })
		return
	}
	s.mtx.Lock()
	defer s.mtx.Unlock()
	f(func(k Key) bool {
		_, ok := s.slots[k]
		return ok
	})
}

// Holds says whether this name has a slot right now.
//
// For the stores that have to know a connection is still being asked about
// before they retire what it was keeping. A name being retired has already
// lost its slot when its release runs, so this answers false for it and true
// for every other name that still holds one.
func (s *Store) Holds(k Key) bool {
	if s == nil {
		return false
	}
	s.mtx.Lock()
	defer s.mtx.Unlock()
	_, ok := s.slots[k]
	return ok
}

// Held is how many slots of one kind are held, for the tests that bound this.
func (s *Store) Held(kind Kind) int {
	if s == nil {
		return 0
	}
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return s.countOf(kind)
}

// countOf counts one kind. The caller holds the lock.
func (s *Store) countOf(kind Kind) int {
	n := 0
	for k := range s.slots {
		if k.Kind == kind {
			n++
		}
	}
	return n
}

func (s *Store) limitFor(kind Kind) int {
	switch kind {
	case Profile:
		return s.limits.Profiles
	case Context:
		return s.limits.Contexts
	}
	return 0
}
