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

// How much the exporter may remember between scrapes, as an operator writes
// it.
//
//	state:
//	  profiles: 64
//	  probe_connections: 256
//	  idle: 24h
//
// Most of what is remembered is bounded by what a server says it has, and a
// complete catalogue read is what removes the rest. Two things have no such
// authority. A collection profile is whatever set of collectors a request asks
// for, and a probe connection is whatever target a request names, so both are
// minted by whoever can reach the endpoint.
//
// The two numbers are how many of each may hold a slot, and idle is how long a
// slot survives without being asked for. A name holding a slot keeps it until
// it goes quiet for that long, and a name arriving when every slot is held is
// refused before any SQL runs.
//
// idle has to be longer than the longest interval anything scrapes this
// exporter at. A job whose interval is longer than the window loses its slot
// between its own requests, every time, and then competes for admission like a
// newcomer.
//
// Every key is optional, and an omitted key takes the default: 64 profiles,
// 256 probe connections and a window of 24 hours. A file with no state section
// at all, and a process with no configuration file at all, run with those
// three. What an operator writes here replaces the default for that key and
// leaves the other two alone.

package config

import (
	"fmt"
	"time"

	"github.com/percona/postgres_exporter/internal/slots"
	"github.com/prometheus/common/model"
)

// State is the state section of the configuration file.
//
// Every field is a pointer so that an omitted key and an explicit zero stay
// distinguishable. An omitted key takes the default. An explicit zero is
// rejected. With a plain int the two would arrive the same way and the
// rejection could not be written.
type State struct {
	Profiles         *int            `yaml:"profiles"`
	ProbeConnections *int            `yaml:"probe_connections"`
	Idle             *model.Duration `yaml:"idle"`
}

// Slots is what the file said, as the admission reads it.
//
// Overlaid onto the approved defaults, a key at a time, the same way the
// budget is. An operator who writes one number gets that number and the
// defaults for the other two, which is what writing one number looks like it
// should do.
//
// It does not validate. The caller validates once, by the same rule the
// admission itself is written against.
func (s State) Slots() slots.Limits {
	out := slots.Defaults()
	if s.Profiles != nil {
		out.Profiles = *s.Profiles
	}
	if s.ProbeConnections != nil {
		out.Contexts = *s.ProbeConnections
	}
	if s.Idle != nil {
		out.Idle = time.Duration(*s.Idle)
	}
	return out
}

// Validate rejects what only this form can see.
//
// An explicit zero is rejected. The admission reads zero as no limit for a
// capacity and as no release for the idle timeout, so a zero written here
// would turn off the thing the key is for while looking like a setting of it.
// An operator whose deployment needs more room writes a larger number. By the
// time the admission sees it a zero and an omitted key are the same value,
// which is why the rejection belongs here, where the pointers still separate
// them.
//
// Everything else about these values is checked by the admission's own rule,
// so the file and the code that reads it cannot disagree.
func (s State) Validate() error {
	defaults := slots.Defaults()
	for _, named := range []struct {
		key string
		// shipped is what leaving the key out would give, which is what the
		// message has to name for the operator to know what to do instead.
		shipped int
		value   *int
	}{
		{"profiles", defaults.Profiles, s.Profiles},
		{"probe_connections", defaults.Contexts, s.ProbeConnections},
	} {
		if named.value != nil && *named.value == 0 {
			return fmt.Errorf("state.%s is 0: write a number of at least 1, or leave the key out to take the default of %d",
				named.key, named.shipped)
		}
	}
	if s.Idle != nil && time.Duration(*s.Idle) == 0 {
		return fmt.Errorf("state.idle is 0: write a duration, or leave the key out to take the default of %s", defaults.Idle)
	}
	return s.Slots().Validate()
}

// stateKeyPaths are the keys where writing nothing after the name would
// silently take the default.
func stateKeyPaths() [][]string {
	return [][]string{
		{"state"},
		{"state", "profiles"},
		{"state", "probe_connections"},
		{"state", "idle"},
	}
}
