package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// writeStateConfig puts a configuration file somewhere this test can load it
// from.
func writeStateConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "postgres_exporter.yml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing the fixture: %s", err)
	}
	return path
}

// loadState reads a configuration file and returns its state section.
func loadState(t *testing.T, body string) (State, error) {
	t.Helper()
	var h Handler
	err := h.ReloadConfig(writeStateConfig(t, body), nil)
	if err != nil {
		return State{}, err
	}
	return h.GetConfig().State, nil
}

// TestTheStateSectionIsReadAsWritten covers the three values an operator sets.
func TestTheStateSectionIsReadAsWritten(t *testing.T) {
	state, err := loadState(t, `
state:
  profiles: 7
  probe_connections: 11
  idle: 90m
`)
	if err != nil {
		t.Fatalf("loading: %s", err)
	}

	got := state.Slots()
	if got.Profiles != 7 {
		t.Errorf("profiles is %d, want 7", got.Profiles)
	}
	if got.Contexts != 11 {
		t.Errorf("probe_connections is %d, want 11", got.Contexts)
	}
	if got.Idle != 90*time.Minute {
		t.Errorf("idle is %s, want 90m", got.Idle)
	}
	if err := got.Validate(); err != nil {
		t.Errorf("a complete section was rejected: %s", err)
	}
}

// TestNoStateSectionTakesTheDefaults covers the file that says nothing.
//
// The three numbers are written out here rather than read from
// slots.Defaults, because what this case is for is the approved values. A
// change to them should fail this test and be made on purpose.
func TestNoStateSectionTakesTheDefaults(t *testing.T) {
	for _, body := range []string{
		"auth_modules: {}\n",
		"limits:\n  connections: 5\n",
	} {
		state, err := loadState(t, body)
		if err != nil {
			t.Fatalf("loading %q: %s", body, err)
		}
		got := state.Slots()
		if got.Profiles != 64 {
			t.Errorf("%q gave %d profiles, want the default of 64", body, got.Profiles)
		}
		if got.Contexts != 256 {
			t.Errorf("%q gave %d probe connections, want the default of 256", body, got.Contexts)
		}
		if got.Idle != 24*time.Hour {
			t.Errorf("%q gave an idle window of %s, want the default of 24h", body, got.Idle)
		}
		if err := got.Validate(); err != nil {
			t.Errorf("the defaults were rejected: %s", err)
		}
	}
}

// TestOneValueWrittenLeavesTheOthersAtTheirDefaults is what writing one
// number looks like it should do.
//
// Each case also has to validate. A capacity on its own used to be refused,
// because without an idle window nothing is ever released and the first names
// to arrive hold their slots for the life of the process. The window is a
// default now, so there is one, and the refusal would be wrong.
func TestOneValueWrittenLeavesTheOthersAtTheirDefaults(t *testing.T) {
	for _, c := range []struct {
		body     string
		profiles int
		contexts int
		idle     time.Duration
	}{
		{body: "state:\n  profiles: 7\n", profiles: 7, contexts: 256, idle: 24 * time.Hour},
		{body: "state:\n  probe_connections: 11\n", profiles: 64, contexts: 11, idle: 24 * time.Hour},
		{body: "state:\n  idle: 90m\n", profiles: 64, contexts: 256, idle: 90 * time.Minute},
	} {
		state, err := loadState(t, c.body)
		if err != nil {
			t.Fatalf("loading %q: %s", c.body, err)
		}
		got := state.Slots()
		if err := got.Validate(); err != nil {
			t.Errorf("%q was rejected: %s", c.body, err)
		}
		if got.Profiles != c.profiles {
			t.Errorf("%q gave %d profiles, want %d", c.body, got.Profiles, c.profiles)
		}
		if got.Contexts != c.contexts {
			t.Errorf("%q gave %d probe connections, want %d", c.body, got.Contexts, c.contexts)
		}
		if got.Idle != c.idle {
			t.Errorf("%q gave an idle window of %s, want %s", c.body, got.Idle, c.idle)
		}
	}
}

// TestAZeroIsNotAnOmission is why the fields are pointers.
//
// Written as zero it means something the operator did not mean, so it is
// refused rather than read as no limit.
func TestAZeroIsNotAnOmission(t *testing.T) {
	state, err := loadState(t, "state:\n  profiles: 0\n  idle: 1h\n")
	if err != nil {
		t.Fatalf("loading: %s", err)
	}
	if state.Profiles == nil {
		t.Fatal("profiles: 0 was read as an omitted key, so a zero cannot be told from nothing")
	}
	if *state.Profiles != 0 {
		t.Errorf("profiles is %d, want the zero that was written", *state.Profiles)
	}

	// And knowing is what lets it be reported. Read as a limit a zero means
	// no limit, which is the opposite of what writing one looks like.
	if err := state.Validate(); err == nil {
		t.Error("profiles: 0 was accepted, and it reads as no limit at all")
	}
}

// TestAZeroIsReportedForEveryValue covers the other two.
func TestAZeroIsReportedForEveryValue(t *testing.T) {
	for _, body := range []string{
		"state:\n  profiles: 0\n  idle: 1h\n",
		"state:\n  probe_connections: 0\n  idle: 1h\n",
		"state:\n  profiles: 2\n  idle: 0s\n",
	} {
		state, err := loadState(t, body)
		if err != nil {
			t.Fatalf("loading %q: %s", body, err)
		}
		if err := state.Validate(); err == nil {
			t.Errorf("%q was accepted", body)
		}
	}
}

// TestAKeyWithNothingAfterItIsRefused covers the shape that looks like a
// setting and is not one.
func TestAKeyWithNothingAfterItIsRefused(t *testing.T) {
	for _, body := range []string{
		"state:\n",
		"state:\n  profiles:\n",
		"state:\n  probe_connections:\n",
		"state:\n  idle:\n",
	} {
		if _, err := loadState(t, body); err == nil {
			t.Errorf("%q was accepted, and it reads as a setting while being none", body)
		}
	}
}
