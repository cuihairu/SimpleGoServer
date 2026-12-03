package balancer

import (
	"fmt"
	"strings"
	"testing"
)

func TestWeightedRoundRobinBalancer_Next(t *testing.T) {
	balancer := NewWeightedRoundRobinBalancer[*FakeBackend]()
	bulk := NewFakeBackendBulk(10)
	for _, backend := range bulk {
		backend.SetWeight(1)
		err := balancer.Register(backend)
		if err != nil {
			t.Error(err)
		}
	}
	for i := 0; i < 100; i++ {
		next, err := balancer.Next(fmt.Sprintf("%d", i))
		if err != nil {
			t.Error(err)
		}
		t.Logf("select backend %s", next.Id())
	}

}

// TestWeightedRoundRobinUnregisterAfterDriftDoesNotPanic pins the audit
// crash: a backend whose weight was mutated externally carries a
// registration-time snapshot, so Unregister subtracts what was actually
// contributed. The old live-weight arithmetic drove totalWeight to zero and
// panicked Next on x % 0.
func TestWeightedRoundRobinUnregisterAfterDriftDoesNotPanic(t *testing.T) {
	b := NewWeightedRoundRobinBalancer[*FakeBackend]()
	backends := []*FakeBackend{
		NewFakeBackend("a", 1),
		NewFakeBackend("b", 1),
		NewFakeBackend("c", 1),
	}
	for _, backend := range backends {
		if err := b.Register(backend); err != nil {
			t.Fatal(err)
		}
	}
	// mutate behind the balancer's back, then unregister the drifter
	backends[0].SetWeight(3)
	if err := b.Unregister(backends[0]); err != nil {
		t.Fatalf("Unregister(): %v", err)
	}
	if b.totalWeight != 2 {
		t.Fatalf("totalWeight = %d after unregistering a drifted backend, want the contributed 2", b.totalWeight)
	}
	seen := map[string]int{}
	for i := 0; i < 200; i++ {
		next, err := b.Next("k")
		if err != nil {
			t.Fatalf("Next(): %v", err)
		}
		switch next.Id() {
		case "b", "c":
			seen[next.Id()]++
		default:
			t.Fatalf("Next returned %q, want only the surviving backends", next.Id())
		}
	}
	if seen["b"] == 0 || seen["c"] == 0 {
		t.Fatalf("distribution collapsed: %v, both survivors must be served", seen)
	}
}

// TestWeightedRoundRobinNegativeDriftNotPinned: the other half of the audit
// — a drift to a negative weight used to make the walk fall through to the
// trailing fallback, pinning backends[0] for every request. The snapshot
// arithmetic ignores the mutation, so the 5:1 registration split stands.
func TestWeightedRoundRobinNegativeDriftNotPinned(t *testing.T) {
	b := NewWeightedRoundRobinBalancer[*FakeBackend]()
	a := NewFakeBackend("a", 5)
	bb := NewFakeBackend("b", 1)
	if err := b.Register(a); err != nil {
		t.Fatal(err)
	}
	if err := b.Register(bb); err != nil {
		t.Fatal(err)
	}
	a.SetWeight(-3) // behind the balancer's back

	const draws = 6000
	seen := map[string]int{}
	for i := 0; i < draws; i++ {
		next, err := b.Next("k")
		if err != nil {
			t.Fatalf("Next(): %v", err)
		}
		seen[next.Id()]++
	}
	// b holds 1/6 of the total; a live-weight walk would pin a at 100%
	if share := seen["b"]; share < draws*8/100 || share > draws*28/100 {
		t.Fatalf("b hit %d/%d, want near its snapshot share of 1/6", share, draws)
	}
}

// TestWeightedRoundRobinReregisterAfterDrift covers the update entry
// reconciling a drifted backend: the delta is taken against the snapshot,
// not against the live weight the drift moved.
func TestWeightedRoundRobinReregisterAfterDrift(t *testing.T) {
	b := NewWeightedRoundRobinBalancer[*FakeBackend]()
	a := NewFakeBackend("a", 2)
	bb := NewFakeBackend("b", 1)
	if err := b.Register(a); err != nil {
		t.Fatal(err)
	}
	if err := b.Register(bb); err != nil {
		t.Fatal(err)
	}
	a.SetWeight(7) // behind the balancer's back
	// old arithmetic subtracted the live 7 and left totalWeight at 1 while
	// the walk summed 5+1 — desynchronised again
	if err := b.Register(NewFakeBackend("a", 5)); err != nil {
		t.Fatal(err)
	}
	if b.totalWeight != 6 {
		t.Fatalf("totalWeight = %d after re-registering a drifted backend, want 6", b.totalWeight)
	}
	if got := b.backends[0].Weight(); got != 5 {
		t.Fatalf("backend weight = %d, want the re-registered 5", got)
	}
	const draws = 6000
	seen := map[string]int{}
	for i := 0; i < draws; i++ {
		next, err := b.Next("k")
		if err != nil {
			t.Fatalf("Next(): %v", err)
		}
		seen[next.Id()]++
	}
	if share := seen["b"]; share < draws*8/100 || share > draws*28/100 {
		t.Fatalf("b hit %d/%d, want near its snapshot share of 1/6", share, draws)
	}
}

// TestWeightedRoundRobinGuardsBrokenBookkeeping simulates the two states
// the snapshot design makes unreachable through the public API (Register
// rejects non-positive weights and every arithmetic step reads the
// snapshots), so a future edit that breaks the bookkeeping fails here
// instead of skewing the distribution or panicking on x % 0.
func TestWeightedRoundRobinGuardsBrokenBookkeeping(t *testing.T) {
	b := &WeightedRoundRobinBalancer[*FakeBackend]{
		backends:      []*FakeBackend{NewFakeBackend("a", 1), NewFakeBackend("b", 1)},
		currentWeight: 3,
		totalWeight:   5,
		weights:       map[string]int{"a": 1, "b": 1},
	}
	// desynchronised sum: current steps past the real cumulative weights
	// and the walk falls through to the trailing fallback
	got, err := b.Next("k")
	if err != nil || got.Id() != "a" {
		t.Fatalf("Next() = (%q, %v), want the fallback (a, nil)", got.Id(), err)
	}
	// a non-positive total must refuse instead of panicking on x % 0
	b.totalWeight = 0
	if _, err := b.Next("k"); err == nil || !strings.Contains(err.Error(), "not positive") {
		t.Fatalf("Next() err = %v, want a not-positive refusal", err)
	}
}
