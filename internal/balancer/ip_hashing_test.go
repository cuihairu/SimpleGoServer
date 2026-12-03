package balancer

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

type FakeBackend struct {
	id     string
	weight int
	count  int
}

func (w *FakeBackend) Count() int {
	return w.count
}

func (w *FakeBackend) SetCount(count int) {
	w.count = count
}

func (w *FakeBackend) Id() string {
	return w.id
}

func (w *FakeBackend) Weight() int {
	return w.weight
}

func (w *FakeBackend) SetWeight(weight int) {
	w.weight = weight
}

func NewFakeBackend(id string, weight int) *FakeBackend {
	return &FakeBackend{id: id, weight: weight}
}

func NewFakeBackendBulk(batch int) []*FakeBackend {
	l := make([]*FakeBackend, batch)
	for i := range l {
		l[i] = NewFakeBackend(fmt.Sprintf("fake_backend_%d", i), batch)
	}
	return l
}

func TestIPHashingBalancer_Next(t *testing.T) {
	balancer := NewIPHashingBalancer[*FakeBackend](6)
	for i := 0; i < 10; i++ {
		w := NewFakeBackend(fmt.Sprintf("%d", i), i)
		err := balancer.Register(w)
		if err != nil {
			t.Fatalf("Error registering worker: %s", err)
		}
	}
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("%d", rand.Intn(10000))
		next, err := balancer.Next(key)
		if err != nil {
			t.Fatalf("error getting next key: %v", err)
		}
		t.Logf("select id :%s\n", next.Id())
	}
	ip := "192.168.1.1:50002"
	next, err := balancer.Next(ip)
	if err != nil {
		t.Fatalf("error getting next key: %v", err)
	}
	next2, err := balancer.Next(ip)
	if err != nil {
		t.Fatalf("error getting next key: %v", err)
	}
	if next != next2 {
		t.Fatalf("next and next2 not equal")
	}
}

// TestIPHashingBalancer_IterateVisitsEachBackendOnce pins the Iterate
// contract: one visit per backend, not per virtual node — reactor's
// Start/Stop hand every worker to Iterate, and per-replica visits would
// start each worker several times over.
func TestIPHashingBalancer_IterateVisitsEachBackendOnce(t *testing.T) {
	a := NewFakeBackend("a", 1)
	b := NewFakeBackend("b", 1)
	balancer := NewIPHashingBalancer[*FakeBackend](4)
	for _, backend := range []*FakeBackend{a, b} {
		if err := balancer.Register(backend); err != nil {
			t.Fatal(err)
		}
	}
	visited := map[string]int{}
	balancer.Iterate(func(backend *FakeBackend) bool {
		visited[backend.Id()]++
		return true
	})
	if len(visited) != 2 || visited["a"] != 1 || visited["b"] != 1 {
		t.Fatalf("Iterate visited %v, want exactly one visit per backend", visited)
	}
}

// assertRingOneToOne fails unless every sortedHashList entry resolves in
// circle and both hold the same count: the register/unregister paths
// maintain that invariant, and Next's zero-backend leak is only reachable
// through breaking it.
func assertRingOneToOne(t *testing.T, b *IPHashingBalancer[*FakeBackend]) {
	t.Helper()
	if len(b.circle) != len(b.sortedHashList) {
		t.Fatalf("ring one-to-one broken: circle holds %d, sortedHashList %d", len(b.circle), len(b.sortedHashList))
	}
	for _, hash := range b.sortedHashList {
		if _, ok := b.circle[hash]; !ok {
			t.Fatalf("sortedHashList entry %d has no circle mapping", hash)
		}
	}
}

// TestIPHashingAdjacentIdsStayOneToOne pins the audit's deterministic
// collision family: with the old key derivation "x"+replica 10 and
// "x1"+replica 0 spell the same key, one backend silently overwrites the
// other's virtual node and the duplicate hash is appended twice.
func TestIPHashingAdjacentIdsStayOneToOne(t *testing.T) {
	b := NewIPHashingBalancer[*FakeBackend](12)
	for _, id := range []string{"x", "x1", "x11", "x111"} {
		if err := b.Register(NewFakeBackend(id, 1)); err != nil {
			t.Fatalf("Register(%q): %v", id, err)
		}
	}
	assertRingOneToOne(t, b)
	if got := len(b.circle); got != 4*12 {
		t.Fatalf("circle holds %d virtual nodes, want 48", got)
	}
}

// TestIPHashingReplicaKeysCannotAlias pins the key derivation itself: the
// length-prefixed key places the replica index where no other (id, i)
// pair can spell it — the old bare concatenation let "x" replica 10 and
// "x1" replica 0 produce the identical key "x10".
func TestIPHashingReplicaKeysCannotAlias(t *testing.T) {
	b := NewIPHashingBalancer[*FakeBackend](3)
	if err := b.Register(NewFakeBackend("x", 1)); err != nil {
		t.Fatal(err)
	}
	want := []string{"1:x:0", "1:x:1", "1:x:2"}
	for i, key := range b.vnodeKeys["x"] {
		if key != want[i] {
			t.Fatalf("vnodeKeys[\"x\"][%d] = %q, want %q", i, key, want[i])
		}
	}
}

// TestIPHashingRegisterProbesInsteadOfOverwriting seeds the ring with a
// virtual node sitting exactly on the hash the "c" registrant's first
// replica key produces, so the probe path (not a silent overwrite) is
// what keeps both owners reachable — an overwrite steals the incumbent's
// virtual node and leaves a duplicated sortedHashList entry that
// Unregister cannot clean up.
func TestIPHashingRegisterProbesInsteadOfOverwriting(t *testing.T) {
	prev := NewFakeBackend("prev", 1)
	b := NewIPHashingBalancer[*FakeBackend](3)
	target := hashKey("1:c:0")
	b.circle[target] = prev
	b.sortedHashList = []uint32{target}
	sort.Slice(b.sortedHashList, func(i, j int) bool { return b.sortedHashList[i] < b.sortedHashList[j] })
	b.members["prev"] = prev
	b.vnodeKeys["prev"] = []string{"1:prev:0"}

	if err := b.Register(NewFakeBackend("c", 1)); err != nil {
		t.Fatal(err)
	}
	assertRingOneToOne(t, b)
	if owner := b.circle[target]; owner.Id() != "prev" {
		t.Fatalf("the incumbent's virtual node was stolen by %q", owner.Id())
	}
	if probed := b.vnodeKeys["c"][0]; probed != "1:c:0#" {
		t.Fatalf("c's first replica landed on %q, want the probed-away key", probed)
	}
}

// TestIPHashingNextRefusesUnresolvableRing simulates the state the
// one-to-one design makes unreachable (a sortedHashList entry with no
// circle mapping), so a future edit that breaks the invariant fails with
// an error instead of handing out a zero-value backend.
func TestIPHashingNextRefusesUnresolvableRing(t *testing.T) {
	b := &IPHashingBalancer[*FakeBackend]{
		// a non-empty circle (so the no-replicas guard passes) whose
		// entries are absent from the search list — both list slots miss
		// and the walk must refuse instead of returning a zero backend
		circle:         map[uint32]*FakeBackend{7: NewFakeBackend("a", 1)},
		sortedHashList: []uint32{1, 2},
	}
	if _, err := b.Next("any-key"); err == nil || err.Error() != "ring has no resolvable replica" {
		t.Fatalf("Next() err = %v, want the unresolvable-ring refusal", err)
	}
}
