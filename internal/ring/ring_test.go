package ring

import (
	"fmt"
	"math"
	"testing"
)

func TestEmptyRing(t *testing.T) {
	r := New(nil, 10)
	if r.Primary("k") != "" || len(r.Owners("k", 2)) != 0 {
		t.Fatal("empty ring returned an owner")
	}
}

func TestOwnersDistinctAndPrimaryFirst(t *testing.T) {
	r := New([]string{"a", "b", "c"}, 64)
	for i := 0; i < 1000; i++ {
		k := fmt.Sprint("key", i)
		o := r.Owners(k, 2)
		if len(o) != 2 || o[0] == o[1] || o[0] != r.Primary(k) {
			t.Fatalf("bad owners %v for %s", o, k)
		}
		if got := r.Owners(k, 10); len(got) != 3 {
			t.Fatalf("owners capped at node count, got %v", got)
		}
		if !r.IsOwner(k, o[1], 2) {
			t.Fatal("IsOwner disagrees with Owners")
		}
	}
}

func TestOrderIndependent(t *testing.T) {
	a := New([]string{"n1", "n2", "n3"}, 32)
	b := New([]string{"n3", "n1", "n2", "n1"}, 32)
	for i := 0; i < 500; i++ {
		k := fmt.Sprint(i)
		if a.Primary(k) != b.Primary(k) {
			t.Fatal("ring depends on input order")
		}
	}
}

func TestBalance(t *testing.T) {
	nodes := []string{"node1", "node2", "node3", "node4", "node5"}
	r := New(nodes, 128)
	counts := map[string]int{}
	const N = 200000
	for i := 0; i < N; i++ {
		counts[r.Primary(fmt.Sprint("user:", i))]++
	}
	ideal := float64(N) / float64(len(nodes))
	for n, c := range counts {
		if dev := math.Abs(float64(c)-ideal) / ideal; dev > 0.15 {
			t.Errorf("%s owns %d keys (%.1f%% off ideal)", n, c, dev*100)
		}
	}
	sum := 0.0
	for _, f := range r.Ownership() {
		sum += f
	}
	if math.Abs(sum-1) > 1e-6 {
		t.Fatalf("ownership sums to %f", sum)
	}
}

// Adding a node must only move keys to the new node (~1/n of them).
func TestMinimalMovementOnJoin(t *testing.T) {
	before := New([]string{"a", "b", "c"}, 128)
	after := New([]string{"a", "b", "c", "d"}, 128)
	moved := 0
	const N = 100000
	for i := 0; i < N; i++ {
		k := fmt.Sprint(i)
		p0, p1 := before.Primary(k), after.Primary(k)
		if p0 != p1 {
			moved++
			if p1 != "d" {
				t.Fatalf("key moved between existing nodes: %s -> %s", p0, p1)
			}
		}
	}
	frac := float64(moved) / N
	if frac < 0.15 || frac > 0.35 {
		t.Fatalf("moved %.2f of keys, expected ~0.25", frac)
	}
}

func BenchmarkPrimary(b *testing.B) {
	r := New([]string{"a", "b", "c", "d", "e"}, 128)
	for i := 0; i < b.N; i++ {
		r.Primary("user:12345")
	}
}
