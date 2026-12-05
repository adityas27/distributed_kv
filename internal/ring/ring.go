// Package ring implements a consistent hash ring with virtual nodes.
//
// Each physical node is placed at VNodes pseudo-random points on a 64-bit
// ring. A key is owned by the first node clockwise from hash(key); its
// replicas are the next distinct nodes clockwise. Rings are immutable values:
// topology changes build a new Ring, so lookups never lock.
package ring

import (
	"hash/fnv"
	"sort"
	"strconv"
)

type point struct {
	hash uint64
	node string
}

// Ring is an immutable consistent-hash ring.
type Ring struct {
	vnodes int
	points []point
	nodes  []string // sorted distinct node IDs
}

// Hash is the ring's key hash (FNV-1a 64 with a final avalanche mix so that
// similar keys such as "key:1", "key:2" spread evenly).
func Hash(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return mix64(h.Sum64())
}

func mix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

// New builds a ring over nodeIDs with vnodes points per node.
// The result depends only on the set of IDs, not their order, so every
// cluster member that agrees on membership computes an identical ring.
func New(nodeIDs []string, vnodes int) *Ring {
	if vnodes <= 0 {
		vnodes = 128
	}
	seen := map[string]bool{}
	var ids []string
	for _, id := range nodeIDs {
		if id != "" && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	r := &Ring{vnodes: vnodes, nodes: ids, points: make([]point, 0, len(ids)*vnodes)}
	for _, id := range ids {
		for v := 0; v < vnodes; v++ {
			r.points = append(r.points, point{hash: Hash(id + "#" + strconv.Itoa(v)), node: id})
		}
	}
	sort.Slice(r.points, func(i, j int) bool {
		if r.points[i].hash == r.points[j].hash {
			return r.points[i].node < r.points[j].node
		}
		return r.points[i].hash < r.points[j].hash
	})
	return r
}

// Nodes returns the sorted node IDs on the ring.
func (r *Ring) Nodes() []string { return append([]string(nil), r.nodes...) }

func (r *Ring) Len() int { return len(r.nodes) }

func (r *Ring) VNodes() int { return r.vnodes }

// Has reports whether id is on the ring.
func (r *Ring) Has(id string) bool {
	i := sort.SearchStrings(r.nodes, id)
	return i < len(r.nodes) && r.nodes[i] == id
}

// Primary returns the owner of key ("" if the ring is empty).
func (r *Ring) Primary(key string) string {
	if len(r.points) == 0 {
		return ""
	}
	return r.points[r.search(Hash(key))].node
}

func (r *Ring) search(h uint64) int {
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	if i == len(r.points) {
		i = 0
	}
	return i
}

// Owners returns up to n distinct nodes responsible for key, primary first.
func (r *Ring) Owners(key string, n int) []string {
	return r.AppendOwners(nil, key, n)
}

// AppendOwners is the allocation-free form of Owners.
func (r *Ring) AppendOwners(dst []string, key string, n int) []string {
	if len(r.points) == 0 || n <= 0 {
		return dst
	}
	if n > len(r.nodes) {
		n = len(r.nodes)
	}
	start := len(dst)
	i := r.search(Hash(key))
	for scanned := 0; scanned < len(r.points) && len(dst)-start < n; scanned++ {
		id := r.points[(i+scanned)%len(r.points)].node
		dup := false
		for _, d := range dst[start:] {
			if d == id {
				dup = true
				break
			}
		}
		if !dup {
			dst = append(dst, id)
		}
	}
	return dst
}

// IsOwner reports whether id is among the n owners of key.
func (r *Ring) IsOwner(key, id string, n int) bool {
	var buf [8]string
	for _, o := range r.AppendOwners(buf[:0], key, n) {
		if o == id {
			return true
		}
	}
	return false
}

// Ownership returns the fraction of the hash space each node owns as primary.
func (r *Ring) Ownership() map[string]float64 {
	out := make(map[string]float64, len(r.nodes))
	if len(r.points) == 0 {
		return out
	}
	const space = float64(1<<63) * 2
	for i, p := range r.points {
		prev := r.points[(i-1+len(r.points))%len(r.points)].hash
		span := p.hash - prev // wraps correctly in uint64 arithmetic
		if len(r.points) == 1 {
			span = ^uint64(0)
		}
		out[p.node] += float64(span) / space
	}
	return out
}
