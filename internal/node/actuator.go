package node

import (
	"time"

	"github.com/adityas27/distributed_kv/internal/intelligence"
)

// actuator executes intelligence decisions on behalf of the node.
type actuator struct{ n *Node }

var _ intelligence.Actuator = actuator{}

func (a actuator) IsPrimary(key string) bool { return a.n.ring().Primary(key) == a.n.id }

func (a actuator) HasOrigin() bool { return a.n.origin != nil }

// PromoteHot pushes the key's current value to every data-owning node so
// all of them can serve it locally. Subsequent writes go to all nodes too
// (see Engine.ReplicateToAll).
func (a actuator) PromoteHot(key string) {
	n := a.n
	op, ok := n.currentOp(key)
	if !ok || op.del {
		return
	}
	for _, id := range n.ring().Nodes() {
		if id != n.id {
			n.repl.send(id, op)
		}
	}
}

// DemoteHot drops a local extra copy of a key that cooled down. Owners keep
// their copy.
func (a actuator) DemoteHot(key string) {
	n := a.n
	if !n.ring().IsOwner(key, n.id, n.cfg.Cluster.ReplicationFactor) {
		n.store.Remove(key)
	}
}

func (a actuator) Prefetch(key string) { a.n.prefetch(key) }

// RefreshAhead reloads a hot key from the origin before it expires.
func (a actuator) RefreshAhead(key string) {
	n := a.n
	if n.origin == nil {
		return
	}
	go func() {
		if _, ok := n.loadFromOrigin(key); ok {
			n.metrics.refreshed.Add(1)
		}
	}()
}

// ApplyTTL gives an idle key an expiry (as primary, replicated like a write).
func (a actuator) ApplyTTL(key string, ttl time.Duration) bool {
	n := a.n
	if n.ring().Primary(key) != n.id {
		return false
	}
	it, ok := n.store.Peek(key)
	if !ok || it.ExpireAt != 0 {
		return false
	}
	_, err := n.write(key, it.Value, time.Now().Add(ttl).UnixNano())
	return err == nil
}

func (a actuator) SetRole(nodeID, role string) error { return a.n.members.SetRole(nodeID, role) }
