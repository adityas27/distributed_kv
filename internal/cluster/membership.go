// Package cluster implements CachePilot's cluster membership, failure
// detection, peer transport and versioning clock.
//
// Membership protocol (designed for LAN clusters of up to a few dozen nodes):
//
//   - A starting node sends a heartbeat to each configured seed address; the
//     reply carries the seed's view of the cluster, so the joiner learns every
//     member in one round trip. Seeds are only needed at start-up (and when a
//     node finds itself alone); any live member can act as a seed.
//   - Every HeartbeatInterval each node sends a heartbeat directly to every
//     known member (full mesh). Each heartbeat and its reply carry the
//     sender's member list (gossip), its load figures and its hot-key report.
//   - Liveness is judged only from direct contact: a member not heard from
//     for SuspectTimeout is "suspect" (still owns data), after DeadTimeout it
//     is "dead" and removed from the hash ring. Dead members keep being probed
//     (at a lower rate) so a recovered node is re-admitted automatically.
//   - Incarnation (start time) distinguishes a restarted node from a stale
//     entry. RoleEpoch versions the active/standby role so that role changes
//     made by the autoscaler propagate by gossip.
package cluster

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/ring"
)

const (
	StateAlive   = "alive"
	StateSuspect = "suspect"
	StateDead    = "dead"
	StateLeft    = "left"

	RoleActive  = "active"
	RoleStandby = "standby"
)

// Load is the resource/utilisation summary a node gossips about itself.
type Load struct {
	OpsPerSec  float64 `json:"ops"`
	GetsPerSec float64 `json:"gets"`
	SetsPerSec float64 `json:"sets"`
	FwdPerSec  float64 `json:"fwd"`
	Keys       int64   `json:"keys"`
	MemUsed    int64   `json:"mem"`
	MemMax     int64   `json:"mem_max"`
	HitRatio   float64 `json:"hit_ratio"`
	CPUPercent float64 `json:"cpu"`
	Goroutines int     `json:"goroutines"`
}

// HotKey is a key and its estimated request rate (ops/s) observed by a node.
type HotKey struct {
	Key  string  `json:"k"`
	Rate float64 `json:"r"`
}

// Member describes a cluster node.
type Member struct {
	ID          string  `json:"id"`
	ClientAddr  string  `json:"client"`
	ClusterAddr string  `json:"cluster"`
	HTTPAddr    string  `json:"http"`
	Role        string  `json:"role"`
	RoleEpoch   uint64  `json:"role_epoch"`
	Incarnation uint64  `json:"inc"`
	CostPerHour float64 `json:"cost"`
	State       string  `json:"state"`

	// Local-view fields (not authoritative across nodes).
	LastSeen time.Time `json:"last_seen"`
	Load     Load      `json:"load"`
	Hot      []HotKey  `json:"hot,omitempty"`
	HotAt    time.Time `json:"-"`
}

// Heartbeat is exchanged in both directions of a CP.HB call.
type Heartbeat struct {
	From    Member   `json:"from"`
	Members []Member `json:"members"`
	Leaving bool     `json:"leaving,omitempty"`
}

// Options configures membership.
type Options struct {
	Self              Member
	Seeds             []string
	VNodes            int
	HeartbeatInterval time.Duration
	SuspectTimeout    time.Duration
	DeadTimeout       time.Duration
	Pool              *Pool
	Logger            *slog.Logger
	// LocalLoad and LocalHot are sampled for every outgoing heartbeat.
	LocalLoad func() Load
	LocalHot  func() []HotKey
}

// Event is emitted on membership changes for observability.
type Event struct {
	Time   time.Time `json:"time"`
	Node   string    `json:"node"`
	Change string    `json:"change"`
}

// Membership tracks cluster members and the resulting hash ring.
type Membership struct {
	opts Options
	log  *slog.Logger

	mu      sync.RWMutex
	self    Member
	members map[string]*Member // excludes self
	leaving bool
	events  []Event

	ring     atomic.Pointer[ring.Ring]
	onChange []func(*ring.Ring)

	tick    uint64
	stop    chan struct{}
	stopped chan struct{}
	started atomic.Bool
}

func New(opts Options) *Membership {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	m := &Membership{opts: opts, log: opts.Logger, self: opts.Self, members: map[string]*Member{},
		stop: make(chan struct{}), stopped: make(chan struct{})}
	m.self.State = StateAlive
	if m.self.Role == "" {
		m.self.Role = RoleActive
	}
	m.rebuildRingLocked()
	return m
}

// OnRingChange registers fn, called (from the membership goroutine) whenever
// the set of data-owning nodes changes.
func (m *Membership) OnRingChange(fn func(*ring.Ring)) {
	m.mu.Lock()
	m.onChange = append(m.onChange, fn)
	m.mu.Unlock()
}

// Ring returns the current hash ring (never nil).
func (m *Membership) Ring() *ring.Ring { return m.ring.Load() }

func (m *Membership) SelfID() string { return m.opts.Self.ID }

func (m *Membership) Self() Member {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.self
}

// Member returns a copy of the member with id (self included).
func (m *Membership) Member(id string) (Member, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if id == m.self.ID {
		return m.self, true
	}
	if e, ok := m.members[id]; ok {
		return *e, true
	}
	return Member{}, false
}

// Members returns all known members including self, sorted by ID.
func (m *Membership) Members() []Member {
	m.mu.RLock()
	out := make([]Member, 0, len(m.members)+1)
	s := m.self
	s.LastSeen = time.Now()
	out = append(out, s)
	for _, e := range m.members {
		out = append(out, *e)
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Events returns recent membership events (newest last).
func (m *Membership) Events() []Event {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]Event(nil), m.events...)
}

func (m *Membership) eventLocked(node, change string) {
	m.events = append(m.events, Event{Time: time.Now(), Node: node, Change: change})
	if len(m.events) > 200 {
		m.events = m.events[len(m.events)-200:]
	}
	m.log.Info("membership", "node", node, "change", change)
}

// Leader is the lowest-ID data-owning member. Cluster-wide intelligence
// decisions (autoscaling) are made only by the leader.
func (m *Membership) Leader() string {
	r := m.Ring()
	if r.Len() == 0 {
		return m.opts.Self.ID
	}
	return r.Nodes()[0]
}

func (m *Membership) IsLeader() bool { return m.Leader() == m.opts.Self.ID }

// Start begins heartbeating and joins through the seeds.
func (m *Membership) Start() {
	if !m.started.CompareAndSwap(false, true) {
		return
	}
	m.contactSeeds()
	go m.loop()
}

// Stop halts heartbeating (without announcing departure; see Leave).
func (m *Membership) Stop() {
	if !m.started.Load() {
		return
	}
	select {
	case <-m.stop:
	default:
		close(m.stop)
	}
	<-m.stopped
}

func (m *Membership) loop() {
	defer close(m.stopped)
	t := time.NewTicker(m.opts.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-t.C:
		}
		m.round()
	}
}

func (m *Membership) round() {
	m.tick++
	m.mu.RLock()
	var targets []Member
	for _, e := range m.members {
		if e.State == StateLeft {
			continue
		}
		if e.State == StateDead && m.tick%4 != 0 {
			continue // probe dead members at a quarter of the rate
		}
		targets = append(targets, *e)
	}
	alone := true
	for _, e := range m.members {
		if e.State == StateAlive || e.State == StateSuspect {
			alone = false
			break
		}
	}
	m.mu.RUnlock()

	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(t Member) {
			defer wg.Done()
			m.ping(t.ClusterAddr)
		}(t)
	}
	if alone && m.tick%4 == 0 {
		m.contactSeeds()
	}
	wg.Wait()
	m.evaluate()
}

func (m *Membership) contactSeeds() {
	selfAddr := m.opts.Self.ClusterAddr
	var wg sync.WaitGroup
	for _, s := range m.opts.Seeds {
		if s == "" || s == selfAddr {
			continue
		}
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			m.ping(addr)
		}(s)
	}
	wg.Wait()
}

// outgoing builds this node's heartbeat.
func (m *Membership) outgoing() Heartbeat {
	var load Load
	if m.opts.LocalLoad != nil {
		load = m.opts.LocalLoad()
	}
	var hot []HotKey
	if m.opts.LocalHot != nil {
		hot = m.opts.LocalHot()
	}
	m.mu.Lock()
	m.self.Load = load
	m.self.Hot = hot
	m.self.HotAt = time.Now()
	hb := Heartbeat{From: m.self, Leaving: m.leaving}
	for _, e := range m.members {
		d := *e
		d.Hot, d.Load = nil, Load{}
		hb.Members = append(hb.Members, d)
	}
	m.mu.Unlock()
	return hb
}

func (m *Membership) timeout() time.Duration {
	to := m.opts.SuspectTimeout / 2
	if to < 200*time.Millisecond {
		to = 200 * time.Millisecond
	}
	return to
}

func (m *Membership) ping(addr string) {
	hb := m.outgoing()
	payload, _ := json.Marshal(hb)
	v, err := m.opts.Pool.CallTimeout(addr, m.timeout(), []byte("CP.HB"), payload)
	if err != nil || v.IsError() {
		return
	}
	var reply Heartbeat
	if err := json.Unmarshal(v.Str, &reply); err != nil {
		return
	}
	m.receive(reply)
}

// HandleHeartbeat processes an incoming heartbeat and returns the reply.
func (m *Membership) HandleHeartbeat(payload []byte) ([]byte, error) {
	var hb Heartbeat
	if err := json.Unmarshal(payload, &hb); err != nil {
		return nil, fmt.Errorf("bad heartbeat: %w", err)
	}
	m.receive(hb)
	return json.Marshal(m.outgoing())
}

// receive records direct contact with hb.From and merges its gossip.
func (m *Membership) receive(hb Heartbeat) {
	if hb.From.ID == "" {
		return
	}
	changed := false
	m.mu.Lock()
	if hb.From.ID == m.self.ID {
		if hb.From.Incarnation != m.self.Incarnation {
			m.log.Error("another node is using this node's ID", "id", hb.From.ID, "addr", hb.From.ClusterAddr)
		}
		m.mu.Unlock()
		return
	}
	changed = m.observeDirectLocked(hb.From, hb.Leaving) || changed
	for _, d := range hb.Members {
		changed = m.mergeLocked(d) || changed
	}
	if changed {
		m.rebuildRingLocked()
	}
	m.mu.Unlock()
	if changed {
		m.fireChange()
	}
}

func (m *Membership) observeDirectLocked(from Member, leaving bool) bool {
	now := time.Now()
	e, ok := m.members[from.ID]
	if !ok {
		n := from
		n.LastSeen = now
		n.State = StateAlive
		if leaving {
			n.State = StateLeft
		}
		m.members[from.ID] = &n
		m.eventLocked(from.ID, "joined ("+n.State+", "+n.Role+")")
		return true
	}
	changed := false
	prevState, prevRole := e.State, e.Role
	if from.Incarnation > e.Incarnation {
		if e.Incarnation != 0 {
			m.eventLocked(from.ID, "restarted")
		}
		e.Incarnation = from.Incarnation
		e.ClientAddr, e.ClusterAddr, e.HTTPAddr = from.ClientAddr, from.ClusterAddr, from.HTTPAddr
		changed = true
	}
	if from.RoleEpoch >= e.RoleEpoch {
		e.Role, e.RoleEpoch = from.Role, from.RoleEpoch
	}
	e.CostPerHour = from.CostPerHour
	e.LastSeen = now
	e.Load = from.Load
	e.Hot, e.HotAt = from.Hot, now
	if leaving {
		e.State = StateLeft
	} else {
		e.State = StateAlive
	}
	if e.State != prevState {
		m.eventLocked(from.ID, prevState+" -> "+e.State)
		changed = true
	}
	if e.Role != prevRole {
		m.eventLocked(from.ID, "role "+prevRole+" -> "+e.Role)
		changed = true
	}
	return changed
}

// mergeLocked merges second-hand information about a member.
func (m *Membership) mergeLocked(d Member) bool {
	if d.ID == "" {
		return false
	}
	if d.ID == m.self.ID {
		// Someone (the autoscaler leader) may have changed our role.
		if d.RoleEpoch > m.self.RoleEpoch {
			old := m.self.Role
			m.self.Role, m.self.RoleEpoch = d.Role, d.RoleEpoch
			if old != d.Role {
				m.eventLocked(m.self.ID, "role "+old+" -> "+d.Role+" (cluster decision)")
				return true
			}
		}
		return false
	}
	e, ok := m.members[d.ID]
	if !ok {
		if d.State != StateAlive && d.State != StateSuspect {
			return false
		}
		n := d
		n.State = StateAlive
		n.LastSeen = time.Now()
		n.Hot, n.Load = nil, Load{}
		m.members[d.ID] = &n
		m.eventLocked(d.ID, "discovered via gossip")
		return true
	}
	changed := false
	if d.Incarnation > e.Incarnation {
		e.Incarnation = d.Incarnation
		e.ClientAddr, e.ClusterAddr, e.HTTPAddr = d.ClientAddr, d.ClusterAddr, d.HTTPAddr
	}
	if d.RoleEpoch > e.RoleEpoch {
		if d.Role != e.Role {
			m.eventLocked(d.ID, "role "+e.Role+" -> "+d.Role+" (gossip)")
			changed = true
		}
		e.Role, e.RoleEpoch = d.Role, d.RoleEpoch
	}
	if d.State == StateLeft && d.Incarnation == e.Incarnation && e.State != StateLeft {
		e.State = StateLeft
		m.eventLocked(d.ID, "left (gossip)")
		changed = true
	}
	return changed
}

// evaluate applies timeouts to members and rebuilds the ring if needed.
func (m *Membership) evaluate() {
	now := time.Now()
	changed := false
	m.mu.Lock()
	for id, e := range m.members {
		if e.State == StateLeft {
			continue
		}
		since := now.Sub(e.LastSeen)
		next := e.State
		switch {
		case since >= m.opts.DeadTimeout:
			next = StateDead
		case since >= m.opts.SuspectTimeout:
			next = StateSuspect
		}
		if next != e.State {
			m.eventLocked(id, e.State+" -> "+next)
			if next == StateDead {
				m.opts.Pool.Drop(e.ClusterAddr)
			}
			e.State = next
			changed = true
		}
	}
	if changed {
		m.rebuildRingLocked()
	}
	m.mu.Unlock()
	if changed {
		m.fireChange()
	}
}

// owning reports whether a member should hold data.
func owning(e *Member) bool {
	return e.Role == RoleActive && (e.State == StateAlive || e.State == StateSuspect)
}

func (m *Membership) rebuildRingLocked() bool {
	var ids []string
	if m.self.Role == RoleActive && !m.leaving {
		ids = append(ids, m.self.ID)
	}
	for id, e := range m.members {
		if owning(e) {
			ids = append(ids, id)
		}
	}
	nr := ring.New(ids, m.opts.VNodes)
	old := m.ring.Load()
	if old != nil && equalIDs(old.Nodes(), nr.Nodes()) {
		return false
	}
	m.ring.Store(nr)
	return true
}

func equalIDs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (m *Membership) fireChange() {
	m.mu.RLock()
	fns := append([]func(*ring.Ring){}, m.onChange...)
	m.mu.RUnlock()
	r := m.Ring()
	for _, fn := range fns {
		fn(r)
	}
}

// SetRole changes a member's role (self or remote) with a new epoch; the
// change spreads by gossip. Used by the autoscaler and CP.ROLE admin command.
func (m *Membership) SetRole(id, role string) error {
	if role != RoleActive && role != RoleStandby {
		return fmt.Errorf("invalid role %q", role)
	}
	m.mu.Lock()
	var target *Member
	if id == m.self.ID {
		target = &m.self
	} else if e, ok := m.members[id]; ok {
		target = e
	} else {
		m.mu.Unlock()
		return fmt.Errorf("unknown node %q", id)
	}
	if target.Role == role {
		m.mu.Unlock()
		return nil
	}
	m.eventLocked(id, "role "+target.Role+" -> "+role+" (requested)")
	target.Role = role
	target.RoleEpoch++
	m.rebuildRingLocked()
	addr := ""
	if id != m.self.ID {
		addr = target.ClusterAddr
	}
	m.mu.Unlock()
	m.fireChange()
	if addr != "" {
		go m.ping(addr) // tell the target immediately rather than waiting a round
	}
	return nil
}

// Leave marks this node as leaving: it drops out of its own ring (so the
// rebalancer hands its data to the remaining owners) and announces the
// departure to every member.
func (m *Membership) Leave() {
	m.mu.Lock()
	m.leaving = true
	m.rebuildRingLocked()
	m.eventLocked(m.self.ID, "leaving")
	m.mu.Unlock()
	m.fireChange()
}

// AnnounceLeave sends a final "leaving" heartbeat to every live member.
func (m *Membership) AnnounceLeave() {
	m.mu.Lock()
	m.leaving = true
	m.mu.Unlock()
	var wg sync.WaitGroup
	for _, e := range m.Members() {
		if e.ID == m.self.ID || e.State == StateDead || e.State == StateLeft {
			continue
		}
		wg.Add(1)
		go func(addr string) { defer wg.Done(); m.ping(addr) }(e.ClusterAddr)
	}
	wg.Wait()
}

// AliveCount returns the number of reachable members including self.
func (m *Membership) AliveCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := 1
	for _, e := range m.members {
		if e.State == StateAlive || e.State == StateSuspect {
			n++
		}
	}
	return n
}

// HotReports returns each live peer's latest hot-key report (self excluded),
// ignoring reports older than maxAge.
func (m *Membership) HotReports(maxAge time.Duration) map[string][]HotKey {
	now := time.Now()
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := map[string][]HotKey{}
	for id, e := range m.members {
		if (e.State == StateAlive || e.State == StateSuspect) && now.Sub(e.HotAt) <= maxAge {
			out[id] = e.Hot
		}
	}
	return out
}
