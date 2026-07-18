//go:build !naive && !starter

package swimlab

import (
	"math/rand"
	"sort"
)

// swim.go — REFERENCE IMPLEMENTATION.
//
// This is the answer key: a correct, if deliberately compact, SWIM node that passes
// every test in this repo. To do the lab, reimplement the methods below yourself and
// keep the test suite green. To see a correct version run, this is it (it is the
// default build; `go test` grades it).
//
// SWIM has three moving parts, and the tests exist to check each one:
//   1. Failure detection — direct ping, then INDIRECT ping via k helpers, so a single
//      dropped packet does not look like a death.
//   2. Suspicion — a missed node is Suspect, not Dead; it gets SuspicionTicks to prove
//      itself before anyone declares it dead.
//   3. Refutation via incarnation numbers — a live node that hears it is suspected
//      bumps its incarnation and floods "I'm alive," overriding the suspicion.
//
// Membership gossip is piggybacked (full snapshot) on every message, so knowledge
// spreads without a separate round. Real SWIM bounds gossip for bandwidth; this lab
// grades correctness, not bytes.

type member struct {
	state        State
	incarnation  int
	suspectSince int // tick this node became Suspect (valid when state == Suspect)
}

type probe struct {
	target       NodeID
	seq          int
	sentAt       int
	indirectSent bool
	done         bool
}

type relay struct {
	requester NodeID
	target    NodeID
	reqSeq    int
}

// Node is one process running SWIM.
type Node struct {
	id   NodeID
	cfg  Config
	send func(to NodeID, m Message)
	rng  *rand.Rand

	members map[NodeID]*member
	selfInc int

	seq        int
	lastPeriod int
	cur        *probe        // this period's outstanding probe
	relays     map[int]relay // seq of an indirect ping -> who to answer

	order   []NodeID // shuffled round-robin ring of probe targets
	orderIx int
}

// NewNode creates a node. It sends by calling `send`; the harness wires that to the
// simulated network.
func NewNode(id NodeID, cfg Config, send func(to NodeID, m Message)) *Node {
	return &Node{
		id:      id,
		cfg:     cfg,
		send:    send,
		rng:     rand.New(rand.NewSource(cfg.Seed ^ int64(id)*2654435761)),
		members: map[NodeID]*member{},
		relays:  map[int]relay{},
	}
}

// Seed pre-populates the initial membership (every id Alive at incarnation 0). Use
// this when the cluster starts together and already knows its roster.
func (n *Node) Seed(ids []NodeID) {
	for _, id := range ids {
		if id != n.id {
			n.members[id] = &member{state: Alive, incarnation: 0}
		}
	}
}

// Join bootstraps knowledge of a single seed node; the rest of the roster is learned
// through gossip.
func (n *Node) Join(seed NodeID) {
	if seed != n.id {
		n.members[seed] = &member{state: Alive, incarnation: 0}
	}
}

// SelfIncarnation is this node's current incarnation number (bumped on refutation).
func (n *Node) SelfIncarnation() int { return n.selfInc }

// View returns what this node believes about `id`: its state, incarnation, and
// whether it is known at all.
func (n *Node) View(id NodeID) (State, int, bool) {
	if id == n.id {
		return Alive, n.selfInc, true
	}
	m, ok := n.members[id]
	if !ok {
		return Alive, 0, false
	}
	return m.state, m.incarnation, true
}

// Members is a snapshot of this node's view (for debugging/assertions).
func (n *Node) Members() map[NodeID]State {
	out := map[NodeID]State{n.id: Alive}
	for id, m := range n.members {
		out[id] = m.state
	}
	return out
}

// OnTick is one logical time step. It starts a new protocol period when due,
// escalates timed-out suspects to dead, and drives the current probe through its
// direct -> indirect -> suspect lifecycle.
func (n *Node) OnTick(now int) {
	if now-n.lastPeriod >= n.cfg.Period {
		n.lastPeriod = now
		n.startPeriod(now)
	}

	for _, m := range n.members {
		if m.state == Suspect && now-m.suspectSince >= n.cfg.SuspicionTicks {
			m.state = Dead
		}
	}

	if n.cur != nil && !n.cur.done {
		elapsed := now - n.cur.sentAt
		if !n.cur.indirectSent && elapsed >= n.cfg.PingTimeout {
			n.startIndirect()
		}
		if elapsed >= n.cfg.Period-1 {
			n.suspect(n.cur.target, now)
			n.cur.done = true
		}
	}
}

func (n *Node) startPeriod(now int) {
	n.cur = nil
	target, ok := n.nextTarget()
	if !ok {
		return
	}
	n.seq++
	n.cur = &probe{target: target, seq: n.seq, sentAt: now}
	n.send(target, n.msg(Ping, target, n.seq))
}

func (n *Node) startIndirect() {
	n.cur.indirectSent = true
	for _, h := range n.randomAlive(n.cfg.IndirectNodes, n.cur.target) {
		n.send(h, Message{Type: PingReq, From: n.id, Target: n.cur.target, Seq: n.cur.seq, Updates: n.snapshot()})
	}
}

// Handle processes one incoming message: apply its gossip, then act on its type.
func (n *Node) Handle(now int, from NodeID, m Message) {
	n.learn(from)
	n.merge(now, m.Updates)

	switch m.Type {
	case Ping:
		n.send(from, Message{Type: Ack, From: n.id, Target: n.id, Seq: m.Seq, Updates: n.snapshot()})

	case PingReq:
		// Probe m.Target on `from`'s behalf; remember to relay the ack back.
		n.seq++
		n.relays[n.seq] = relay{requester: from, target: m.Target, reqSeq: m.Seq}
		n.send(m.Target, Message{Type: Ping, From: n.id, Target: m.Target, Seq: n.seq, Updates: n.snapshot()})

	case Ack:
		// Ack for my own direct probe?
		if n.cur != nil && !n.cur.done && m.Seq == n.cur.seq && m.Target == n.cur.target {
			n.markAlive(m.Target)
			n.cur.done = true
		}
		// Ack for an indirect probe I made for someone else? Relay it on.
		if r, ok := n.relays[m.Seq]; ok && m.Target == r.target {
			delete(n.relays, m.Seq)
			n.send(r.requester, Message{Type: Ack, From: n.id, Target: r.target, Seq: r.reqSeq, Updates: n.snapshot()})
		}
	}
}

// merge applies gossiped updates using SWIM's precedence rules, and refutes any
// suspicion about this node itself.
func (n *Node) merge(now int, ups []Update) {
	for _, u := range ups {
		if u.Node == n.id {
			if (u.State == Suspect || u.State == Dead) && u.Incarnation >= n.selfInc {
				n.selfInc = u.Incarnation + 1 // refute: "I'm alive, and newer than your rumor"
			}
			continue
		}
		m := n.members[u.Node]
		if m == nil {
			m = &member{state: Alive, incarnation: -1}
			n.members[u.Node] = m
		}
		if m.state == Dead {
			continue // dead is terminal
		}
		switch u.State {
		case Alive:
			if u.Incarnation > m.incarnation {
				m.incarnation = u.Incarnation
				m.state = Alive
			}
		case Suspect:
			if u.Incarnation > m.incarnation || (u.Incarnation == m.incarnation && m.state == Alive) {
				m.incarnation = u.Incarnation
				if m.state != Suspect {
					m.state = Suspect
					m.suspectSince = now
				}
			}
		case Dead:
			if u.Incarnation >= m.incarnation {
				m.incarnation = u.Incarnation
				m.state = Dead
			}
		}
	}
}

func (n *Node) suspect(id NodeID, now int) {
	m := n.members[id]
	if m == nil || m.state != Alive {
		return
	}
	m.state = Suspect
	m.suspectSince = now
}

func (n *Node) markAlive(id NodeID) {
	if m := n.members[id]; m != nil && m.state == Suspect {
		m.state = Alive
	}
}

func (n *Node) learn(id NodeID) {
	if id != n.id && n.members[id] == nil {
		n.members[id] = &member{state: Alive, incarnation: 0}
	}
}

func (n *Node) snapshot() []Update {
	ups := make([]Update, 0, len(n.members)+1)
	ups = append(ups, Update{Node: n.id, State: Alive, Incarnation: n.selfInc})
	ids := make([]NodeID, 0, len(n.members))
	for id := range n.members {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		m := n.members[id]
		ups = append(ups, Update{Node: id, State: m.state, Incarnation: m.incarnation})
	}
	return ups
}

func (n *Node) msg(t MsgType, target NodeID, seq int) Message {
	return Message{Type: t, From: n.id, Target: target, Seq: seq, Updates: n.snapshot()}
}

func (n *Node) nextTarget() (NodeID, bool) {
	for tries := 0; tries < 2; tries++ {
		for n.orderIx < len(n.order) {
			t := n.order[n.orderIx]
			n.orderIx++
			if m, ok := n.members[t]; ok && m.state != Dead {
				return t, true
			}
		}
		n.order = n.candidates(false, -1) // -1: no exclusion (real ids are >= 0)
		n.orderIx = 0
		if len(n.order) == 0 {
			return 0, false
		}
	}
	return 0, false
}

func (n *Node) randomAlive(k int, exclude NodeID) []NodeID {
	c := n.candidates(true, exclude)
	if len(c) > k {
		c = c[:k]
	}
	return c
}

// candidates returns a shuffled slice of member ids. If aliveOnly, only Alive members
// (excluding `exclude`); otherwise all non-Dead members. Sorting before the shuffle
// keeps the result deterministic for a given RNG state.
func (n *Node) candidates(aliveOnly bool, exclude NodeID) []NodeID {
	var c []NodeID
	for id, m := range n.members {
		if id == exclude {
			continue
		}
		if aliveOnly && m.state != Alive {
			continue
		}
		if m.state == Dead {
			continue
		}
		c = append(c, id)
	}
	sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
	n.rng.Shuffle(len(c), func(i, j int) { c[i], c[j] = c[j], c[i] })
	return c
}
