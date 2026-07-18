//go:build naive

package swimlab

import (
	"math/rand"
	"sort"
)

// swim_naive.go — a DELIBERATELY NAIVE failure detector, built to fail one test on
// purpose. Build it with `go test -tags naive`.
//
// It gossips membership exactly like the real thing, so with a perfect network it
// converges and detects a genuine death. What it lacks is the SWIM core: no indirect
// probing, no suspicion, no refutation. It simply pings one node per period and, if
// the ack does not arrive, declares that node dead on the spot.
//
// That is fine until packets drop. Then a single lost ping becomes a phantom death —
// which is exactly why TestNoFalsePositivesUnderLoss (and the 20-node death-under-loss
// test) go red here and green for the reference. The gap between this file and swim.go
// *is* the lesson.

type member struct {
	state       State
	incarnation int
}

type probe struct {
	target NodeID
	seq    int
	sentAt int
	done   bool
}

type Node struct {
	id   NodeID
	cfg  Config
	send func(to NodeID, m Message)
	rng  *rand.Rand

	members map[NodeID]*member
	selfInc int

	seq        int
	lastPeriod int
	cur        *probe

	order   []NodeID
	orderIx int
}

func NewNode(id NodeID, cfg Config, send func(to NodeID, m Message)) *Node {
	return &Node{
		id:      id,
		cfg:     cfg,
		send:    send,
		rng:     rand.New(rand.NewSource(cfg.Seed ^ int64(id)*2654435761)),
		members: map[NodeID]*member{},
	}
}

func (n *Node) Seed(ids []NodeID) {
	for _, id := range ids {
		if id != n.id {
			n.members[id] = &member{state: Alive}
		}
	}
}

func (n *Node) Join(seed NodeID) {
	if seed != n.id {
		n.members[seed] = &member{state: Alive}
	}
}

func (n *Node) SelfIncarnation() int { return n.selfInc }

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

func (n *Node) Members() map[NodeID]State {
	out := map[NodeID]State{n.id: Alive}
	for id, m := range n.members {
		out[id] = m.state
	}
	return out
}

func (n *Node) OnTick(now int) {
	if now-n.lastPeriod >= n.cfg.Period {
		n.lastPeriod = now
		n.startPeriod(now)
	}
	if n.cur != nil && !n.cur.done && now-n.cur.sentAt >= n.cfg.Period-1 {
		// no ack this period -> declare dead immediately (the naive mistake)
		if m := n.members[n.cur.target]; m != nil && m.state == Alive {
			m.state = Dead
		}
		n.cur.done = true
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
	n.send(target, Message{Type: Ping, From: n.id, Target: target, Seq: n.seq, Updates: n.snapshot()})
}

func (n *Node) Handle(now int, from NodeID, m Message) {
	n.learn(from)
	n.merge(m.Updates)
	switch m.Type {
	case Ping:
		n.send(from, Message{Type: Ack, From: n.id, Target: n.id, Seq: m.Seq, Updates: n.snapshot()})
	case Ack:
		if n.cur != nil && !n.cur.done && m.Seq == n.cur.seq && m.Target == n.cur.target {
			if mm := n.members[m.Target]; mm != nil && mm.state != Dead {
				mm.state = Alive
			}
			n.cur.done = true
		}
	}
}

func (n *Node) merge(ups []Update) {
	for _, u := range ups {
		if u.Node == n.id {
			continue // naive: no refutation
		}
		m := n.members[u.Node]
		if m == nil {
			m = &member{state: Alive, incarnation: -1}
			n.members[u.Node] = m
		}
		if m.state == Dead {
			continue
		}
		switch u.State {
		case Alive:
			if u.Incarnation > m.incarnation {
				m.incarnation = u.Incarnation
			}
		case Dead:
			m.state = Dead
		}
	}
}

func (n *Node) learn(id NodeID) {
	if id != n.id && n.members[id] == nil {
		n.members[id] = &member{state: Alive}
	}
}

func (n *Node) snapshot() []Update {
	ups := []Update{{Node: n.id, State: Alive, Incarnation: n.selfInc}}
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

func (n *Node) nextTarget() (NodeID, bool) {
	for tries := 0; tries < 2; tries++ {
		for n.orderIx < len(n.order) {
			t := n.order[n.orderIx]
			n.orderIx++
			if m, ok := n.members[t]; ok && m.state != Dead {
				return t, true
			}
		}
		var c []NodeID
		for id, m := range n.members {
			if m.state != Dead {
				c = append(c, id)
			}
		}
		sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
		n.rng.Shuffle(len(c), func(i, j int) { c[i], c[j] = c[j], c[i] })
		n.order = c
		n.orderIx = 0
		if len(n.order) == 0 {
			return 0, false
		}
	}
	return 0, false
}
