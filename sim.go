package swimlab

import (
	"math/rand"
	"sort"
)

// Network is a deterministic, in-memory simulation of an unreliable network. The
// test suite drives it; you do not edit it. It delivers messages with a fixed
// latency, drops a configurable fraction at random (from a seeded RNG, so every run
// is reproducible), and lets the harness kill or isolate nodes.
//
// Determinism is the point: a graded lab cannot depend on wall-clock timers or
// goroutine scheduling. Everything here advances one logical tick at a time, in a
// fixed order, so the same seed always produces the same history.
type Network struct {
	nodes map[NodeID]*Node
	up    map[NodeID]bool // false once a process is Kill()ed
	iso   map[NodeID]int  // node -> tick until which it is Isolate()d
	q     []timedMsg
	now   int
	rng   *rand.Rand
	loss  float64
	lat   int
}

type timedMsg struct {
	at   int
	from NodeID
	to   NodeID
	m    Message
}

// NewNetwork builds a network with the given RNG seed and per-message loss
// probability (0.0 = perfect, 0.1 = 10% of messages dropped).
func NewNetwork(seed int64, loss float64) *Network {
	return &Network{
		nodes: map[NodeID]*Node{},
		up:    map[NodeID]bool{},
		iso:   map[NodeID]int{},
		rng:   rand.New(rand.NewSource(seed)),
		loss:  loss,
		lat:   1,
	}
}

// Add creates a node on the network and returns it. The node sends by handing
// messages back to the network, which schedules (or drops) them.
func (nw *Network) Add(id NodeID, cfg Config) *Node {
	n := NewNode(id, cfg, func(to NodeID, m Message) { nw.enqueue(id, to, m) })
	nw.nodes[id] = n
	nw.up[id] = true
	return n
}

// Node returns the node with the given id (for assertions in tests).
func (nw *Network) Node(id NodeID) *Node { return nw.nodes[id] }

// Now is the current logical tick.
func (nw *Network) Now() int { return nw.now }

// Kill takes a process down permanently: it stops ticking and stops answering.
func (nw *Network) Kill(id NodeID) { nw.up[id] = false }

// Isolate cuts a *living* node off from the network until tick `until`: every
// message to or from it is dropped, but the process keeps running. This is how the
// suite tests refutation — a node that is wrongly suspected while still alive.
func (nw *Network) Isolate(id NodeID, until int) { nw.iso[id] = until }

func (nw *Network) isolated(id NodeID) bool { return nw.now < nw.iso[id] }

func (nw *Network) enqueue(from, to NodeID, m Message) {
	if nw.isolated(from) {
		return
	}
	if nw.rng.Float64() < nw.loss {
		return // dropped
	}
	nw.q = append(nw.q, timedMsg{at: nw.now + nw.lat, from: from, to: to, m: m})
}

// Advance runs the simulation forward by n ticks. Each tick: deliver all messages
// due now (skipping dead/isolated receivers), then let every live node take one
// OnTick step, in ascending id order so the run is deterministic.
func (nw *Network) Advance(n int) {
	for i := 0; i < n; i++ {
		nw.now++

		var due, rest []timedMsg
		for _, t := range nw.q {
			if t.at <= nw.now {
				due = append(due, t)
			} else {
				rest = append(rest, t)
			}
		}
		nw.q = rest
		for _, t := range due {
			if !nw.up[t.to] || nw.isolated(t.to) || nw.isolated(t.from) {
				continue
			}
			nw.nodes[t.to].Handle(nw.now, t.from, t.m)
		}

		for _, id := range nw.sortedIDs() {
			if nw.up[id] {
				nw.nodes[id].OnTick(nw.now)
			}
		}
	}
}

func (nw *Network) sortedIDs() []NodeID {
	ids := make([]NodeID, 0, len(nw.nodes))
	for id := range nw.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// --- assertions the test suite builds on ------------------------------------

// FalsePositives returns the number of (observer, victim) pairs where a live node
// believes another live node is Dead. For correct SWIM under loss this must be 0.
func (nw *Network) FalsePositives() int {
	count := 0
	for _, obs := range nw.sortedIDs() {
		if !nw.up[obs] {
			continue
		}
		for _, victim := range nw.sortedIDs() {
			if victim == obs || !nw.up[victim] {
				continue
			}
			if st, _, ok := nw.nodes[obs].View(victim); ok && st == Dead {
				count++
			}
		}
	}
	return count
}

// AllAgreeDead reports whether every live node believes `victim` is Dead.
func (nw *Network) AllAgreeDead(victim NodeID) bool {
	for _, obs := range nw.sortedIDs() {
		if !nw.up[obs] || obs == victim {
			continue
		}
		st, _, ok := nw.nodes[obs].View(victim)
		if !ok || st != Dead {
			return false
		}
	}
	return true
}

// AllAgreeAlive reports whether every live node believes `who` is Alive.
func (nw *Network) AllAgreeAlive(who NodeID) bool {
	for _, obs := range nw.sortedIDs() {
		if !nw.up[obs] || obs == who {
			continue
		}
		st, _, ok := nw.nodes[obs].View(who)
		if !ok || st != Alive {
			return false
		}
	}
	return true
}

// Converged reports whether every live node's view of the full membership agrees:
// all live processes seen Alive, and `dead` (if any) seen Dead, by everyone.
func (nw *Network) Converged(dead map[NodeID]bool) bool {
	for _, obs := range nw.sortedIDs() {
		if !nw.up[obs] {
			continue
		}
		for _, other := range nw.sortedIDs() {
			if other == obs {
				continue
			}
			st, _, ok := nw.nodes[obs].View(other)
			if !ok {
				return false
			}
			want := Alive
			if dead[other] {
				want = Dead
			}
			if st != want {
				return false
			}
		}
	}
	return true
}
