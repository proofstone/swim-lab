//go:build starter

package swimlab

import "math/rand"

// swim_starter.go — YOUR STARTING POINT.
//
// This is the lab. Build it with `go test -tags starter` and you will see every test
// fail: the node does nothing yet. Your job is to fill in the methods below until the
// suite is green — at which point you have implemented SWIM.
//
// Work in this order (each maps to a milestone in the README):
//   1. OnTick: every Period ticks, pick a target and Ping it. On no ack by period end,
//      mark it Suspect (not Dead).                            -> TestConvergence, TestDetectDeath
//   2. Handle: answer a Ping with an Ack; on an Ack, clear the probe / mark Alive.
//   3. Indirect probing: on a PingTimeout with no ack, send PingReq to k helpers, and
//      relay their acks back.                                 -> TestDetectDeathUnderLoss
//   4. Suspicion timer: a Suspect older than SuspicionTicks becomes Dead.
//   5. Refutation: in merge(), a Suspect/Dead rumor about YOURSELF bumps your
//      incarnation and floods "alive."                        -> TestNoFalsePositives, TestRefutation
//
// The reference implementation in swim.go is the answer key if you get stuck.

type Node struct {
	id      NodeID
	cfg     Config
	send    func(to NodeID, m Message)
	rng     *rand.Rand
	selfInc int
	// TODO: track what you believe about every other node (state + incarnation),
	// and your outstanding probe / indirect relays.
}

func NewNode(id NodeID, cfg Config, send func(to NodeID, m Message)) *Node {
	return &Node{
		id:   id,
		cfg:  cfg,
		send: send,
		rng:  rand.New(rand.NewSource(cfg.Seed ^ int64(id)*2654435761)),
	}
}

func (n *Node) Seed(ids []NodeID) {
	// TODO: record every id as Alive at incarnation 0.
}

func (n *Node) Join(seed NodeID) {
	// TODO: record `seed` as Alive; learn the rest through gossip.
}

func (n *Node) SelfIncarnation() int { return n.selfInc }

func (n *Node) View(id NodeID) (State, int, bool) {
	if id == n.id {
		return Alive, n.selfInc, true
	}
	// TODO: return your belief about `id`.
	return Alive, 0, false
}

func (n *Node) Members() map[NodeID]State {
	// TODO: return a snapshot of your view.
	return map[NodeID]State{n.id: Alive}
}

func (n *Node) OnTick(now int) {
	// TODO: start a period, drive probes, escalate suspects. (Milestones 1, 3, 4.)
}

func (n *Node) Handle(now int, from NodeID, m Message) {
	// TODO: apply gossip (m.Updates), then answer Ping / handle Ack / relay PingReq.
	// (Milestones 2, 3, 5.)
}
