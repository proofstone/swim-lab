package swimlab

import "testing"

// This is the grader. It builds clusters on the simulated network, injects faults,
// and asserts the properties a correct SWIM must hold. You should not need to edit it
// — make it pass by implementing the protocol.

func seedCluster(nw *Network, n int, cfg Config) []NodeID {
	ids := make([]NodeID, n)
	for i := 0; i < n; i++ {
		ids[i] = NodeID(i)
	}
	for _, id := range ids {
		node := nw.Add(id, cfg)
		node.Seed(ids)
	}
	return ids
}

func joinCluster(nw *Network, n int, cfg Config, seed NodeID) []NodeID {
	ids := make([]NodeID, n)
	for i := 0; i < n; i++ {
		ids[i] = NodeID(i)
	}
	for _, id := range ids {
		node := nw.Add(id, cfg)
		node.Join(seed)
	}
	return ids
}

func advanceUntil(nw *Network, cond func() bool, maxTicks int) bool {
	for i := 0; i < maxTicks; i++ {
		nw.Advance(1)
		if cond() {
			return true
		}
	}
	return false
}

// M-1: gossip works. Starting from a single seed, a 10-node cluster must converge on
// the full membership.
func TestJoinConvergence(t *testing.T) {
	cfg := DefaultConfig()
	nw := NewNetwork(1, 0.0)
	joinCluster(nw, 10, cfg, 0)
	if !advanceUntil(nw, func() bool { return nw.Converged(nil) }, 1000) {
		t.Fatal("cluster did not converge on full membership from a single seed")
	}
}

// M-2: detection. On a perfect network, a killed node is agreed dead by everyone —
// and no live node is ever wrongly declared dead.
func TestDetectDeath(t *testing.T) {
	cfg := DefaultConfig()
	nw := NewNetwork(1, 0.0)
	seedCluster(nw, 10, cfg)
	nw.Advance(50)

	victim := NodeID(5)
	nw.Kill(victim)
	if !advanceUntil(nw, func() bool { return nw.AllAgreeDead(victim) }, 300) {
		t.Fatalf("cluster failed to agree that node %d is dead", victim)
	}
	if fp := nw.FalsePositives(); fp != 0 {
		t.Fatalf("expected 0 false positives, got %d", fp)
	}
}

// M-3: no false positives under loss. This is the property a naive heartbeat detector
// cannot hold: with 10% of packets dropped and NOBODY dead, indirect probing and
// suspicion+refutation must keep every live node from ever being declared dead.
func TestNoFalsePositivesUnderLoss(t *testing.T) {
	for _, seed := range []int64{1, 2, 3, 4, 5} {
		cfg := DefaultConfig()
		cfg.Seed = seed
		nw := NewNetwork(seed, 0.10)
		seedCluster(nw, 20, cfg)
		nw.Advance(1200) // 120 periods of churn, no deaths
		if fp := nw.FalsePositives(); fp != 0 {
			t.Fatalf("seed %d: %d false positive(s) — a live node was wrongly declared dead under 10%% loss", seed, fp)
		}
	}
}

// M-4 (the flagship §4.1 milestone): a 20-node cluster under 10% loss detects a real
// death within the window AND produces zero false positives on the 19 survivors.
func TestDetectDeathUnderLoss(t *testing.T) {
	for _, seed := range []int64{1, 2, 3} {
		cfg := DefaultConfig()
		cfg.Seed = seed
		nw := NewNetwork(seed, 0.10)
		seedCluster(nw, 20, cfg)
		nw.Advance(200)

		victim := NodeID(7)
		nw.Kill(victim)
		if !advanceUntil(nw, func() bool { return nw.AllAgreeDead(victim) }, 800) {
			t.Fatalf("seed %d: cluster failed to detect node %d's death under loss within the window", seed, victim)
		}
		if fp := nw.FalsePositives(); fp != 0 {
			t.Fatalf("seed %d: %d false positive(s) on the survivors", seed, fp)
		}
	}
}

// M-5: refutation. A live node told it is suspected must bump its incarnation and
// flood "alive," and that refutation must restore it to Alive across the cluster.
func TestRefutation(t *testing.T) {
	cfg := DefaultConfig()
	nw := NewNetwork(1, 0.0)
	seedCluster(nw, 6, cfg)
	nw.Advance(30)

	x := NodeID(2)
	before := nw.Node(x).SelfIncarnation()

	// A rumor reaches X that X is suspected (as it would arrive piggybacked on a ping).
	nw.Node(x).Handle(nw.Now(), NodeID(0), Message{
		Type: Ping, From: 0, Target: x, Seq: 999,
		Updates: []Update{{Node: x, State: Suspect, Incarnation: before}},
	})

	if after := nw.Node(x).SelfIncarnation(); after <= before {
		t.Fatalf("node %d must refute a suspicion about itself by bumping its incarnation (was %d, still %d)", x, before, after)
	}
	if !advanceUntil(nw, func() bool { return nw.AllAgreeAlive(x) }, 200) {
		t.Fatalf("node %d's refutation did not restore it to Alive across the cluster", x)
	}
}
