package topology

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
)

func TestSummarizeSubscription(t *testing.T) {
	pool, subMgr := newHealthTestPool(3)
	sub := subMgr.Lookup("s1")

	mn := subscription.NewManagedNodes()
	hashes := make([]node.Hash, 3)
	for i := range hashes {
		raw := []byte(fmt.Sprintf(`{"type":"ss","server":"10.0.0.%d"}`, i+1))
		h := node.HashFromRawOptions(raw)
		hashes[i] = h
		mn.StoreNode(h, subscription.ManagedNode{Tags: []string{"node"}})
	}
	sub.SwapManagedNodes(mn)
	for i, h := range hashes {
		raw := []byte(fmt.Sprintf(`{"type":"ss","server":"10.0.0.%d"}`, i+1))
		pool.AddNodeFromSub(h, raw, "s1")
	}

	evaluator := pool.MakeHealthyAndEnabledEvaluator()
	health := pool.SummarizeSubscription(sub, evaluator, []string{"gstatic.com"})
	if health.NodeCount != 3 {
		t.Fatalf("node count: got %d, want 3", health.NodeCount)
	}
	if health.HealthyCount != 0 {
		t.Fatalf("new nodes should be circuit-open, healthy=%d", health.HealthyCount)
	}
	if health.CircuitOpenCount != 3 {
		t.Fatalf("circuit open count: got %d, want 3", health.CircuitOpenCount)
	}
	if health.MeasuredCount != 0 {
		t.Fatalf("measured count: got %d, want 0", health.MeasuredCount)
	}

	// Mark one node healthy and give it an authority latency sample.
	entry, ok := pool.GetEntry(hashes[0])
	if !ok {
		t.Fatal("entry not found")
	}
	ob := testutil.NewNoopOutbound()
	entry.Outbound.Store(&ob)
	pool.RecordResult(hashes[0], true)
	latency := 80 * time.Millisecond
	pool.RecordLatency(hashes[0], "gstatic.com", &latency)

	health = pool.SummarizeSubscription(sub, evaluator, []string{"gstatic.com"})
	if health.HealthyCount != 1 {
		t.Fatalf("healthy count: got %d, want 1", health.HealthyCount)
	}
	if health.CircuitOpenCount != 2 {
		t.Fatalf("circuit open count: got %d, want 2", health.CircuitOpenCount)
	}
	if health.MeasuredCount != 1 {
		t.Fatalf("measured count: got %d, want 1", health.MeasuredCount)
	}
	if math.Abs(health.AvgLatencyMS-80) > 0.001 {
		t.Fatalf("avg latency: got %v, want 80", health.AvgLatencyMS)
	}
}
