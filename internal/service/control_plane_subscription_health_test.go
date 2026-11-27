package service

import (
	"math"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
)

func TestSubToResponse_IncludesHealthDetails(t *testing.T) {
	cp, subMgr, pool := newCleanupSubscriptionTestService()
	sub := subscription.NewSubscription("sub-health", "sub-health", "https://example.com/health", true, false)
	subMgr.Register(sub)

	raw := []byte(`{"type":"ss","server":"9.9.9.9","port":443}`)
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, sub.ID)
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"node"}})

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	ob := testutil.NewNoopOutbound()
	entry.Outbound.Store(&ob)
	pool.RecordResult(hash, true)
	latency := 120 * time.Millisecond
	pool.RecordLatency(hash, "gstatic.com", &latency)

	resp := cp.subToResponse(sub)

	if resp.NodeCount != 1 || resp.HealthyNodeCount != 1 {
		t.Fatalf("node counts: got healthy=%d total=%d, want 1/1", resp.HealthyNodeCount, resp.NodeCount)
	}
	if resp.CircuitOpenCount != 0 {
		t.Fatalf("circuit open count: got %d, want 0", resp.CircuitOpenCount)
	}
	if resp.MeasuredNodeCount != 1 {
		t.Fatalf("measured count: got %d, want 1", resp.MeasuredNodeCount)
	}
	if math.Abs(resp.AvgLatencyMS-120) > 0.001 {
		t.Fatalf("avg latency: got %v, want 120", resp.AvgLatencyMS)
	}
}
