package service

import (
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/geoip"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/topology"
)

func TestNodeSummary_IncludesMediaTags(t *testing.T) {
	subMgr := topology.NewSubscriptionManager()
	pool := newNodeListTestPool(subMgr)
	sub := subscription.NewSubscription("sub-media", "sub-media", "https://example.com/media", true, false)
	subMgr.Register(sub)

	hash := addRoutableNodeForSubscription(
		t,
		pool,
		sub,
		[]byte(`{"type":"ss","server":"5.5.5.5","port":443}`),
		"203.0.113.5",
	)
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	entry.SetMediaTags(map[string]string{"openai": "GPT-US", "netflix": "NF-JP"}, time.Now())

	cp := &ControlPlaneService{Pool: pool, SubMgr: subMgr, GeoIP: &geoip.Service{}}
	nodes, err := cp.ListNodes(NodeFilters{})
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("node count: got %d, want 1", len(nodes))
	}
	if got := nodes[0].MediaTags["openai"]; got != "GPT-US" {
		t.Fatalf("openai tag: got %q, want GPT-US", got)
	}
	if got := nodes[0].MediaTags["netflix"]; got != "NF-JP" {
		t.Fatalf("netflix tag: got %q, want NF-JP", got)
	}
	if nodes[0].MediaUpdatedAt == "" {
		t.Fatal("media_updated_at should be populated")
	}
}
