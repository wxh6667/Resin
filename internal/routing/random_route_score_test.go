package routing

import (
	"fmt"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

// TestRandomRoute_PrefersFreshLowLatencyNodes guards the scored cohort
// selection: with ten equally fresh nodes, the two fastest must dominate the
// picks and the slowest must almost never be chosen.
func TestRandomRoute_PrefersFreshLowLatencyNodes(t *testing.T) {
	pool := newRouterTestPool()
	plat := platform.NewPlatform("plat-score", "Plat-Score", nil, nil)
	pool.addPlatform(plat)

	now := time.Now()
	latencyMS := []int{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	hashes := make([]node.Hash, 0, len(latencyMS))
	for i, ms := range latencyMS {
		h, entry := newRoutableEntry(t, fmt.Sprintf(`{"id":"score-%d"}`, i), fmt.Sprintf("198.51.100.%d", i+1))
		entry.LatencyTable.LoadEntry("cloudflare.com", node.DomainLatencyStats{
			Ewma:        time.Duration(ms) * time.Millisecond,
			LastUpdated: now,
		})
		pool.addEntry(h, entry)
		hashes = append(hashes, h)
	}
	pool.rebuildPlatformView(plat)

	stats := NewIPLoadStats()
	counts := make(map[node.Hash]int, len(hashes))
	const iterations = 2000
	for i := 0; i < iterations; i++ {
		h, err := randomRoute(plat, stats, pool, "example.com", []string{"cloudflare.com"}, 10*time.Minute, nil)
		if err != nil {
			t.Fatalf("randomRoute failed on iteration %d: %v", i, err)
		}
		counts[h]++
	}

	if got := counts[hashes[0]] + counts[hashes[1]]; got < iterations*50/100 {
		t.Fatalf("two fastest nodes picked %d/%d times, want >= 50%%; full counts=%v", got, iterations, counts)
	}
	if got := counts[hashes[len(hashes)-1]]; got > iterations*5/100 {
		t.Fatalf("slowest node picked %d/%d times, want <= 5%%; full counts=%v", got, iterations, counts)
	}
}

// TestRandomRoute_FreshnessTierWins verifies that a node probed within the
// 30-second tier is preferred over a much faster node whose only sample is an
// hour old.
func TestRandomRoute_FreshnessTierWins(t *testing.T) {
	pool := newRouterTestPool()
	plat := platform.NewPlatform("plat-fresh", "Plat-Fresh", nil, nil)
	pool.addPlatform(plat)

	hFresh, fresh := newRoutableEntry(t, `{"id":"fresh"}`, "198.51.100.50")
	fresh.LatencyTable.LoadEntry("cloudflare.com", node.DomainLatencyStats{
		Ewma:        200 * time.Millisecond,
		LastUpdated: time.Now(),
	})
	hStale, stale := newRoutableEntry(t, `{"id":"stale"}`, "198.51.100.51")
	stale.LatencyTable.LoadEntry("cloudflare.com", node.DomainLatencyStats{
		Ewma:        5 * time.Millisecond,
		LastUpdated: time.Now().Add(-90 * time.Minute),
	})
	pool.addEntry(hFresh, fresh)
	pool.addEntry(hStale, stale)
	pool.rebuildPlatformView(plat)

	stats := NewIPLoadStats()
	for i := 0; i < 200; i++ {
		h, err := randomRoute(plat, stats, pool, "example.com", []string{"cloudflare.com"}, 10*time.Minute, nil)
		if err != nil {
			t.Fatalf("randomRoute failed: %v", err)
		}
		if h != hFresh {
			t.Fatalf("iteration=%d picked stale node %s; fresh node should win the freshness tier", i, h.Hex())
		}
	}
}
