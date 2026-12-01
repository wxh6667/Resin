package routing

import (
	"errors"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

var ErrNoAvailableNodes = errors.New("no available nodes")

const (
	// randomRouteSampleSize is how many distinct nodes one random route
	// samples before scoring. A wider cohort keeps the pick random while
	// making it very unlikely to land on a slow node.
	randomRouteSampleSize = 8
	// randomRouteTopBand is how many of the best-scored candidates are
	// eligible for the final uniform pick. The band keeps successive
	// requests spread across good nodes instead of pinning one.
	randomRouteTopBand = 2
	// randomRoutePickAttempts bounds duplicate re-picks per sample slot.
	randomRoutePickAttempts = 4
)

// randomRouteFreshTiers is the freshness ladder used to prefer recently
// probed nodes. A node with a successful latency sample inside the first
// window is preferred over any node without one; the fallback windows keep
// the pool from emptying when the probe cycle is slower than the first tier.
var randomRouteFreshTiers = [...]time.Duration{
	30 * time.Second,
	5 * time.Minute,
	time.Hour,
}

var randomRouteRNGPool = sync.Pool{
	New: func() any {
		return rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	},
}

// randomRoute samples a small cohort from the platform's routable view and
// picks uniformly among the best-scored candidates. Compared with pairwise
// P2C, the wider cohort is far less likely to select a slow node, while the
// final band keeps decisions random and load spread.
//
// Candidates are first bucketed by probe freshness: a node with a successful
// latency sample in the last 30s beats any node without one. The 5-minute and
// 1-hour fallbacks keep the pool populated when the probe cycle is slower than
// the first tier. Within the freshest non-empty bucket the configured
// latency/load policy score applies.
//
// It intentionally trusts Platform.View as the routable source of truth and
// does not do extra pool scans/availability validation on the hot path.
// Post-pick race handling (node removed right after selection) is handled by
// the caller in RouteRequest.
func randomRoute(
	plat *platform.Platform,
	stats *IPLoadStats,
	pool PoolAccessor,
	targetDomain string,
	authorities []string,
	p2cWindow time.Duration,
	exclude map[node.Hash]struct{},
) (node.Hash, error) {
	view := plat.View()
	size := view.Size()
	if size == 0 {
		return node.Zero, ErrNoAvailableNodes
	}

	rng := randomRouteRNGPool.Get().(*rand.Rand)
	defer randomRouteRNGPool.Put(rng)

	if size == 1 {
		h, ok := view.RandomPick(rng)
		if !ok || isExcluded(exclude, h) {
			return node.Zero, ErrNoAvailableNodes
		}
		return h, nil
	}

	sampleSize := randomRouteSampleSize
	if size < sampleSize {
		sampleSize = size
	}
	now := time.Now()
	candidates := make([]routeCandidate, 0, sampleSize)
	collect := func(h node.Hash) {
		if isExcluded(exclude, h) {
			return
		}
		entry, _ := pool.GetEntry(h)
		latency, tier := candidateLatency(entry, targetDomain, authorities, now, p2cWindow)
		candidates = append(candidates, routeCandidate{
			h:     h,
			tier:  tier,
			score: calculateScore(h, latency, plat, stats, pool),
		})
	}
	if size <= sampleSize {
		// Small pools are scored exhaustively: random sampling could miss
		// the only fresh node and hand the request to a stale one.
		view.Range(func(h node.Hash) bool {
			collect(h)
			return true
		})
	} else {
		seen := make(map[node.Hash]struct{}, sampleSize)
		for attempts := 0; len(candidates) < sampleSize && attempts < sampleSize*randomRoutePickAttempts; attempts++ {
			h, ok := view.RandomPick(rng)
			if !ok {
				break
			}
			if _, dup := seen[h]; dup {
				continue
			}
			seen[h] = struct{}{}
			collect(h)
		}
	}
	if len(candidates) == 0 {
		return node.Zero, ErrNoAvailableNodes
	}

	bestTier := candidates[0].tier
	for _, candidate := range candidates[1:] {
		if candidate.tier < bestTier {
			bestTier = candidate.tier
		}
	}
	band := make([]routeCandidate, 0, randomRouteTopBand)
	for _, candidate := range candidates {
		if candidate.tier == bestTier {
			band = append(band, candidate)
		}
	}
	sort.SliceStable(band, func(i, j int) bool { return band[i].score < band[j].score })
	if len(band) > randomRouteTopBand {
		band = band[:randomRouteTopBand]
	}
	return band[rng.IntN(len(band))].h, nil
}

type routeCandidate struct {
	h     node.Hash
	tier  int
	score float64
}

// candidateLatency returns the candidate's own recent latency and the
// freshness tier it came from. Lower tier = fresher successful probe; a tier
// of len(tiers) means no recent sample at all.
func candidateLatency(
	entry *node.NodeEntry,
	target string,
	authorities []string,
	now time.Time,
	fallbackWindow time.Duration,
) (time.Duration, int) {
	tiers := randomRouteFreshTiers[:]
	if fallbackWindow > tiers[len(tiers)-1] {
		tiers = append(tiers, fallbackWindow)
	}
	for tier, window := range tiers {
		if latency, ok := lookupRecentDomainLatency(entry, target, now, window); ok {
			return latency, tier
		}
		if latency, ok := averageRecentAuthorityLatency(entry, authorities, now, window); ok {
			return latency, tier
		}
	}
	return 0, len(tiers)
}

// compareLatencies determines the latency values for h1 and h2.
// Implements the 3-level comparison logic:
// 1. Target domain present in both and recent.
// 2. Common authority domains present in both and recent.
// 3. Fallback to 0 (empty) for both.
func compareLatencies(
	h1, h2 node.Hash,
	pool PoolAccessor,
	target string,
	authorities []string,
	window time.Duration,
) (time.Duration, time.Duration) {
	e1, ok1 := pool.GetEntry(h1)
	e2, ok2 := pool.GetEntry(h2)
	if !ok1 || !ok2 || e1.LatencyTable == nil || e2.LatencyTable == nil {
		return 0, 0
	}

	now := time.Now()

	// 1. Target domain check.
	// target can be empty if extracted domain is invalid/empty, handle gracefully.
	lat1, ok1 := lookupRecentDomainLatency(e1, target, now, window)
	lat2, ok2 := lookupRecentDomainLatency(e2, target, now, window)
	if ok1 && ok2 {
		return lat1, lat2
	}

	// 2. Authority intersection check.
	lat1, lat2, ok := averageComparableAuthorityLatencies(e1, e2, authorities, now, window)
	if ok {
		return lat1, lat2
	}

	// 3. Fallback.
	return 0, 0
}

func isRecent(t time.Time, now time.Time, window time.Duration) bool {
	return now.Sub(t) <= window
}

// calculateScore computes the score for a node based on platform allocation policy.
// Lower is better.
func calculateScore(
	h node.Hash,
	latency time.Duration,
	plat *platform.Platform,
	stats *IPLoadStats,
	pool PoolAccessor,
) float64 {
	entry, _ := pool.GetEntry(h)
	// If entry is nil (race), treat as high load/latency?
	// But we hold ref via pool, only deletion removes it.
	// Assuming existence since we just picked it from view.

	// Lease count from stats.
	var leaseCount int64
	if entry != nil {
		ip := entry.GetEgressIP()
		if ip.IsValid() {
			leaseCount = stats.Get(ip)
		}
	}

	// If latency is 0 (empty/incompatible), score = LeaseCount strictly.
	if latency <= 0 {
		return float64(leaseCount)
	}

	// Policy-based scoring.
	switch plat.AllocationPolicy {
	case platform.AllocationPolicyPreferLowLatency:
		return float64(latency)
	case platform.AllocationPolicyPreferIdleIP:
		return float64(leaseCount)
	case platform.AllocationPolicyBalanced:
		fallthrough
	default:
		// (LeaseCount + 1) * Latency
		return float64(leaseCount+1) * float64(latency)
	}
}
