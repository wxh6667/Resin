package topology

import (
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/subscription"
)

// SubscriptionHealth aggregates the routing health of the nodes referenced by
// one subscription. It is computed on demand so the API and the background
// monitor share one definition.
type SubscriptionHealth struct {
	NodeCount        int
	HealthyCount     int
	CircuitOpenCount int
	MeasuredCount    int
	AvgLatencyMS     float64
}

// SummarizeSubscription walks the subscription's managed nodes.
// isHealthy may be nil when the subscription is disabled (healthy count stays
// zero). authorities scopes latency averaging; nil skips averaging while still
// counting nodes that have any latency record.
func (p *GlobalNodePool) SummarizeSubscription(
	sub *subscription.Subscription,
	isHealthy func(*node.NodeEntry) bool,
	authorities []string,
) SubscriptionHealth {
	var health SubscriptionHealth
	if p == nil || sub == nil {
		return health
	}
	managed := sub.ManagedNodes()
	if managed == nil {
		return health
	}

	var latencySum float64
	var latencyCount int
	managed.RangeNodes(func(hash node.Hash, n subscription.ManagedNode) bool {
		if n.Evicted {
			return true
		}
		health.NodeCount++

		entry, ok := p.GetEntry(hash)
		if !ok {
			return true
		}
		if entry.IsCircuitOpen() {
			health.CircuitOpenCount++
		}
		if isHealthy != nil && isHealthy(entry) {
			health.HealthyCount++
		}
		if entry.HasLatency() {
			health.MeasuredCount++
			if len(authorities) > 0 {
				if ms, ok := node.AverageEWMAForDomainsMs(entry, authorities); ok {
					latencySum += ms
					latencyCount++
				}
			}
		}
		return true
	})
	if latencyCount > 0 {
		health.AvgLatencyMS = latencySum / float64(latencyCount)
	}
	return health
}
