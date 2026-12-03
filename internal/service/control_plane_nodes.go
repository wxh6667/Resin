package service

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/probe"
	"github.com/Resinat/Resin/internal/subscription"
)

// ------------------------------------------------------------------
// Nodes
// ------------------------------------------------------------------

// NodeFilters holds query filters for listing nodes.
type NodeFilters struct {
	PlatformID     *string
	SubscriptionID *string
	Enabled        *bool
	Region         *string
	CircuitOpen    *bool
	HasOutbound    *bool
	EgressIP       *string
	ProbedSince    *time.Time
	TagKeyword     *string
}

// ListNodes returns nodes from the pool with optional filters.
func (s *ControlPlaneService) ListNodes(filters NodeFilters) ([]NodeSummary, error) {
	subLookup := s.subLookup()
	var result []NodeSummary
	if err := s.rangeNodeCandidates(filters, func(h node.Hash, entry *node.NodeEntry) {
		if !s.nodeEntryMatchesFilters(entry, filters, subLookup) {
			return
		}
		result = append(result, s.nodeEntryToSummary(h, entry))
	}); err != nil {
		return nil, err
	}
	if result == nil {
		result = []NodeSummary{}
	}
	return result, nil
}

// NodeListPage is a page of node summaries plus the aggregate counts that the
// list API exposes for the whole filtered set.
type NodeListPage struct {
	Items                  []NodeSummary
	Total                  int
	UniqueEgressIPs        int
	UniqueHealthyEgressIPs int
}

// ListNodePage applies filtering, sorting and pagination without materializing
// the full node list. Only the requested page is converted to NodeSummary, so
// a 100k-node pool no longer costs a full summary build, sort and JSON
// serialization for every UI refresh. Aggregate counts still scan the whole
// filtered set, but only read atomic fields.
func (s *ControlPlaneService) ListNodePage(
	filters NodeFilters,
	sortBy, sortOrder string,
	offset, limit int,
) (NodeListPage, error) {
	subLookup := s.subLookup()
	entries := make([]nodeListSortEntry, 0, 256)
	allEgress := make(map[string]struct{})
	healthyEgress := make(map[string]struct{})

	rangeErr := s.rangeNodeCandidates(filters, func(h node.Hash, entry *node.NodeEntry) {
		if !s.nodeEntryMatchesFilters(entry, filters, subLookup) {
			return
		}
		if ip := entry.GetEgressIP(); ip.IsValid() {
			key := ip.String()
			allEgress[key] = struct{}{}
			enabled := true
			if s.Pool != nil {
				enabled = !s.Pool.IsNodeDisabled(h)
			}
			if enabled && entry.HasOutbound() && !entry.IsCircuitOpen() {
				healthyEgress[key] = struct{}{}
			}
		}
		entries = append(entries, s.nodeListSortEntryFor(h, entry, sortBy))
	})
	if rangeErr != nil {
		return NodeListPage{}, rangeErr
	}

	page := NodeListPage{
		Total:                  len(entries),
		UniqueEgressIPs:        len(allEgress),
		UniqueHealthyEgressIPs: len(healthyEgress),
		Items:                  []NodeSummary{},
	}

	slices.SortStableFunc(entries, func(a, b nodeListSortEntry) int {
		order := compareNodeListSortEntries(sortBy, a, b)
		if sortOrder == "desc" {
			return -order
		}
		return order
	})

	if offset >= len(entries) || limit <= 0 {
		return page, nil
	}
	end := offset + limit
	if end > len(entries) {
		end = len(entries)
	}
	page.Items = make([]NodeSummary, 0, end-offset)
	for _, e := range entries[offset:end] {
		page.Items = append(page.Items, s.nodeEntryToSummary(e.hash, e.entry))
	}
	return page, nil
}

// nodeListSortEntry keeps only the fields needed to sort a node, so the full
// filtered set can be ordered without building full NodeSummary values.
type nodeListSortEntry struct {
	hash         node.Hash
	hashHex      string
	entry        *node.NodeEntry
	tagKey       string
	createdAt    time.Time
	failureCount int
	region       string
}

func (s *ControlPlaneService) nodeListSortEntryFor(h node.Hash, entry *node.NodeEntry, sortBy string) nodeListSortEntry {
	e := nodeListSortEntry{hash: h, hashHex: h.Hex(), entry: entry}
	switch sortBy {
	case "created_at":
		e.createdAt = entry.CreatedAt
	case "failure_count":
		e.failureCount = int(entry.FailureCount.Load())
	case "region":
		if ip := entry.GetEgressIP(); ip.IsValid() {
			e.region = entry.GetRegion(nil)
			if s.GeoIP != nil {
				e.region = entry.GetRegion(s.GeoIP.Lookup)
			}
		}
	default: // tag
		if s.Pool != nil {
			e.tagKey = s.Pool.ResolveNodeDisplayTag(h)
		}
	}
	return e
}

func compareNodeListSortEntries(sortBy string, a, b nodeListSortEntry) int {
	var order int
	switch sortBy {
	case "created_at":
		order = a.createdAt.Compare(b.createdAt)
	case "failure_count":
		order = cmp.Compare(a.failureCount, b.failureCount)
	case "region":
		order = strings.Compare(a.region, b.region)
	default:
		order = strings.Compare(a.tagKey, b.tagKey)
	}
	if order != 0 {
		return order
	}
	return strings.Compare(a.hashHex, b.hashHex)
}

func (s *ControlPlaneService) subLookup() node.SubLookupFunc {
	if s == nil || s.Pool == nil {
		return nil
	}
	return s.Pool.MakeSubLookup()
}

// rangeNodeCandidates iterates the candidate set implied by the filters:
// a platform view, a subscription view, their intersection, or the whole pool.
func (s *ControlPlaneService) rangeNodeCandidates(
	filters NodeFilters,
	fn func(node.Hash, *node.NodeEntry),
) error {
	// If platform_id filter, get the platform view.
	var platformView map[node.Hash]struct{}
	if filters.PlatformID != nil {
		plat, ok := s.Pool.GetPlatform(*filters.PlatformID)
		if !ok {
			return notFound("platform not found")
		}
		platformView = make(map[node.Hash]struct{}, plat.View().Size())
		plat.View().Range(func(h node.Hash) bool {
			platformView[h] = struct{}{}
			return true
		})
	}

	var subNodes map[node.Hash]struct{}
	if filters.SubscriptionID != nil {
		sub := s.SubMgr.Lookup(*filters.SubscriptionID)
		if sub == nil {
			return notFound("subscription not found")
		}
		subNodes = make(map[node.Hash]struct{})
		sub.ManagedNodes().RangeNodes(func(h node.Hash, managed subscription.ManagedNode) bool {
			if managed.Evicted {
				return true
			}
			subNodes[h] = struct{}{}
			return true
		})
	}

	visitHash := func(h node.Hash) {
		entry, ok := s.Pool.GetEntry(h)
		if !ok {
			return
		}
		fn(h, entry)
	}

	switch {
	case platformView != nil && subNodes != nil:
		// Iterate the smaller candidate set, then intersect by membership.
		if len(platformView) <= len(subNodes) {
			for h := range platformView {
				if _, ok := subNodes[h]; !ok {
					continue
				}
				visitHash(h)
			}
		} else {
			for h := range subNodes {
				if _, ok := platformView[h]; !ok {
					continue
				}
				visitHash(h)
			}
		}
	case platformView != nil:
		for h := range platformView {
			visitHash(h)
		}
	case subNodes != nil:
		for h := range subNodes {
			visitHash(h)
		}
	default:
		s.Pool.Range(func(h node.Hash, entry *node.NodeEntry) bool {
			fn(h, entry)
			return true
		})
	}
	return nil
}

func (s *ControlPlaneService) nodeEntryMatchesFilters(
	entry *node.NodeEntry,
	filters NodeFilters,
	subLookup node.SubLookupFunc,
) bool {
	// Enabled/disabled filter.
	if filters.Enabled != nil {
		enabled := true
		if subLookup != nil {
			enabled = entry.HasEnabledSubscription(subLookup)
		}
		if enabled != *filters.Enabled {
			return false
		}
	}

	// Node tag fuzzy search filter.
	if filters.TagKeyword != nil {
		keyword := strings.ToLower(strings.TrimSpace(*filters.TagKeyword))
		if keyword != "" {
			matched := false
			for _, subID := range entry.SubscriptionIDs() {
				sub := s.SubMgr.Lookup(subID)
				if sub == nil {
					continue
				}
				managed, ok := sub.ManagedNodes().LoadNode(entry.Hash)
				if !ok {
					continue
				}
				tags := managed.Tags
				for _, tag := range tags {
					displayTag := sub.Name() + "/" + tag
					if strings.Contains(strings.ToLower(displayTag), keyword) {
						matched = true
						break
					}
				}
				if matched {
					break
				}
			}
			if !matched {
				return false
			}
		}
	}

	// Region filter.
	if filters.Region != nil {
		region := entry.GetRegion(nil)
		if s.GeoIP != nil {
			region = entry.GetRegion(s.GeoIP.Lookup)
		}
		if region == "" || region != *filters.Region {
			return false
		}
	}
	// Circuit open filter.
	if filters.CircuitOpen != nil {
		if entry.IsCircuitOpen() != *filters.CircuitOpen {
			return false
		}
	}
	// Has outbound filter.
	if filters.HasOutbound != nil {
		if entry.HasOutbound() != *filters.HasOutbound {
			return false
		}
	}
	// Egress IP filter.
	if filters.EgressIP != nil {
		egressIP := entry.GetEgressIP()
		if !egressIP.IsValid() || egressIP.String() != *filters.EgressIP {
			return false
		}
	}
	// Probed since filter.
	if filters.ProbedSince != nil {
		lastUpdate := entry.LastLatencyProbeAttempt.Load()
		if lastUpdate < filters.ProbedSince.UnixNano() {
			return false
		}
	}
	return true
}

// GetNode returns a single node by hash.
func (s *ControlPlaneService) GetNode(hashStr string) (*NodeSummary, error) {
	h, err := node.ParseHex(hashStr)
	if err != nil {
		return nil, invalidArg("node_hash: invalid format")
	}
	entry, ok := s.Pool.GetEntry(h)
	if !ok {
		return nil, notFound("node not found")
	}
	ns := s.nodeEntryToSummary(h, entry)
	return &ns, nil
}

// ProbeEgress triggers a synchronous egress probe and returns results.
func (s *ControlPlaneService) ProbeEgress(hashStr string) (*probe.EgressProbeResult, error) {
	h, err := node.ParseHex(hashStr)
	if err != nil {
		return nil, invalidArg("node_hash: invalid format")
	}
	entry, ok := s.Pool.GetEntry(h)
	if !ok {
		return nil, notFound("node not found")
	}
	result, err := s.ProbeMgr.ProbeEgressSync(h)
	if err != nil {
		return nil, internal("egress probe failed", err)
	}
	result.Region = entry.GetRegion(nil)
	if s.GeoIP != nil {
		result.Region = entry.GetRegion(s.GeoIP.Lookup)
	}
	return result, nil
}

// ProbeLatency triggers a synchronous latency probe and returns results.
func (s *ControlPlaneService) ProbeLatency(hashStr string) (*probe.LatencyProbeResult, error) {
	h, err := node.ParseHex(hashStr)
	if err != nil {
		return nil, invalidArg("node_hash: invalid format")
	}
	if _, ok := s.Pool.GetEntry(h); !ok {
		return nil, notFound("node not found")
	}
	result, err := s.ProbeMgr.ProbeLatencySync(h)
	if err != nil {
		return nil, internal("latency probe failed", err)
	}
	return result, nil
}
