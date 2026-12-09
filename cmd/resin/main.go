package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/geoip"
	"github.com/Resinat/Resin/internal/metrics"
	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/probe"
	"github.com/Resinat/Resin/internal/proxy"
	"github.com/Resinat/Resin/internal/requestlog"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/topology"
	"github.com/Resinat/Resin/internal/verified"
)

type topologyRuntime struct {
	subManager       *topology.SubscriptionManager
	pool             *topology.GlobalNodePool
	probeMgr         *probe.ProbeManager
	scheduler        *topology.SubscriptionScheduler
	ephemeralCleaner *topology.EphemeralCleaner
	router           *routing.Router
	leaseCleaner     *routing.LeaseCleaner
	outboundMgr      *outbound.OutboundManager
	singboxBuilder   *outbound.SingboxBuilder // for Close on shutdown
	verifiedUploader *verified.Uploader
}

const (
	downloadUserAgent = "clash.meta"
	// probeMaxBodyBytes bounds probe response bodies; trace/204 responses are
	// tiny, so a node streaming more than this is treated as a failed probe.
	probeMaxBodyBytes = 256 << 10
	// mediaMaxBodyBytes bounds media landing pages/trace bodies.
	mediaMaxBodyBytes = 1 << 20
)

func main() {
	if err := run(); err != nil {
		fatalf("%v", err)
	}
}

func fatalf(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	if supportsANSIColorOnStderr() {
		fmt.Fprintf(os.Stderr, "\x1b[31mfatal:\x1b[0m %s\n", message)
	} else {
		fmt.Fprintf(os.Stderr, "fatal: %s\n", message)
	}
	os.Exit(1)
}

func supportsANSIColorOnStderr() bool {
	if os.Getenv("NO_COLOR") != "" {
		return false
	}
	term := os.Getenv("TERM")
	if term == "" || term == "dumb" {
		return false
	}
	stat, err := os.Stderr.Stat()
	if err != nil {
		return false
	}
	return (stat.Mode() & os.ModeCharDevice) != 0
}

func loadRuntimeConfig(engine *state.StateEngine) *config.RuntimeConfig {
	runtimeCfg, ver, err := engine.GetSystemConfig()
	if err != nil {
		fatalf("load system config: %v", err)
	}
	if runtimeCfg == nil {
		log.Println("No persisted runtime config found, using defaults")
		return config.NewDefaultRuntimeConfig()
	}
	// Fill defaults for fields added after this config was persisted.
	runtimeCfg.Normalize()
	log.Printf("Loaded persisted runtime config (version %d)", ver)
	return runtimeCfg
}

func newDirectDownloader(
	envCfg *config.EnvConfig,
) *netutil.DirectDownloader {
	return netutil.NewDirectDownloader(
		func() time.Duration {
			return envCfg.ResourceFetchTimeout
		},
		func() string {
			return currentDownloadUserAgent()
		},
	)
}

func currentDownloadUserAgent() string {
	return downloadUserAgent
}

func runtimeConfigSnapshot(runtimeCfg *atomic.Pointer[config.RuntimeConfig]) *config.RuntimeConfig {
	if runtimeCfg == nil {
		return config.NewDefaultRuntimeConfig()
	}
	cfg := runtimeCfg.Load()
	if cfg == nil {
		return config.NewDefaultRuntimeConfig()
	}
	return cfg
}

type requestLogRuntimeSettings struct {
	DBMaxBytes    int64
	DBRetainCount int
	QueueSize     int
	FlushBatch    int
	FlushInterval time.Duration
}

func deriveRequestLogRuntimeSettings(envCfg *config.EnvConfig) requestLogRuntimeSettings {
	return requestLogRuntimeSettings{
		DBMaxBytes:    int64(envCfg.RequestLogDBMaxMB) * 1024 * 1024,
		DBRetainCount: envCfg.RequestLogDBRetainCount,
		QueueSize:     envCfg.RequestLogQueueSize,
		FlushBatch:    envCfg.RequestLogQueueFlushBatchSize,
		FlushInterval: envCfg.RequestLogQueueFlushInterval,
	}
}

type metricsManagerSettings struct {
	LatencyBinMs                int
	LatencyOverflowMs           int
	BucketSeconds               int
	ThroughputIntervalSec       int
	ThroughputRealtimeCapacity  int
	ConnectionsIntervalSec      int
	ConnectionsRealtimeCapacity int
	LeasesIntervalSec           int
	LeasesRealtimeCapacity      int
}

func deriveMetricsManagerSettings(envCfg *config.EnvConfig) metricsManagerSettings {
	return metricsManagerSettings{
		LatencyBinMs:                envCfg.MetricLatencyBinWidthMS,
		LatencyOverflowMs:           envCfg.MetricLatencyBinOverflowMS,
		BucketSeconds:               envCfg.MetricBucketSeconds,
		ThroughputIntervalSec:       envCfg.MetricThroughputIntervalSeconds,
		ThroughputRealtimeCapacity:  realtimeCapacity(envCfg.MetricThroughputRetentionSeconds, envCfg.MetricThroughputIntervalSeconds),
		ConnectionsIntervalSec:      envCfg.MetricConnectionsIntervalSeconds,
		ConnectionsRealtimeCapacity: realtimeCapacity(envCfg.MetricConnectionsRetentionSeconds, envCfg.MetricConnectionsIntervalSeconds),
		LeasesIntervalSec:           envCfg.MetricLeasesIntervalSeconds,
		LeasesRealtimeCapacity:      realtimeCapacity(envCfg.MetricLeasesRetentionSeconds, envCfg.MetricLeasesIntervalSeconds),
	}
}

func realtimeCapacity(retentionSec, intervalSec int) int {
	if intervalSec <= 0 {
		intervalSec = 1
	}
	if retentionSec <= 0 {
		retentionSec = intervalSec
	}
	capacity := retentionSec / intervalSec
	if retentionSec%intervalSec != 0 {
		capacity++
	}
	if capacity <= 0 {
		capacity = 1
	}
	return capacity
}

func newGeoIPService(
	cacheDir string,
	updateSchedule string,
	downloader netutil.Downloader,
) *geoip.Service {
	geoSvc := geoip.NewService(geoip.ServiceConfig{
		CacheDir:       cacheDir,
		UpdateSchedule: updateSchedule,
		Downloader:     downloader,
		OpenDB:         geoip.MMDBOpen,
	})
	return geoSvc
}

func startGeoIPService(geoSvc *geoip.Service) {
	if err := geoSvc.Start(); err != nil {
		log.Printf("GeoIP service start (non-fatal): %v", err)
	}
	log.Println("GeoIP service initialized")
}

func newTopologyRuntime(
	engine *state.StateEngine,
	envCfg *config.EnvConfig,
	runtimeCfg *atomic.Pointer[config.RuntimeConfig],
	geoSvc *geoip.Service,
	asnReader geoip.ASNReader,
	downloader netutil.Downloader,
	onProbeConnLifecycle func(netutil.ConnLifecycleOp),
	onNodeRemoved func(node.Hash),
) (*topologyRuntime, error) {
	subManager := topology.NewSubscriptionManager()

	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup: subManager.Lookup,
		GeoLookup: geoSvc.Lookup,
		OnSubNodeChanged: func(subID string, hash node.Hash, added bool) {
			if added {
				engine.MarkSubscriptionNode(subID, hash.Hex())
			} else {
				engine.MarkSubscriptionNodeDelete(subID, hash.Hex())
			}
		},
		OnNodeDynamicChanged: func(hash node.Hash) {
			engine.MarkNodeDynamic(hash.Hex())
		},
		OnNodeLatencyChanged: func(hash node.Hash, domain string) {
			engine.MarkNodeLatency(hash.Hex(), domain)
		},
		MaxLatencyTableEntries: envCfg.MaxLatencyTableEntries,
		MaxConsecutiveFailures: func() int {
			return runtimeConfigSnapshot(runtimeCfg).MaxConsecutiveFailures
		},
		LatencyDecayWindow: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).LatencyDecayWindow)
		},
		LatencyAuthorities: func() []string {
			return runtimeConfigSnapshot(runtimeCfg).LatencyAuthorities
		},
	})
	log.Println("Topology: GlobalNodePool initialized")

	singboxBuilder, err := outbound.NewSingboxBuilderWithConfig(outbound.SingboxBuilderConfig{
		DNSUpstreams: envCfg.NodeDNSUpstreams,
	})
	if err != nil {
		return nil, fmt.Errorf("singbox builder: %w", err)
	}
	outboundMgr := outbound.NewOutboundManager(pool, singboxBuilder)
	relaySelector := routing.NewRelaySelector(pool,
		func() []string { return runtimeConfigSnapshot(runtimeCfg).LatencyAuthorities },
		func() time.Duration { return time.Duration(runtimeConfigSnapshot(runtimeCfg).P2CLatencyWindow) },
	)
	outboundMgr.SetRelayPicker(relaySelector.Pick)

	probeMgr := probe.NewProbeManager(probe.ProbeConfig{
		EnsureOutbound:  outboundMgr.EnsureNodeOutbound,
		ReleaseOutbound: outboundMgr.RemoveNodeOutbound, // func(*node.NodeEntry)
		// Coarse stage: short TCP connect before the full HTTP probe. No dialer
		// timeout here: the coarse stage bounds the connect with the runtime
		// coarse_dial_timeout, so the dialer must not override it with a
		// shorter fixed deadline.
		DialContext:        (&net.Dialer{}).DialContext,
		Pool:               pool,
		Concurrency:        envCfg.ProbeConcurrency,
		ProbeRatePerSecond: envCfg.ProbeRatePerSecond,
		ASNLookup: func(ip netip.Addr) node.ASNInfo {
			res := asnReader.Lookup(ip)
			return node.ASNInfo{Number: res.Number, Org: res.Org, IsHosting: res.IsHosting}
		},
		Fetcher: func(hash node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			ctx, cancel := context.WithTimeout(context.Background(), envCfg.ProbeTimeout)
			defer cancel()
			entry, ok := pool.GetEntry(hash)
			if !ok {
				return netutil.OutboundHTTPResult{}, fmt.Errorf("node not found")
			}
			outboundPtr := entry.Outbound.Load()
			if outboundPtr == nil {
				return netutil.OutboundHTTPResult{}, outbound.ErrOutboundNotReady
			}
			return netutil.HTTPGetViaOutbound(ctx, *outboundPtr, url, netutil.OutboundHTTPOptions{
				Require2xx:     true,
				ExpectedStatus: probe.ExpectedStatusForURL(url),
				MaxBodyBytes:   probeMaxBodyBytes,
				OnConnLifecycle: func(op netutil.ConnLifecycleOp) {
					if onProbeConnLifecycle != nil {
						onProbeConnLifecycle(op)
					}
				},
			})
		},
		MaxEgressTestInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).MaxEgressTestInterval)
		},
		MaxLatencyTestInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).MaxLatencyTestInterval)
		},
		MaxAuthorityLatencyTestInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).MaxAuthorityLatencyTestInterval)
		},
		HealthyProbeInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).HealthyProbeInterval)
		},
		KnownDeadProbeInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).KnownDeadProbeInterval)
		},
		EgressRetryInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).EgressRetryInterval)
		},
		EgressRetryIntervalSlow: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).EgressRetryIntervalSlow)
		},
		DeadProbeMaxInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).DeadProbeMaxInterval)
		},
		CoarseDialTimeout: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).CoarseDialTimeout)
		},
		CoarseDialTimeoutShort: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).CoarseDialTimeoutShort)
		},
		ProbeTotalBudget: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).ProbeTotalBudget)
		},
		CoarseFailOpenEvery: func() int {
			return runtimeConfigSnapshot(runtimeCfg).CoarseFailOpenEvery
		},
		LatencyTestURL: func() string {
			return runtimeConfigSnapshot(runtimeCfg).LatencyTestURL
		},
		LatencyFallbackURLs: func() []string {
			return runtimeConfigSnapshot(runtimeCfg).LatencyFallbackURLs
		},
		LatencyProbeSamples: func() int {
			return runtimeConfigSnapshot(runtimeCfg).LatencyProbeSamples
		},
		LatencyAuthorities: func() []string {
			return runtimeConfigSnapshot(runtimeCfg).LatencyAuthorities
		},
		MediaCheck: func() bool {
			return runtimeConfigSnapshot(runtimeCfg).MediaCheck
		},
		MediaPlatforms: func() []string {
			return runtimeConfigSnapshot(runtimeCfg).MediaPlatforms
		},
		MaxMediaProbeInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).MaxMediaProbeInterval)
		},
		MediaFetcher: func(hash node.Hash, url, userAgent string) (netutil.OutboundHTTPResult, error) {
			ctx, cancel := context.WithTimeout(context.Background(), envCfg.ProbeTimeout)
			defer cancel()
			entry, ok := pool.GetEntry(hash)
			if !ok {
				return netutil.OutboundHTTPResult{}, fmt.Errorf("node not found")
			}
			outboundPtr := entry.Outbound.Load()
			if outboundPtr == nil {
				return netutil.OutboundHTTPResult{}, outbound.ErrOutboundNotReady
			}
			return netutil.HTTPGetViaOutbound(ctx, *outboundPtr, url, netutil.OutboundHTTPOptions{
				MaxBodyBytes: mediaMaxBodyBytes,
				TruncateBody: true,
				UserAgent:    userAgent,
			})
		},
	})

	pool.SetOnNodeAdded(func(hash node.Hash) {
		engine.MarkNodeStatic(hash.Hex())
		// Build the outbound lazily in the probe workers instead of here:
		// a subscription import can add tens of thousands of dead nodes at
		// once, and building one outbound per node synchronously would create
		// a large CPU/memory spike. New nodes start circuit-open, so the
		// probe below is the first consumer and builds what it needs.
		// No NotifyNodeDirty here — AddNodeFromSub already notifies all platforms.
		probeMgr.TriggerImmediateEgressProbe(hash)
		// Media labels are cosmetic: let the periodic media scan schedule them
		// so a large subscription import cannot crowd out health probes.
	})
	pool.SetOnNodeModeChanged(func(hash node.Hash) {
		probeMgr.TriggerImmediateEgressProbe(hash)
		probeMgr.TriggerImmediateLatencyProbe(hash)
	})
	pool.SetOnRelayAvailable(probeMgr.TriggerChainRecovery)
	pool.SetOnRelaySuspect(probeMgr.TriggerImmediateLatencyProbe)
	pool.SetOnNodeRemoved(func(hash node.Hash, entry *node.NodeEntry) {
		markNodeRemovedDirty(engine, hash, entry)
		outboundMgr.RemoveNodeOutbound(entry)
		if entry != nil && entry.LatencyTable != nil {
			entry.LatencyTable.Close()
		}
		if onNodeRemoved != nil {
			onNodeRemoved(hash)
		}
	})
	log.Println("ProbeManager initialized")

	verifiedUploader, err := verified.NewUploader(verified.Config{
		Endpoint: envCfg.VerifiedUploadURL,
		Token:    envCfg.VerifiedUploadToken,
		Window:   envCfg.VerifiedUploadWindow,
		Timeout:  envCfg.VerifiedUploadTimeout,
	}, pool, func(entry *node.NodeEntry) (float64, bool) {
		return node.AverageEWMAForDomainsMs(entry, runtimeConfigSnapshot(runtimeCfg).LatencyAuthorities)
	})
	if err != nil {
		return nil, fmt.Errorf("verified uploader: %w", err)
	}
	if verifiedUploader.Enabled() {
		log.Printf("Verified node upload enabled: %s (window=%s)", envCfg.VerifiedUploadURL, envCfg.VerifiedUploadWindow)
	}

	scheduler := topology.NewSubscriptionScheduler(topology.SchedulerConfig{
		SubManager: subManager,
		Pool:       pool,
		Downloader: downloader,
		OnPullStarted: func(*subscription.Subscription) {
			verifiedUploader.Trigger()
		},
		OnSubReenabledNode: func(hash node.Hash) {
			// Outbound is rebuilt lazily by the probe workers (see
			// SetOnNodeAdded): re-enabling a large subscription must not build
			// every node outbound synchronously.
			probeMgr.TriggerImmediateEgressProbe(hash)
			probeMgr.TriggerImmediateLatencyProbe(hash)
		},
	})
	ephemeralCleaner := topology.NewEphemeralCleaner(
		subManager,
		pool,
	)
	ephemeralCleaner.SetOnNodeEvicted(func(subID string, hash node.Hash) {
		engine.MarkSubscriptionNode(subID, hash.Hex())
	})

	return &topologyRuntime{
		subManager:       subManager,
		pool:             pool,
		probeMgr:         probeMgr,
		scheduler:        scheduler,
		ephemeralCleaner: ephemeralCleaner,
		outboundMgr:      outboundMgr,
		singboxBuilder:   singboxBuilder,
		verifiedUploader: verifiedUploader,
	}, nil
}

func markNodeRemovedDirty(engine *state.StateEngine, hash node.Hash, entry *node.NodeEntry) {
	hashHex := hash.Hex()
	engine.MarkNodeStaticDelete(hashHex)
	engine.MarkNodeDynamicDelete(hashHex)

	if entry == nil || entry.LatencyTable == nil {
		return
	}
	entry.LatencyTable.Range(func(domain string, _ node.DomainLatencyStats) bool {
		engine.MarkNodeLatencyDelete(hashHex, domain)
		return true
	})
}

func bootstrapTopology(
	engine *state.StateEngine,
	subManager *topology.SubscriptionManager,
	pool *topology.GlobalNodePool,
	envCfg *config.EnvConfig,
) error {
	dbSubs, err := engine.ListSubscriptions()
	if err != nil {
		return fmt.Errorf("load subscriptions: %w", err)
	}
	for _, ms := range dbSubs {
		sub := subscription.NewSubscription(ms.ID, ms.Name, ms.URL, ms.Enabled, ms.Ephemeral)
		sub.SetFetchConfig(ms.URL, ms.UpdateIntervalNs)
		sub.SetSourceType(ms.SourceType)
		sub.SetContent(ms.Content)
		sub.SetIncrementalAliveNodes(ms.IncrementalAliveNodes)
		sub.SetChainConfig(ms.ChainProxy, ms.ChainRelay)
		sub.SetEphemeralNodeEvictDelayNs(ms.EphemeralNodeEvictDelayNs)
		sub.CreatedAtNs = ms.CreatedAtNs
		sub.UpdatedAtNs = ms.UpdatedAtNs
		subManager.Register(sub)
	}
	log.Printf("Loaded %d subscriptions from state.db", len(dbSubs))

	dbPlats, err := engine.ListPlatforms()
	if err != nil {
		return fmt.Errorf("load platforms: %w", err)
	}
	if err := validatePersistedPlatformNamesForV1(dbPlats); err != nil {
		return fmt.Errorf("validate platform names for V1: %w", err)
	}
	if err := ensureDefaultPlatform(engine, envCfg, dbPlats); err != nil {
		return fmt.Errorf("ensure default platform: %w", err)
	}
	dbPlats, err = engine.ListPlatforms()
	if err != nil {
		return fmt.Errorf("reload platforms: %w", err)
	}
	for _, mp := range dbPlats {
		plat, err := platform.BuildFromModel(mp)
		if err != nil {
			return err
		}
		pool.RegisterPlatform(plat)
	}
	log.Printf("Loaded %d platforms from state.db", len(dbPlats))
	return nil
}

func validatePersistedPlatformNamesForV1(platformsInDB []model.Platform) error {
	var invalidPlatformNames []string
	for _, p := range platformsInDB {
		if err := platform.ValidatePlatformName(p.Name); err != nil {
			invalidPlatformNames = append(invalidPlatformNames, fmt.Sprintf("%q", p.Name))
		}
	}

	if len(invalidPlatformNames) > 0 {
		return fmt.Errorf(
			"%d platform(s) are incompatible with V1: %s. Platform name rules: must be non-empty; must not be reserved name; must not contain any of \".:|/\\\\@?#%%~\"; must not contain spaces, tabs, newlines, or carriage returns. Use a Resin release that supports LEGACY_V0 to rename these platforms before upgrading. Migration guide: https://github.com/Resinat/Resin/blob/master/doc/v1.0.0-migration-guide.md",
			len(invalidPlatformNames),
			strings.Join(invalidPlatformNames, ", "),
		)
	}
	return nil
}

func ensureDefaultPlatform(
	engine *state.StateEngine,
	envCfg *config.EnvConfig,
	platformsInDB []model.Platform,
) error {
	hasDefaultID := false
	for _, p := range platformsInDB {
		if p.ID == platform.DefaultPlatformID {
			hasDefaultID = true
		}
	}
	if hasDefaultID {
		return nil
	}

	defaultPlatform := model.Platform{
		ID:                               platform.DefaultPlatformID,
		Name:                             platform.DefaultPlatformName,
		StickyTTLNs:                      int64(envCfg.DefaultPlatformStickyTTL),
		RegexFilters:                     append([]string(nil), envCfg.DefaultPlatformRegexFilters...),
		RegionFilters:                    append([]string(nil), envCfg.DefaultPlatformRegionFilters...),
		ReverseProxyMissAction:           envCfg.DefaultPlatformReverseProxyMissAction,
		ReverseProxyEmptyAccountBehavior: envCfg.DefaultPlatformReverseProxyEmptyAccountBehavior,
		ReverseProxyFixedAccountHeader:   envCfg.DefaultPlatformReverseProxyFixedAccountHeader,
		AllocationPolicy:                 envCfg.DefaultPlatformAllocationPolicy,
		UpdatedAtNs:                      time.Now().UnixNano(),
	}
	if err := engine.UpsertPlatform(defaultPlatform); err != nil {
		return err
	}
	log.Println("Created built-in Default platform")
	return nil
}

var defaultFallbackAccountHeaders = []string{"Authorization", "x-api-key"}

func ensureDefaultAccountHeaderRule(engine *state.StateEngine) error {
	created, err := engine.EnsureAccountHeaderRule(model.AccountHeaderRule{
		URLPrefix:   "*",
		Headers:     append([]string(nil), defaultFallbackAccountHeaders...),
		UpdatedAtNs: time.Now().UnixNano(),
	})
	if err != nil {
		return fmt.Errorf("ensure default account header fallback rule: %w", err)
	}
	if created {
		log.Printf("Created built-in account header fallback rule %q", "*")
	}
	return nil
}

func newFlushReaders(
	pool *topology.GlobalNodePool,
	subManager *topology.SubscriptionManager,
	router *routing.Router,
) state.CacheReaders {
	return state.CacheReaders{
		ReadNodeStatic: func(hash string) *model.NodeStatic {
			h, err := node.ParseHex(hash)
			if err != nil {
				return nil
			}
			entry, ok := pool.GetEntry(h)
			if !ok {
				return nil
			}
			return &model.NodeStatic{
				Hash:        hash,
				RawOptions:  append(json.RawMessage(nil), entry.RawOptions()...),
				CreatedAtNs: entry.CreatedAt.UnixNano(),
			}
		},
		ReadNodeDynamic: func(hash string) *model.NodeDynamic {
			h, err := node.ParseHex(hash)
			if err != nil {
				return nil
			}
			return pool.SnapshotNodeDynamic(h)
		},
		ReadNodeLatency: func(key model.NodeLatencyKey) *model.NodeLatency {
			h, err := node.ParseHex(key.NodeHash)
			if err != nil {
				return nil
			}
			return pool.SnapshotNodeLatency(h, key.Domain)
		},
		ReadLease: func(key model.LeaseKey) *model.Lease {
			return router.ReadLease(key)
		},
		ReadSubscriptionNode: func(key model.SubscriptionNodeKey) *model.SubscriptionNode {
			h, err := node.ParseHex(key.NodeHash)
			if err != nil {
				return nil
			}
			sub := subManager.Lookup(key.SubscriptionID)
			if sub == nil {
				return nil
			}
			managed, ok := sub.ManagedNodes().LoadNode(h)
			if !ok {
				return nil
			}
			return &model.SubscriptionNode{
				SubscriptionID: key.SubscriptionID,
				NodeHash:       key.NodeHash,
				Tags:           append([]string(nil), managed.Tags...),
				Evicted:        managed.Evicted,
			}
		},
	}
}

func buildAccountMatcher(engine *state.StateEngine) *proxy.AccountMatcherRuntime {
	rules, err := engine.ListAccountHeaderRules()
	if err != nil {
		log.Printf("Warning: load account header rules: %v", err)
		return proxy.NewAccountMatcherRuntime(proxy.BuildAccountMatcher(nil))
	}
	if len(rules) > 0 {
		log.Printf("Loaded %d account header rules", len(rules))
	}
	return proxy.NewAccountMatcherRuntime(proxy.BuildAccountMatcher(rules))
}

// --- Metrics runtime stats adapter ---

// runtimeStatsAdapter implements metrics.RuntimeStatsProvider using
// GlobalNodePool + Router.
type runtimeStatsAdapter struct {
	pool        *topology.GlobalNodePool
	router      *routing.Router
	authorities func() []string
}

func (a *runtimeStatsAdapter) TotalNodes() int { return a.pool.Size() }

func (a *runtimeStatsAdapter) HealthyNodes() int {
	count := 0
	isHealthyAndEnabled := a.pool.MakeHealthyAndEnabledEvaluator()
	a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
		if isHealthyAndEnabled(entry) {
			count++
		}
		return true
	})
	return count
}

func (a *runtimeStatsAdapter) EgressIPCount() int {
	seen := make(map[netip.Addr]struct{})
	a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
		if ip := entry.GetEgressIP(); ip.IsValid() {
			seen[ip] = struct{}{}
		}
		return true
	})
	return len(seen)
}

func (a *runtimeStatsAdapter) UniqueHealthyEgressIPCount() int {
	seen := make(map[netip.Addr]struct{})
	isHealthyAndEnabled := a.pool.MakeHealthyAndEnabledEvaluator()
	a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
		if !isHealthyAndEnabled(entry) {
			return true
		}
		if ip := entry.GetEgressIP(); ip.IsValid() {
			seen[ip] = struct{}{}
		}
		return true
	})
	return len(seen)
}

func (a *runtimeStatsAdapter) LeaseCountsByPlatform() map[string]int {
	result := make(map[string]int)
	a.pool.RangePlatforms(func(plat *platform.Platform) bool {
		count := 0
		a.router.RangeLeases(plat.ID, func(_ string, _ routing.Lease) bool {
			count++
			return true
		})
		if count > 0 {
			result[plat.ID] = count
		}
		return true
	})
	return result
}

func (a *runtimeStatsAdapter) RoutableNodeCount(platformID string) (int, bool) {
	plat, ok := a.pool.GetPlatform(platformID)
	if !ok {
		return 0, false
	}
	return plat.View().Size(), true
}

func (a *runtimeStatsAdapter) PlatformEgressIPCount(platformID string) (int, bool) {
	plat, ok := a.pool.GetPlatform(platformID)
	if !ok {
		return 0, false
	}
	seen := make(map[netip.Addr]struct{})
	plat.View().Range(func(h node.Hash) bool {
		entry, ok := a.pool.GetEntry(h)
		if ok {
			if ip := entry.GetEgressIP(); ip.IsValid() {
				seen[ip] = struct{}{}
			}
		}
		return true
	})
	return len(seen), true
}

func (a *runtimeStatsAdapter) CollectNodeEWMAs(platformID string) []float64 {
	authorities := a.authorities()
	var ewmas []float64

	if platformID == "" {
		// Global: iterate all nodes.
		a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
			if avg, ok := node.AverageEWMAForDomainsMs(entry, authorities); ok {
				ewmas = append(ewmas, avg)
			}
			return true
		})
	} else {
		// Platform-scoped: iterate only nodes routable by this platform.
		plat, ok := a.pool.GetPlatform(platformID)
		if !ok {
			return nil
		}
		plat.View().Range(func(h node.Hash) bool {
			entry, ok := a.pool.GetEntry(h)
			if ok {
				if avg, ok := node.AverageEWMAForDomainsMs(entry, authorities); ok {
					ewmas = append(ewmas, avg)
				}
			}
			return true
		})
	}
	return ewmas
}

// compositeEmitter dispatches proxy events to both requestlog and metrics.
type compositeEmitter struct {
	logSvc     *requestlog.Service
	metricsMgr *metrics.Manager
}

func (c compositeEmitter) EmitRequestFinished(ev proxy.RequestFinishedEvent) {
	c.metricsMgr.OnRequestFinished(ev)
}

func (c compositeEmitter) EmitRequestLog(ev proxy.RequestLogEntry) {
	c.logSvc.EmitRequestLog(ev)
}

// bootstrapLoadBatchSize bounds how many persisted rows are materialized at
// once during recovery. A million-row result set would otherwise be held in
// memory in addition to the node pool itself.
const bootstrapLoadBatchSize = 10000

func loadBootstrapNodeStatics(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	envCfg *config.EnvConfig,
) ([]node.Hash, error) {
	hashes := make([]node.Hash, 0, 1024)
	bootstrapNowNs := time.Now().UnixNano()
	after := ""
	total := 0
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if workers > 8 {
		workers = 8
	}
	for {
		batch, err := engine.LoadNodesStaticBatch(after, bootstrapLoadBatchSize)
		if err != nil {
			return nil, fmt.Errorf("load nodes_static: %w", err)
		}
		if len(batch) == 0 {
			break
		}
		after = batch[len(batch)-1].Hash

		// Build entries (hash, JSON copy and gzip) in parallel; storing into the
		// pool afterwards keeps the cursor and hash order deterministic.
		entries := make([]*node.NodeEntry, len(batch))
		var (
			wg  sync.WaitGroup
			idx atomic.Int64
		)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(idx.Add(1)) - 1
					if i >= len(batch) {
						return
					}
					ns := batch[i]
					hash, err := node.ParseHex(ns.Hash)
					if err != nil {
						continue
					}
					entry := node.NewNodeEntry(hash, append(json.RawMessage(nil), ns.RawOptions...),
						time.Unix(0, ns.CreatedAtNs), envCfg.MaxLatencyTableEntries)
					// Bootstrap default: treat nodes as circuit-open unless a
					// persisted nodes_dynamic row later overrides this state.
					entry.CircuitOpenSince.Store(bootstrapNowNs)
					entries[i] = entry
				}
			}()
		}
		wg.Wait()
		for _, entry := range entries {
			if entry == nil {
				continue
			}
			pool.LoadNodeFromBootstrap(entry)
			hashes = append(hashes, entry.Hash)
		}

		total += len(batch)
		if len(batch) < bootstrapLoadBatchSize {
			break
		}
	}
	log.Printf("Loaded %d static nodes from cache.db", total)
	return hashes, nil
}

func warmupBootstrapOutbounds(
	pool *topology.GlobalNodePool,
	hashes []node.Hash,
	outboundMgr *outbound.OutboundManager,
) {
	// Only warm up nodes that can actually serve traffic right now. The large
	// circuit-open dead-node pool is rebuilt lazily by the probe workers when
	// a node is scheduled or recovers; building one outbound for every dead
	// node at startup is the main restart memory spike.
	pending := make([]node.Hash, 0, len(hashes))
	for _, h := range hashes {
		entry, ok := pool.GetEntry(h)
		if !ok || entry.IsCircuitOpen() {
			continue
		}
		pending = append(pending, h)
	}
	if len(pending) == 0 {
		log.Printf("Parallel outbound init skipped: no routable nodes")
		return
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	hashCh := make(chan node.Hash, len(pending))
	for _, h := range pending {
		hashCh <- h
	}
	close(hashCh)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := range hashCh {
				outboundMgr.EnsureNodeOutbound(h)
			}
		}()
	}
	wg.Wait()
	log.Printf("Parallel outbound init complete (%d nodes, %d workers, %d circuit-open skipped)",
		len(pending), workers, len(hashes)-len(pending))
}

func restoreBootstrapSubscriptionBindings(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	subManager *topology.SubscriptionManager,
) error {
	managedBySub := make(map[string]*subscription.ManagedNodes)
	subExists := make(map[string]bool)
	afterSub, afterHash := "", ""
	total := 0
	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	if workers > 8 {
		workers = 8
	}
	for {
		batch, err := engine.LoadSubscriptionNodesBatch(afterSub, afterHash, bootstrapLoadBatchSize)
		if err != nil {
			return fmt.Errorf("load subscription_nodes: %w", err)
		}
		if len(batch) == 0 {
			break
		}
		last := batch[len(batch)-1]
		afterSub, afterHash = last.SubscriptionID, last.NodeHash

		var (
			wg      sync.WaitGroup
			idx     atomic.Int64
			batchOK atomic.Int64
			mu      sync.Mutex
		)
		// getManaged/subOK are shared across workers; the maps are tiny (a few
		// subscriptions), so a mutex is cheaper than lock-free bookkeeping.
		getManaged := func(subID string) *subscription.ManagedNodes {
			mu.Lock()
			defer mu.Unlock()
			managed := managedBySub[subID]
			if managed == nil {
				managed = subscription.NewManagedNodes()
				managedBySub[subID] = managed
			}
			return managed
		}
		subOK := func(subID string) bool {
			mu.Lock()
			defer mu.Unlock()
			exists, seen := subExists[subID]
			if !seen {
				_, exists = subManager.Get(subID)
				subExists[subID] = exists
			}
			return exists
		}
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(idx.Add(1)) - 1
					if i >= len(batch) {
						return
					}
					sn := batch[i]
					if !subOK(sn.SubscriptionID) {
						continue
					}
					managed := getManaged(sn.SubscriptionID)
					hash, err := node.ParseHex(sn.NodeHash)
					if err != nil {
						continue
					}
					managed.StoreNode(hash, subscription.ManagedNode{
						Tags:    append([]string(nil), sn.Tags...),
						Evicted: sn.Evicted,
					})
					// Restore runtime hold references only for non-evicted rows.
					if !sn.Evicted {
						if entry, ok := pool.GetEntry(hash); ok {
							entry.AddSubscriptionID(sn.SubscriptionID)
						}
					}
					batchOK.Add(1)
				}
			}()
		}
		wg.Wait()
		total += int(batchOK.Load())
		if len(batch) < bootstrapLoadBatchSize {
			break
		}
	}
	for subID, managed := range managedBySub {
		sub, ok := subManager.Get(subID)
		if !ok {
			continue
		}
		sub.SwapManagedNodes(managed)
	}
	log.Printf("Loaded %d subscription-node bindings from cache.db", total)
	return nil
}

func restoreBootstrapNodeDynamics(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
) error {
	after := ""
	total := 0
	for {
		batch, err := engine.LoadNodesDynamicBatch(after, bootstrapLoadBatchSize)
		if err != nil {
			return fmt.Errorf("load nodes_dynamic: %w", err)
		}
		for _, nd := range batch {
			after = nd.Hash
			hash, err := node.ParseHex(nd.Hash)
			if err != nil {
				continue
			}
			entry, ok := pool.GetEntry(hash)
			if !ok {
				continue
			}
			entry.RestoreRoutingMode(nd.ChainProxy)
			entry.FailureCount.Store(int32(nd.FailureCount))
			entry.CircuitOpenSince.Store(nd.CircuitOpenSince)
			entry.LastLatencyProbeAttempt.Store(nd.LastLatencyProbeAttemptNs)
			entry.LastAuthorityLatencyProbeAttempt.Store(nd.LastAuthorityLatencyProbeAttemptNs)
			entry.LastEgressUpdateAttempt.Store(nd.LastEgressUpdateAttemptNs)
			if nd.EgressIP != "" {
				if ip, err := netip.ParseAddr(nd.EgressIP); err == nil {
					entry.SetEgressIP(ip)
				}
			}
			entry.SetEgressRegion(nd.EgressRegion)
			entry.LastEgressUpdate.Store(nd.EgressUpdatedAtNs)
			// Restore the probe-resolved ASN classification; without this the
			// hosting filter loses all state on every restart until re-probed.
			// Recompute the hosting flag from the current list instead of trusting
			// the persisted value: built-in / RESIN_HOSTING_ASN changes must apply
			// to nodes classified before the change.
			if nd.ASN != 0 {
				entry.SetEgressASN(node.ASNInfo{
					Number:    nd.ASN,
					Org:       nd.ASNOrg,
					IsHosting: geoip.IsHostingASN(nd.ASN),
				})
			}
		}
		total += len(batch)
		if len(batch) < bootstrapLoadBatchSize {
			break
		}
	}
	log.Printf("Loaded %d node dynamic states from cache.db", total)
	return nil
}

func restoreBootstrapNodeLatencies(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	maxRegularEntries int,
	latencyAuthorities []string,
) error {
	latencies, err := engine.LoadAllNodeLatency()
	if err != nil {
		return fmt.Errorf("load node_latency: %w", err)
	}

	if maxRegularEntries <= 0 {
		maxRegularEntries = 1
	}
	authoritySet := make(map[string]struct{}, len(latencyAuthorities))
	for _, authority := range latencyAuthorities {
		authority = strings.ToLower(strings.TrimSpace(authority))
		if authority == "" {
			continue
		}
		authoritySet[authority] = struct{}{}
	}
	isAuthority := func(domain string) bool {
		_, ok := authoritySet[strings.ToLower(strings.TrimSpace(domain))]
		return ok
	}

	byNode := make(map[string][]model.NodeLatency)
	for _, nl := range latencies {
		byNode[nl.NodeHash] = append(byNode[nl.NodeHash], nl)
	}

	loadedCount := 0
	trimmedCount := 0
	for nodeHash, rows := range byNode {
		hash, err := node.ParseHex(nodeHash)
		if err != nil {
			continue
		}
		entry, ok := pool.GetEntry(hash)
		if !ok || entry.LatencyTable == nil {
			continue
		}

		authorities := make([]model.NodeLatency, 0, len(rows))
		regular := make([]model.NodeLatency, 0, len(rows))
		for _, row := range rows {
			if row.ChainProxy != (entry.RoutingRole() == node.RoleChain) {
				engine.MarkNodeLatencyDelete(row.NodeHash, row.Domain)
				continue
			}
			if isAuthority(row.Domain) {
				authorities = append(authorities, row)
			} else {
				regular = append(regular, row)
			}
		}
		sort.SliceStable(regular, func(i, j int) bool {
			if regular[i].LastUpdatedNs == regular[j].LastUpdatedNs {
				return regular[i].Domain < regular[j].Domain
			}
			return regular[i].LastUpdatedNs > regular[j].LastUpdatedNs
		})
		if len(regular) > maxRegularEntries {
			for _, dropped := range regular[maxRegularEntries:] {
				engine.MarkNodeLatencyDelete(dropped.NodeHash, dropped.Domain)
				trimmedCount++
			}
			regular = regular[:maxRegularEntries]
		}

		for _, row := range authorities {
			entry.LatencyTable.LoadEntryClassified(row.Domain, node.DomainLatencyStats{
				Ewma:        time.Duration(row.EwmaNs),
				LastUpdated: time.Unix(0, row.LastUpdatedNs),
			}, true)
			loadedCount++
		}
		// regular is sorted by LastUpdated desc (newest -> oldest).
		// Load in reverse so in-memory LRU order stays oldest -> newest.
		for i := len(regular) - 1; i >= 0; i-- {
			row := regular[i]
			entry.LatencyTable.LoadEntryClassified(row.Domain, node.DomainLatencyStats{
				Ewma:        time.Duration(row.EwmaNs),
				LastUpdated: time.Unix(0, row.LastUpdatedNs),
			}, false)
			loadedCount++
		}
	}
	log.Printf("Loaded %d latency entries from cache.db (trimmed=%d)", loadedCount, trimmedCount)
	return nil
}

// bootstrapNodes loads cached node data from persistence for bootstrap recovery.
// Steps: static nodes → subscription bindings → dynamic state → latency tables.
func bootstrapNodes(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	subManager *topology.SubscriptionManager,
	outboundMgr *outbound.OutboundManager,
	envCfg *config.EnvConfig,
	latencyAuthorities []string,
) error {
	hashes, err := loadBootstrapNodeStatics(engine, pool, envCfg)
	if err != nil {
		return err
	}

	if err := restoreBootstrapSubscriptionBindings(engine, pool, subManager); err != nil {
		return err
	}
	if err := restoreBootstrapNodeDynamics(engine, pool); err != nil {
		return err
	}
	if err := restoreBootstrapNodeLatencies(
		engine,
		pool,
		envCfg.MaxLatencyTableEntries,
		latencyAuthorities,
	); err != nil {
		return err
	}
	for _, hash := range hashes {
		pool.ReconcileNodeRole(hash)
	}
	warmupBootstrapOutbounds(pool, hashes, outboundMgr)
	return nil
}
