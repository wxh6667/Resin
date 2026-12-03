package probe

import (
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/media"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/scanloop"
	"github.com/Resinat/Resin/internal/topology"
	"github.com/puzpuzpuz/xsync/v4"
)

// Fetcher returns the response, latency and observed connection identity.
// This is injectable for testing.
type Fetcher func(hash node.Hash, url string) (netutil.OutboundHTTPResult, error)

// ProbeConfig configures the ProbeManager.
// Field names align 1:1 with RuntimeConfig to prevent mis-wiring.
type ProbeConfig struct {
	// EnsureOutbound runs in the bounded probe workers, outside subscription locks.
	EnsureOutbound func(node.Hash)
	// ReleaseOutbound drops a node's outbound instance. Called after a failed
	// probe on an already circuit-open node so a large dead-node pool does not
	// pin one full outbound instance per dead node. The next scheduled probe
	// rebuilds it via EnsureOutbound. Nil disables the release.
	ReleaseOutbound func(*node.NodeEntry)
	Pool            *topology.GlobalNodePool
	Concurrency     int // number of async probe workers
	// QueueCapacity is the per-priority async queue capacity.
	// If <= 0, defaults to max(1024, Concurrency*4).
	QueueCapacity int

	// Fetcher executes HTTP via node hash. Injectable for testing.
	Fetcher Fetcher

	// Interval thresholds — closures for hot-reload from RuntimeConfig.
	MaxEgressTestInterval           func() time.Duration
	MaxLatencyTestInterval          func() time.Duration
	MaxAuthorityLatencyTestInterval func() time.Duration

	LatencyTestURL func() string
	// LatencyFallbackURLs are tried in order after LatencyTestURL.
	LatencyFallbackURLs func() []string
	// LatencyProbeSamples is the number of samples per latency probe; the
	// median is recorded. Nil or <=0 means one sample.
	LatencyProbeSamples func() int
	LatencyAuthorities  func() []string

	// Media unlock labels.
	MediaCheck            func() bool
	MediaPlatforms        func() []string
	MaxMediaProbeInterval func() time.Duration
	MediaFetcher          func(hash node.Hash, url, userAgent string) (netutil.OutboundHTTPResult, error)

	// OnProbeEvent is called after each probe attempt completes (egress or latency).
	// The kind parameter is "egress" or "latency".
	OnProbeEvent func(kind string)

	// ChooseNormalWhenBoth chooses whether to pop normal-priority queue when
	// both high and normal queues are non-empty.
	// Nil defaults to 10% chance.
	ChooseNormalWhenBoth func() bool

	// ChooseLowWhenBusy chooses whether to pop the low-priority queue while
	// normal/high work is pending. Nil defaults to a 5% chance, so cosmetic
	// work (media labels) makes progress without starving health probes.
	ChooseLowWhenBusy func() bool

	// ASNLookup classifies a freshly probed egress IP (AS number, org and
	// hosting flag). Nil disables the feature; probes then never fill
	// Feedback.ASN.
	ASNLookup func(ip netip.Addr) node.ASNInfo
}

// ProbeManager schedules and executes active probes against nodes in the pool.
// It holds a direct reference to *topology.GlobalNodePool (no interface).
type ProbeManager struct {
	ensureOutbound  func(node.Hash)
	releaseOutbound func(*node.NodeEntry)
	pool            *topology.GlobalNodePool
	stopCh         chan struct{}
	stopOnce       sync.Once
	wg             sync.WaitGroup
	fetcher        Fetcher
	workerCount    int
	taskQueue      *probeTaskQueue
	taskStates     *xsync.Map[probeTaskKey, *probeTaskState]

	maxEgressTestInterval           func() time.Duration
	maxLatencyTestInterval          func() time.Duration
	maxAuthorityLatencyTestInterval func() time.Duration
	latencyTestURL                  func() string
	latencyFallbackURLs             func() []string
	latencyProbeSamples             func() int
	latencyAuthorities              func() []string
	mediaCheck                      func() bool
	mediaPlatforms                  func() []string
	maxMediaProbeInterval           func() time.Duration
	mediaFetcher                    func(hash node.Hash, url, userAgent string) (netutil.OutboundHTTPResult, error)
	asnLookup                       func(netip.Addr) node.ASNInfo
	onProbeEvent                    func(kind string)
	authorityProbeIndex             atomic.Uint32
	egressScanTick                  atomic.Uint64
	latencyScanTick                 atomic.Uint64
	logLimiter                      probeLogLimiter
}

const (
	egressTraceURL        = "https://cloudflare.com/cdn-cgi/trace"
	egressTraceDomain     = "cloudflare.com"
	defaultLatencyTestURL = "https://www.gstatic.com/generate_204"
	defaultQueueCap       = 1024

	// After an observed egress-IP change, probe more frequently for a short
	// window so churny free nodes do not keep a stale IP until the next
	// long-interval probe.
	egressChurnWindow     = 2 * time.Hour
	egressFastIntervalMax = time.Hour
	egressFastIntervalMin = 5 * time.Minute

	// healthyLatencyProbeInterval keeps currently routable nodes fresh enough
	// for the 30-second routing tier. Circuit-open nodes keep the configured
	// MaxLatencyTestInterval: the live pool is small, while re-probing tens of
	// thousands of dead nodes every 30 seconds would be pure load.
	healthyLatencyProbeInterval = 30 * time.Second

	// maxDeadProbeInterval caps the stretched interval for circuit-open nodes
	// so every dead node still gets a periodic recovery attempt.
	maxDeadProbeInterval = 7 * 24 * time.Hour

	// probeScanShardCount splits the circuit-open pool across scan ticks so a
	// million-node dead pool is evaluated a slice at a time instead of every
	// tick. Healthy nodes are still scanned every tick to keep the 30-second
	// routing tier fresh.
	probeScanShardCount = 8
)

// deadScanShard maps a node hash to a scan shard. Circuit-open nodes are only
// examined when their shard matches the current tick; their probe intervals
// are at least an hour, so an 8-tick (≈2 minute) granularity is immaterial.
func deadScanShard(h node.Hash) uint64 {
	return uint64(h[0])
}

// defaultAuthorityProbeURLs maps the built-in authority domains to a target
// that reliably returns 2xx. Custom authorities fall back to their root URL.
var defaultAuthorityProbeURLs = map[string]string{
	"gstatic.com":    "https://www.gstatic.com/generate_204",
	"google.com":     "https://www.google.com/generate_204",
	"cloudflare.com": "https://www.cloudflare.com/cdn-cgi/trace",
	"github.com":     "https://github.com/robots.txt",
}

type probePriority uint8

const (
	probePriorityNormal probePriority = iota
	probePriorityHigh
	probePriorityLow
)

type probeTaskKind uint8

const (
	probeTaskKindEgress probeTaskKind = iota
	probeTaskKindLatency
	probeTaskKindAuthority
	probeTaskKindMedia
)

type probeTaskKey struct {
	hash node.Hash
	kind probeTaskKind
}

type probeTask struct {
	key probeTaskKey
}

type probeTaskState struct {
	flags atomic.Uint32
}

const (
	taskFlagQueued uint32 = 1 << iota
	taskFlagRunning
	taskFlagDirty
	taskFlagDirtyHigh
	taskFlagQueuedHigh
)

type probeTaskBuffer struct {
	items []probeTask
	head  int
}

func (b *probeTaskBuffer) len() int {
	return len(b.items) - b.head
}

func (b *probeTaskBuffer) push(task probeTask) {
	b.items = append(b.items, task)
}

func (b *probeTaskBuffer) pop() probeTask {
	task := b.items[b.head]
	b.head++
	if b.head >= len(b.items) {
		b.items = nil
		b.head = 0
		return task
	}
	if b.head > 64 && b.head*2 >= len(b.items) {
		b.items = append([]probeTask(nil), b.items[b.head:]...)
		b.head = 0
	}
	return task
}

func (b *probeTaskBuffer) clear() {
	b.items = nil
	b.head = 0
}

type probeTaskQueue struct {
	mu                   sync.Mutex
	notEmpty             *sync.Cond
	high                 probeTaskBuffer
	normal               probeTaskBuffer
	low                  probeTaskBuffer
	highCap              int
	normalCap            int
	lowCap               int
	stopped              bool
	chooseNormalWhenBoth func() bool
	chooseLowWhenBusy    func() bool
}

func newProbeTaskQueue(highCap, normalCap, lowCap int, chooseNormalWhenBoth, chooseLowWhenBusy func() bool) *probeTaskQueue {
	if highCap <= 0 {
		highCap = defaultQueueCap
	}
	if normalCap <= 0 {
		normalCap = defaultQueueCap
	}
	if lowCap <= 0 {
		lowCap = defaultQueueCap
	}
	if chooseNormalWhenBoth == nil {
		chooseNormalWhenBoth = func() bool { return rand.IntN(10) == 0 }
	}
	if chooseLowWhenBusy == nil {
		chooseLowWhenBusy = func() bool { return rand.IntN(20) == 0 }
	}
	q := &probeTaskQueue{
		highCap:              highCap,
		normalCap:            normalCap,
		lowCap:               lowCap,
		chooseNormalWhenBoth: chooseNormalWhenBoth,
		chooseLowWhenBusy:    chooseLowWhenBusy,
	}
	q.notEmpty = sync.NewCond(&q.mu)
	return q
}

func (q *probeTaskQueue) Enqueue(task probeTask, priority probePriority) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stopped {
		return false
	}

	switch priority {
	case probePriorityHigh:
		if q.high.len() >= q.highCap {
			return false
		}
		q.high.push(task)
	case probePriorityLow:
		if q.low.len() >= q.lowCap {
			return false
		}
		q.low.push(task)
	default:
		if q.normal.len() >= q.normalCap {
			return false
		}
		q.normal.push(task)
	}

	q.notEmpty.Signal()
	return true
}

func (q *probeTaskQueue) Dequeue() (probeTask, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for {
		if q.stopped {
			return probeTask{}, false
		}

		highLen := q.high.len()
		normalLen := q.normal.len()
		lowLen := q.low.len()
		switch {
		case highLen > 0 && normalLen > 0:
			if lowLen > 0 && q.chooseLowWhenBusy() {
				return q.low.pop(), true
			}
			if q.chooseNormalWhenBoth() {
				return q.normal.pop(), true
			}
			return q.high.pop(), true
		case highLen > 0:
			if lowLen > 0 && q.chooseLowWhenBusy() {
				return q.low.pop(), true
			}
			return q.high.pop(), true
		case normalLen > 0:
			if lowLen > 0 && q.chooseLowWhenBusy() {
				return q.low.pop(), true
			}
			return q.normal.pop(), true
		case lowLen > 0:
			return q.low.pop(), true
		default:
			q.notEmpty.Wait()
		}
	}
}

func (q *probeTaskQueue) StopDropPending() {
	q.mu.Lock()
	q.stopped = true
	q.high.clear()
	q.normal.clear()
	q.low.clear()
	q.mu.Unlock()
	q.notEmpty.Broadcast()
}

type egressProbeErrorStage int

const (
	egressProbeNoError egressProbeErrorStage = iota
	egressProbeFetchError
	egressProbeParseError
)

// NewProbeManager creates a new ProbeManager.
func NewProbeManager(cfg ProbeConfig) *ProbeManager {
	conc := cfg.Concurrency
	if conc <= 0 {
		conc = 8
	}
	queueCap := cfg.QueueCapacity
	if queueCap <= 0 {
		queueCap = conc * 4
		if queueCap < defaultQueueCap {
			queueCap = defaultQueueCap
		}
	}

	return &ProbeManager{
		ensureOutbound:                  cfg.EnsureOutbound,
		releaseOutbound:                 cfg.ReleaseOutbound,
		pool:                            cfg.Pool,
		stopCh:                          make(chan struct{}),
		fetcher:                         cfg.Fetcher,
		workerCount:                     conc,
		taskQueue:                       newProbeTaskQueue(queueCap, queueCap, queueCap, cfg.ChooseNormalWhenBoth, cfg.ChooseLowWhenBusy),
		taskStates:                      xsync.NewMap[probeTaskKey, *probeTaskState](),
		maxEgressTestInterval:           cfg.MaxEgressTestInterval,
		maxLatencyTestInterval:          cfg.MaxLatencyTestInterval,
		maxAuthorityLatencyTestInterval: cfg.MaxAuthorityLatencyTestInterval,
		latencyTestURL:                  cfg.LatencyTestURL,
		latencyFallbackURLs:             cfg.LatencyFallbackURLs,
		latencyProbeSamples:             cfg.LatencyProbeSamples,
		latencyAuthorities:              cfg.LatencyAuthorities,
		mediaCheck:                      cfg.MediaCheck,
		mediaPlatforms:                  cfg.MediaPlatforms,
		maxMediaProbeInterval:           cfg.MaxMediaProbeInterval,
		mediaFetcher:                    cfg.MediaFetcher,
		onProbeEvent:                    cfg.OnProbeEvent,
		asnLookup:                       cfg.ASNLookup,
		logLimiter:                      newProbeLogLimiter(20, time.Minute),
	}
}

// SetOnProbeEvent sets the probe event callback. Must be called before Start.
func (m *ProbeManager) SetOnProbeEvent(fn func(kind string)) {
	m.onProbeEvent = fn
}

// Start launches the background probe workers.
func (m *ProbeManager) Start() {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		scanloop.Run(m.stopCh, scanloop.DefaultMinInterval, scanloop.DefaultJitterRange, m.scanEgress)
	}()

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		scanloop.Run(m.stopCh, scanloop.DefaultMinInterval, scanloop.DefaultJitterRange, m.scanLatency)
	}()

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		scanloop.Run(m.stopCh, scanloop.DefaultMinInterval, scanloop.DefaultJitterRange, m.scanMedia)
	}()

	for i := 0; i < m.workerCount; i++ {
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			m.runProbeWorker()
		}()
	}
}

// Stop signals all probe workers to stop and waits for completion.
//
// Design note:
//   - In-flight worker tasks are drained before Stop returns.
//   - Pending queued tasks are dropped on stop.
//   - We intentionally do not reject post-stop triggers via extra manager-global
//     state; expected ownership is that callers stop upstream event sources first.
func (m *ProbeManager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		m.taskQueue.StopDropPending()
	})
	m.wg.Wait()
}

// TriggerImmediateEgressProbe enqueues an async egress probe for a node.
// Caller returns immediately.
func (m *ProbeManager) TriggerImmediateEgressProbe(hash node.Hash) {
	m.enqueueProbe(hash, probeTaskKindEgress, probePriorityHigh)
}

// TriggerImmediateLatencyProbe enqueues an async latency probe for a node.
// Caller returns immediately.
func (m *ProbeManager) TriggerImmediateLatencyProbe(hash node.Hash) {
	m.enqueueProbe(hash, probeTaskKindLatency, probePriorityHigh)
}

// TriggerImmediateMediaProbe enqueues an async media-unlock probe for a node
// when media checks are enabled. Caller returns immediately.
func (m *ProbeManager) TriggerImmediateMediaProbe(hash node.Hash) {
	if !m.mediaEnabled() {
		return
	}
	m.enqueueProbe(hash, probeTaskKindMedia, probePriorityLow)
}

func (m *ProbeManager) mediaEnabled() bool {
	if m.mediaFetcher == nil {
		return false
	}
	if m.mediaCheck != nil && !m.mediaCheck() {
		return false
	}
	return len(m.currentMediaPlatforms()) > 0
}

func (m *ProbeManager) currentMediaPlatforms() []string {
	if m.mediaPlatforms == nil {
		return nil
	}
	raw := m.mediaPlatforms()
	platforms := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, platform := range raw {
		platform = strings.ToLower(strings.TrimSpace(platform))
		if platform == "" || seen[platform] {
			continue
		}
		if _, ok := media.Checkers[platform]; !ok {
			continue
		}
		seen[platform] = true
		platforms = append(platforms, platform)
	}
	return platforms
}

// TriggerChainRecovery runs only when a transport's global relay set changes
// from empty to available. Work is deduplicated by the bounded probe queue.
func (m *ProbeManager) TriggerChainRecovery() {
	m.pool.RangeNodes(func(hash node.Hash, entry *node.NodeEntry) bool {
		if entry.RoutingRole() == node.RoleChain && (entry.IsCircuitOpen() || !entry.HasOutbound()) {
			// A saturated queue must not postpone recovery until the long probe
			// interval. Keep rejected work eligible for the next periodic scan.
			if !m.enqueueProbe(hash, probeTaskKindEgress, probePriorityHigh) {
				entry.LastEgressUpdateAttempt.Store(0)
			}
			if !m.enqueueProbe(hash, probeTaskKindLatency, probePriorityHigh) {
				entry.LastLatencyProbeAttempt.Store(0)
			}
		}
		return true
	})
}

// EgressProbeResult holds the results of a synchronous egress probe.
type EgressProbeResult struct {
	EgressIP      string  `json:"egress_ip"`
	Region        string  `json:"region,omitempty"`
	LatencyEwmaMs float64 `json:"latency_ewma_ms"`
}

// ProbeEgressSync performs a blocking egress probe and returns the results.
// Used by API action endpoints that must return probe data synchronously.
func (m *ProbeManager) ProbeEgressSync(hash node.Hash) (*EgressProbeResult, error) {
	if m.fetcher == nil {
		return nil, fmt.Errorf("no probe fetcher configured")
	}
	select {
	case <-m.stopCh:
		return nil, fmt.Errorf("probe manager stopped")
	default:
	}

	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return nil, fmt.Errorf("node not found")
	}
	if m.ensureOutbound != nil {
		m.ensureOutbound(hash)
	}
	if !entry.HasOutbound() {
		return nil, fmt.Errorf("node outbound not ready")
	}

	// Record synchronous probe attempts for metrics parity with async paths.
	if m.onProbeEvent != nil {
		m.onProbeEvent("egress")
	}

	ip, stage, err := m.performEgressProbe(hash)
	if err != nil {
		if stage == egressProbeParseError {
			return nil, fmt.Errorf("parse egress IP: %w", err)
		}
		return nil, fmt.Errorf("egress probe failed: %w", err)
	}

	// Read back EWMA for cloudflare.com from the latency table.
	var ewmaMs float64
	if entry.LatencyTable != nil {
		if stats, ok := entry.LatencyTable.GetDomainStats(egressTraceDomain); ok {
			ewmaMs = float64(stats.Ewma) / float64(time.Millisecond)
		}
	}

	return &EgressProbeResult{
		EgressIP:      ip.String(),
		LatencyEwmaMs: ewmaMs,
	}, nil
}

// LatencyProbeResult holds the results of a synchronous latency probe.
type LatencyProbeResult struct {
	LatencyEwmaMs float64 `json:"latency_ewma_ms"`
}

// ProbeLatencySync performs a blocking latency probe and returns the results.
func (m *ProbeManager) ProbeLatencySync(hash node.Hash) (*LatencyProbeResult, error) {
	if m.fetcher == nil {
		return nil, fmt.Errorf("no probe fetcher configured")
	}
	select {
	case <-m.stopCh:
		return nil, fmt.Errorf("probe manager stopped")
	default:
	}

	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return nil, fmt.Errorf("node not found")
	}
	if m.ensureOutbound != nil {
		m.ensureOutbound(hash)
	}
	if !entry.HasOutbound() {
		return nil, fmt.Errorf("node outbound not ready")
	}

	// Record synchronous probe attempts for metrics parity with async paths.
	if m.onProbeEvent != nil {
		m.onProbeEvent("latency")
	}

	domain, err := m.performLatencyProbe(hash, m.currentLatencyTestURLs())
	if err != nil {
		return nil, fmt.Errorf("latency probe failed: %w", err)
	}

	// Read back EWMA.
	var ewmaMs float64
	if entry.LatencyTable != nil {
		if stats, ok := entry.LatencyTable.GetDomainStats(domain); ok {
			ewmaMs = float64(stats.Ewma) / float64(time.Millisecond)
		}
	}

	return &LatencyProbeResult{
		LatencyEwmaMs: ewmaMs,
	}, nil
}

// scanEgress iterates all pool nodes and probes those due for egress check.
func (m *ProbeManager) scanEgress() {
	now := time.Now()
	tick := m.egressScanTick.Add(1) - 1
	baseInterval := 24 * time.Hour // default MaxEgressTestInterval
	if m.maxEgressTestInterval != nil {
		baseInterval = m.maxEgressTestInterval()
	}
	lookahead := 15 * time.Second
	subLookup := m.pool.MakeSubLookup()

	m.pool.Range(func(h node.Hash, entry *node.NodeEntry) bool {
		// Check stop signal.
		select {
		case <-m.stopCh:
			return false
		default:
		}

		if entry.IsDisabledBySubscriptions(subLookup) {
			return true // disabled node -> skip periodic probe
		}

		// Circuit-open nodes are evaluated in hash shards. Their intervals are
		// at least an hour, so waiting a few extra ticks is immaterial, while
		// this keeps the per-tick work bounded on a million-node dead pool.
		if entry.IsCircuitOpen() && deadScanShard(h)%probeScanShardCount != tick%probeScanShardCount {
			return true
		}

		if entry.Outbound.Load() == nil && m.ensureOutbound == nil {
			return true // skip nil outbound
		}

		// Check if due: lastAttempt + interval - lookahead <= now.
		interval := effectiveEgressInterval(baseInterval, entry, now)
		if entry.IsCircuitOpen() {
			interval = deadNodeBackoff(interval, entry.CircuitOpenSince.Load(), now)
		}
		lastCheck := entry.LastEgressUpdateAttempt.Load()
		if lastCheck > 0 {
			nextDue := time.Unix(0, lastCheck).Add(interval).Add(-lookahead)
			if now.Before(nextDue) {
				return true // not yet due
			}
		}

		priority := probePriorityNormal
		if !entry.GetEgressIP().IsValid() || entry.LastEgressUpdateAttempt.Load() == 0 {
			// New nodes need an egress identity before they can become
			// routable; do not let the dead-node backlog delay them.
			priority = probePriorityHigh
		}
		m.enqueueProbe(h, probeTaskKindEgress, priority)

		return true
	})
}

// effectiveEgressInterval shortens the probe interval for a while after an
// observed egress-IP change, capped at one hour and floored at five minutes.
func effectiveEgressInterval(base time.Duration, entry *node.NodeEntry, now time.Time) time.Duration {
	if !entry.EgressChangedWithin(now, egressChurnWindow) {
		return base
	}
	fast := base / 2
	if fast > egressFastIntervalMax {
		fast = egressFastIntervalMax
	}
	if fast < egressFastIntervalMin {
		fast = egressFastIntervalMin
	}
	if fast < base {
		return fast
	}
	return base
}

// deadNodeBackoff stretches the periodic probe interval of circuit-open nodes
// with the time they have stayed dead. A pool dominated by long-dead free
// nodes must not monopolize the fixed probe workers, the journal and the
// cache flush path. Immediate high-priority probes (API actions, new nodes,
// relay recovery) bypass this backoff entirely, so recovery latency for a
// node that comes back to life is unaffected.
func deadNodeBackoff(base time.Duration, openSinceNano int64, now time.Time) time.Duration {
	if openSinceNano <= 0 {
		return base
	}
	open := now.Sub(time.Unix(0, openSinceNano))
	var factor time.Duration
	switch {
	case open >= 7*24*time.Hour:
		// Effectively a blacklist: a node dead for a week gets one recovery
		// attempt per week instead of continuously consuming probe workers.
		factor = 168
	case open >= 72*time.Hour:
		factor = 24
	case open >= 24*time.Hour:
		factor = 8
	case open >= 6*time.Hour:
		factor = 4
	case open >= time.Hour:
		factor = 2
	}
	if factor <= 1 {
		return base
	}
	backoff := base * factor
	if backoff > maxDeadProbeInterval {
		backoff = maxDeadProbeInterval
	}
	if backoff < base {
		return base
	}
	return backoff
}

// maybeReleaseDeadOutbound drops the outbound of a node that was already
// circuit-open before this failed probe. Long-dead nodes would otherwise pin
// one full outbound instance each; with a 100k-scale dead free-node pool that
// is the dominant memory cost. The next scheduled probe rebuilds the outbound
// through EnsureOutbound, so recovery is unaffected and the rebuild frequency
// is bounded by the (backed-off) probe cadence.
func (m *ProbeManager) maybeReleaseDeadOutbound(entry *node.NodeEntry) {
	if m.releaseOutbound == nil || !entry.IsCircuitOpen() {
		return
	}
	if entry.Outbound.Load() == nil {
		return
	}
	m.releaseOutbound(entry)
}

// probeLogLimiter keeps the journal readable when a large dead-node pool
// fails its first scheduled probes. It allows a bounded number of detailed
// lines per window and folds the rest into one periodic summary line; state
// transitions and metrics remain recorded regardless of logging.
type probeLogLimiter struct {
	mu          sync.Mutex
	limit       int
	window      time.Duration
	windowStart time.Time
	used        int
	suppressed  int
}

func newProbeLogLimiter(limit int, window time.Duration) probeLogLimiter {
	return probeLogLimiter{limit: limit, window: window}
}

// printf logs the line unless the current window is exhausted, in which case
// the line is counted and reported by the next window's summary.
func (l *probeLogLimiter) printf(format string, args ...any) {
	if l.limit <= 0 {
		log.Printf(format, args...)
		return
	}
	l.mu.Lock()
	now := time.Now()
	if l.windowStart.IsZero() || now.Sub(l.windowStart) >= l.window {
		if l.suppressed > 0 {
			log.Printf("[probe] %d additional probe failure log lines suppressed in the last %s", l.suppressed, l.window)
			l.suppressed = 0
		}
		l.windowStart = now
		l.used = 0
	}
	if l.used >= l.limit {
		l.suppressed++
		l.mu.Unlock()
		return
	}
	l.used++
	l.mu.Unlock()
	log.Printf(format, args...)
}

// scanLatency iterates all pool nodes and probes those due for latency check.
func (m *ProbeManager) scanLatency() {
	now := time.Now()
	tick := m.latencyScanTick.Add(1) - 1
	maxLatencyInterval := 1 * time.Hour // default
	if m.maxLatencyTestInterval != nil {
		maxLatencyInterval = m.maxLatencyTestInterval()
	}
	maxAuthorityInterval := 3 * time.Hour // default
	if m.maxAuthorityLatencyTestInterval != nil {
		maxAuthorityInterval = m.maxAuthorityLatencyTestInterval()
	}
	lookahead := 15 * time.Second
	subLookup := m.pool.MakeSubLookup()
	authorities := m.currentAuthorityTargets()

	m.pool.Range(func(h node.Hash, entry *node.NodeEntry) bool {
		select {
		case <-m.stopCh:
			return false
		default:
		}

		if entry.IsDisabledBySubscriptions(subLookup) {
			return true // disabled node -> skip periodic probe
		}

		// Healthy nodes are scanned every tick; the dead pool is sharded.
		if entry.IsCircuitOpen() && deadScanShard(h)%probeScanShardCount != tick%probeScanShardCount {
			return true
		}

		if entry.Outbound.Load() == nil && m.ensureOutbound == nil {
			return true // skip nil outbound
		}

		priority := probePriorityNormal
		if !entry.IsCircuitOpen() {
			// Healthy nodes feed the 30-second routing freshness tier; they
			// must not queue behind tens of thousands of dead-node retries.
			priority = probePriorityHigh
		}
		regularInterval := maxLatencyInterval
		authorityInterval := maxAuthorityInterval
		if !entry.IsCircuitOpen() {
			if healthyLatencyProbeInterval < regularInterval {
				regularInterval = healthyLatencyProbeInterval
			}
		} else {
			// Long-dead nodes back off so they cannot starve the worker pool.
			openSince := entry.CircuitOpenSince.Load()
			regularInterval = deadNodeBackoff(regularInterval, openSince, now)
			authorityInterval = deadNodeBackoff(authorityInterval, openSince, now)
		}
		if m.isRegularLatencyProbeDue(entry, now, regularInterval, lookahead) {
			m.enqueueProbe(h, probeTaskKindLatency, priority)
		}
		if m.isAuthorityLatencyProbeDue(entry, now, authorityInterval, authorities, lookahead) {
			m.enqueueProbe(h, probeTaskKindAuthority, priority)
		}

		return true
	})
}

// scanMedia enqueues media-unlock probes for nodes whose snapshot is due.
func (m *ProbeManager) scanMedia() {
	if !m.mediaEnabled() {
		return
	}
	now := time.Now()
	interval := 12 * time.Hour // default MaxMediaProbeInterval
	if m.maxMediaProbeInterval != nil {
		interval = m.maxMediaProbeInterval()
	}
	lookahead := 15 * time.Second
	subLookup := m.pool.MakeSubLookup()

	m.pool.Range(func(h node.Hash, entry *node.NodeEntry) bool {
		select {
		case <-m.stopCh:
			return false
		default:
		}

		if entry.IsDisabledBySubscriptions(subLookup) {
			return true
		}
		// Media is cosmetic and only meaningful for routable nodes. Skip
		// circuit-open nodes so a large dead free-node pool cannot consume
		// media probe capacity; recovered nodes become eligible again.
		if entry.IsCircuitOpen() {
			return true
		}
		// Wait for the outbound created by the egress/latency probes instead
		// of driving initialization here.
		if entry.Outbound.Load() == nil {
			return true
		}
		last := entry.LastMediaProbeAttempt.Load()
		if last > 0 {
			nextDue := time.Unix(0, last).Add(interval).Add(-lookahead)
			if now.Before(nextDue) {
				return true
			}
		}
		m.enqueueProbe(h, probeTaskKindMedia, probePriorityLow)
		return true
	})
}

func (m *ProbeManager) runProbeWorker() {
	for {
		task, ok := m.taskQueue.Dequeue()
		if !ok {
			return
		}

		state, ok := m.markTaskRunning(task.key)
		if !ok {
			continue
		}

		m.executeTask(task)
		m.finishTask(task.key, state)
	}
}

func (m *ProbeManager) executeTask(task probeTask) {
	entry, ok := m.pool.GetEntry(task.key.hash)
	if !ok {
		return
	}
	if entry.IsDisabledBySubscriptions(m.pool.MakeSubLookup()) {
		return
	}
	if m.ensureOutbound != nil {
		m.ensureOutbound(task.key.hash)
	}
	if !entry.HasOutbound() {
		if task.key.kind == probeTaskKindMedia {
			// Leave the media attempt timestamp untouched so the next scan
			// retries once the outbound is ready. scanMedia skips nodes whose
			// outbound is still nil, so this cannot spin.
			return
		}
		// A failed initialization still counts as a scheduling attempt. Relay
		// availability events can retry sooner without a per-tick busy loop.
		f := node.Feedback{Egress: task.key.kind == probeTaskKindEgress}
		if !f.Egress {
			f.AuthorityOnly = task.key.kind == probeTaskKindAuthority
			f.Target = m.currentLatencyTestURL()
		}
		m.pool.ApplyFeedback(task.key.hash, entry.RoutingVersion(), f)
		return
	}

	switch task.key.kind {
	case probeTaskKindEgress:
		m.probeEgress(task.key.hash, entry)
	case probeTaskKindLatency:
		m.probeLatency(task.key.hash, entry, m.currentLatencyTestURLs())
	case probeTaskKindAuthority:
		m.probeAuthority(task.key.hash, entry)
	case probeTaskKindMedia:
		m.probeMedia(task.key.hash, entry)
	}
}

func (m *ProbeManager) enqueueProbe(hash node.Hash, kind probeTaskKind, priority probePriority) bool {
	key := probeTaskKey{hash: hash, kind: kind}
	state, _ := m.taskStates.LoadOrCompute(key, func() (*probeTaskState, bool) {
		return &probeTaskState{}, false
	})
	allowQueuedHighUpgrade := priority == probePriorityHigh

	for {
		flags := state.flags.Load()
		if flags&taskFlagRunning != 0 {
			next := flags | taskFlagDirty
			if priority == probePriorityHigh {
				next |= taskFlagDirtyHigh
			}
			if state.flags.CompareAndSwap(flags, next) {
				return false
			}
			continue
		}

		if flags&taskFlagQueued != 0 {
			// If a normal-priority task is already queued, add a high-priority token
			// so the next dequeue can observe the upgraded urgency. The stale normal
			// token will later no-op when it reaches a worker.
			if allowQueuedHighUpgrade && flags&taskFlagQueuedHigh == 0 {
				next := flags | taskFlagQueuedHigh
				if !state.flags.CompareAndSwap(flags, next) {
					continue
				}
				if m.taskQueue.Enqueue(probeTask{key: key}, probePriorityHigh) {
					return true
				}
				for {
					current := state.flags.Load()
					revert := current &^ taskFlagQueuedHigh
					if state.flags.CompareAndSwap(current, revert) {
						break
					}
				}
				allowQueuedHighUpgrade = false
				continue
			}

			next := flags | taskFlagDirty
			if priority == probePriorityHigh {
				next |= taskFlagDirtyHigh
			}
			if state.flags.CompareAndSwap(flags, next) {
				return false
			}
			continue
		}

		next := flags | taskFlagQueued
		if priority == probePriorityHigh {
			next |= taskFlagQueuedHigh
		} else {
			next &^= taskFlagQueuedHigh
		}
		if !state.flags.CompareAndSwap(flags, next) {
			continue
		}

		if m.taskQueue.Enqueue(probeTask{key: key}, priority) {
			return true
		}

		m.clearDroppedState(state)
		m.tryDeleteTaskState(key, state)
		return false
	}
}

func (m *ProbeManager) markTaskRunning(key probeTaskKey) (*probeTaskState, bool) {
	state, ok := m.taskStates.Load(key)
	if !ok {
		return nil, false
	}

	for {
		flags := state.flags.Load()
		if flags&taskFlagQueued == 0 {
			m.tryDeleteTaskState(key, state)
			return nil, false
		}
		next := (flags | taskFlagRunning) &^ (taskFlagQueued | taskFlagQueuedHigh)
		if state.flags.CompareAndSwap(flags, next) {
			return state, true
		}
	}
}

func (m *ProbeManager) finishTask(key probeTaskKey, state *probeTaskState) {
	requeue := false
	requeuePriority := probePriorityNormal

	for {
		flags := state.flags.Load()
		next := flags &^ taskFlagRunning
		requeue = false

		if flags&taskFlagDirty != 0 {
			requeue = true
			next |= taskFlagQueued
			next &^= taskFlagDirty
			if flags&taskFlagDirtyHigh != 0 {
				next |= taskFlagQueuedHigh
				next &^= taskFlagDirtyHigh
				requeuePriority = probePriorityHigh
			} else {
				next &^= taskFlagQueuedHigh
				requeuePriority = probePriorityNormal
			}
		} else {
			next &^= (taskFlagDirty | taskFlagDirtyHigh | taskFlagQueuedHigh)
		}

		if state.flags.CompareAndSwap(flags, next) {
			break
		}
	}

	if requeue {
		if !m.taskQueue.Enqueue(probeTask{key: key}, requeuePriority) {
			m.clearDroppedState(state)
		}
	}

	m.tryDeleteTaskState(key, state)
}

func (m *ProbeManager) clearDroppedState(state *probeTaskState) {
	for {
		flags := state.flags.Load()
		next := flags &^ (taskFlagQueued | taskFlagQueuedHigh | taskFlagDirty | taskFlagDirtyHigh)
		if state.flags.CompareAndSwap(flags, next) {
			return
		}
	}
}

func (m *ProbeManager) tryDeleteTaskState(key probeTaskKey, state *probeTaskState) {
	m.taskStates.Compute(key, func(current *probeTaskState, loaded bool) (*probeTaskState, xsync.ComputeOp) {
		if !loaded || current != state {
			return current, xsync.CancelOp
		}
		if current.flags.Load() != 0 {
			return current, xsync.CancelOp
		}
		return nil, xsync.DeleteOp
	})
}

// isRegularLatencyProbeDue checks the primary latency-probe schedule using
// probe-attempt timestamps (not latency-table timestamps).
func (m *ProbeManager) isRegularLatencyProbeDue(
	entry *node.NodeEntry,
	now time.Time,
	maxInterval time.Duration,
	lookahead time.Duration,
) bool {
	last := entry.LastLatencyProbeAttempt.Load()
	if last == 0 {
		return true
	}
	deadline := time.Unix(0, last).Add(maxInterval).Add(-lookahead)
	return !now.Before(deadline)
}

// isAuthorityLatencyProbeDue checks the rotating authority-probe schedule.
func (m *ProbeManager) isAuthorityLatencyProbeDue(
	entry *node.NodeEntry,
	now time.Time,
	maxInterval time.Duration,
	authorities []string,
	lookahead time.Duration,
) bool {
	if len(authorities) == 0 {
		return false
	}
	last := entry.LastAuthorityLatencyProbeAttempt.Load()
	if last == 0 {
		return true
	}
	deadline := time.Unix(0, last).Add(maxInterval).Add(-lookahead)
	return !now.Before(deadline)
}

// probeEgress performs a single egress probe against a node via Cloudflare trace.
// Writes back: RecordResult, RecordLatency (cloudflare.com), UpdateNodeEgressIP.
func (m *ProbeManager) probeEgress(hash node.Hash, entry *node.NodeEntry) {
	if m.fetcher == nil {
		return
	}

	if entry.Outbound.Load() == nil {
		return
	}

	// Always record the probe attempt (success or failure).
	if m.onProbeEvent != nil {
		m.onProbeEvent("egress")
	}

	wasOpen := entry.IsCircuitOpen()
	firstOpenFailure := wasOpen && entry.FailureCount.Load() == 0
	_, stage, err := m.performEgressProbe(hash)
	if err != nil {
		// The node was dead before this attempt and stayed dead: drop its
		// outbound so a long-dead pool does not pin one instance per node.
		m.maybeReleaseDeadOutbound(entry)
		// Circuit-open nodes are already known bad; logging every scheduled
		// retry floods the journal without adding new information. State
		// transitions and metrics still expose real failures.
		if wasOpen && !firstOpenFailure {
			return
		}
		if stage == egressProbeParseError {
			m.logLimiter.printf("[probe] parse egress IP for %s: %v", hash.Hex(), err)
			return
		}
		m.logLimiter.printf("[probe] egress probe failed for %s: %v", hash.Hex(), err)
		return
	}
	if wasOpen {
		log.Printf("[probe] node %s recovered (egress)", hash.Hex())
	}
}

// probeLatency performs a latency probe against a node using the configured
// target list. Writes back: RecordResult, RecordLatency.
func (m *ProbeManager) probeLatency(hash node.Hash, entry *node.NodeEntry, testURLs []string) {
	if m.fetcher == nil {
		return
	}

	if entry.Outbound.Load() == nil {
		return
	}

	// Always record the probe attempt (success or failure).
	if m.onProbeEvent != nil {
		m.onProbeEvent("latency")
	}

	wasOpen := entry.IsCircuitOpen()
	firstOpenFailure := wasOpen && entry.FailureCount.Load() == 0
	if _, err := m.performLatencyProbe(hash, testURLs); err != nil {
		m.maybeReleaseDeadOutbound(entry)
		if !wasOpen || firstOpenFailure {
			m.logLimiter.printf("[probe] latency probe failed for %s: %v", hash.Hex(), err)
		}
		return
	}
	if wasOpen {
		log.Printf("[probe] node %s recovered (latency)", hash.Hex())
	}
}

// probeAuthority probes one rotating authority domain. Target-specific
// failures are recorded as attempts only and never count as node failures.
func (m *ProbeManager) probeAuthority(hash node.Hash, entry *node.NodeEntry) {
	if m.fetcher == nil || entry.Outbound.Load() == nil {
		return
	}
	if m.onProbeEvent != nil {
		m.onProbeEvent("latency")
	}
	wasOpen := entry.IsCircuitOpen()
	firstOpenFailure := wasOpen && entry.FailureCount.Load() == 0
	if err := m.performAuthorityProbe(hash); err != nil {
		m.maybeReleaseDeadOutbound(entry)
		if !wasOpen || firstOpenFailure {
			m.logLimiter.printf("[probe] authority probe failed for %s: %v", hash.Hex(), err)
		}
	}
}

// performAuthorityProbe probes the next authority target in round-robin order.
func (m *ProbeManager) performAuthorityProbe(hash node.Hash) error {
	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return fmt.Errorf("node not found")
	}
	testURL := m.nextAuthorityProbeURL()
	if testURL == "" {
		return nil
	}
	version := entry.RoutingVersion()
	domain := netutil.ExtractDomain(testURL)
	result, err := m.fetcher(hash, testURL)
	message := ""
	if err != nil {
		message = err.Error()
		f := node.Feedback{
			Target:        domain,
			AuthorityOnly: true,
			LastError:     &message,
			Err:           err,
			Relay:         result.Relay,
		}
		m.pool.ApplyFeedback(hash, version, f)
		return err
	}
	success := true
	f := node.Feedback{
		Target:    domain,
		LastError: &message,
		Relay:     result.Relay,
		Result:    &success,
		Authority: true,
	}
	if result.Latency > 0 {
		f.Latency = &result.Latency
	}
	m.pool.ApplyFeedback(hash, version, f)
	return nil
}

func (m *ProbeManager) nextAuthorityProbeURL() string {
	authorities := m.currentAuthorityTargets()
	if len(authorities) == 0 {
		return ""
	}
	index := m.authorityProbeIndex.Add(1) - 1
	return authorityProbeURL(authorities[int(index)%len(authorities)])
}

// currentAuthorityTargets returns configured authority entries with blanks
// removed so scheduling never picks an empty target.
func (m *ProbeManager) currentAuthorityTargets() []string {
	if m.latencyAuthorities == nil {
		return nil
	}
	raw := m.latencyAuthorities()
	targets := make([]string, 0, len(raw))
	for _, authority := range raw {
		if strings.TrimSpace(authority) != "" {
			targets = append(targets, authority)
		}
	}
	return targets
}

// authorityProbeURL maps an authority entry to a probe target. Entries that
// already carry a scheme are used verbatim; known domains use a reliable path;
// others fall back to their root URL.
func authorityProbeURL(authority string) string {
	authority = strings.TrimSpace(authority)
	if authority == "" {
		return ""
	}
	if strings.Contains(authority, "://") {
		return authority
	}
	if strings.HasPrefix(authority, "//") {
		return "https:" + authority
	}
	if testURL, ok := defaultAuthorityProbeURLs[strings.ToLower(authority)]; ok {
		return testURL
	}
	if strings.Contains(authority, "/") {
		return "https://" + authority
	}
	return "https://" + authority + "/"
}

// probeMedia runs the configured media-unlock detectors through the node.
// It never affects node health; only the media snapshot and attempt timestamp
// are updated.
func (m *ProbeManager) probeMedia(hash node.Hash, entry *node.NodeEntry) {
	if !m.mediaEnabled() || entry.Outbound.Load() == nil {
		return
	}
	if m.onProbeEvent != nil {
		m.onProbeEvent("media")
	}
	m.performMediaProbe(hash)
}

func (m *ProbeManager) performMediaProbe(hash node.Hash) {
	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return
	}
	platforms := m.currentMediaPlatforms()
	if len(platforms) == 0 {
		return
	}
	fetcher := func(url, userAgent string) (media.Response, error) {
		res, err := m.mediaFetcher(hash, url, userAgent)
		return media.Response{StatusCode: res.StatusCode, Body: res.Body}, err
	}

	tags := make(map[string]string, len(platforms))
	checked := false
	for _, platform := range platforms {
		checker := media.Checkers[platform]
		if checker == nil {
			continue
		}
		result := checker(fetcher)
		if result.Checked {
			checked = true
		}
		if result.Tag != "" {
			tags[platform] = result.Tag
		}
	}

	now := time.Now()
	// Only publish when at least one detector got a response. A node that
	// cannot reach any platform keeps its previous snapshot.
	if checked {
		entry.SetMediaTags(tags, now)
	}
	entry.LastMediaProbeAttempt.Store(now.UnixNano())
}

func (m *ProbeManager) performEgressProbe(hash node.Hash) (netip.Addr, egressProbeErrorStage, error) {
	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return netip.Addr{}, egressProbeFetchError, fmt.Errorf("node not found")
	}
	version := entry.RoutingVersion()
	result, err := m.fetcher(hash, egressTraceURL)
	message := ""
	success := err == nil
	f := node.Feedback{Egress: true, LastError: &message, Err: err, Relay: result.Relay}
	if err != nil {
		message = err.Error()
		// A failed trace request is not, by itself, a health failure: the exit
		// may block Cloudflare while remaining reachable for other targets.
		// Relay errors still carry failure evidence for relay attribution.
		var relayErr *node.RelayError
		if errors.As(err, &relayErr) {
			f.Result = &success
		}
		m.pool.ApplyFeedback(hash, version, f)
		return netip.Addr{}, egressProbeFetchError, err
	}
	f.Result = &success
	f.Target = egressTraceDomain
	f.Latency = &result.Latency
	ip, loc, err := ParseCloudflareTrace(result.Body)
	if err == nil {
		f.IP = &ip
		f.Region = loc
		if m.asnLookup != nil {
			asn := m.asnLookup(ip)
			f.ASN = &asn
		}
	}
	m.pool.ApplyFeedback(hash, version, f)
	if err != nil {
		return netip.Addr{}, egressProbeParseError, err
	}
	return ip, egressProbeNoError, nil
}

// performLatencyProbe probes the node against testURLs in order and records one
// health conclusion. With LatencyProbeSamples > 1 it takes multiple samples and
// records the median; the probe passes when a majority of samples succeed.
// It returns the domain that produced the recorded latency.
func (m *ProbeManager) performLatencyProbe(hash node.Hash, testURLs []string) (string, error) {
	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return "", fmt.Errorf("node not found")
	}
	wasOpen := entry.IsCircuitOpen()
	failuresBefore := entry.FailureCount.Load()
	version := entry.RoutingVersion()
	if len(testURLs) == 0 {
		testURLs = []string{defaultLatencyTestURL}
	}

	samples := m.currentLatencyProbeSamples()
	selected := ""
	successes := 0
	latencies := make([]time.Duration, 0, samples)
	var lastErr error
	var lastRelay node.RelayInfo

	for i := 0; i < samples; i++ {
		// After the first success, stick to the same target so all samples
		// describe the same path/domain; fall back only when none succeeded yet.
		candidates := testURLs
		if selected != "" {
			candidates = []string{selected}
		}
		for _, testURL := range candidates {
			result, err := m.fetcher(hash, testURL)
			if err != nil {
				lastErr = err
				continue
			}
			lastRelay = result.Relay
			// A successful fetch with no TLS-handshake sample (for example a
			// plain-HTTP target) is still a healthy probe; it just contributes
			// no latency observation.
			selected = testURL
			successes++
			if result.Latency > 0 {
				latencies = append(latencies, result.Latency)
			}
			break
		}
	}

	target := selected
	if target == "" {
		target = testURLs[0]
	}
	domain := netutil.ExtractDomain(target)
	message := ""

	required := samples/2 + 1
	success := successes >= required
	f := node.Feedback{Target: domain, LastError: &message, Relay: lastRelay}
	if success {
		f.Result = &success
		if len(latencies) > 0 {
			median := medianDuration(latencies)
			f.Latency = &median
		}
	} else {
		if lastErr != nil {
			message = lastErr.Error()
			f.Err = lastErr
		}
		// A node that is already circuit-open has no useful failure count to
		// increment. Keep the attempt/error (for relay attribution and
		// observability) but skip the failure sample so the dead pool does not
		// churn failure counters and cache writes on every scheduled retry.
		countFailure := !wasOpen || failuresBefore == 0
		if countFailure && (lastErr == nil || !errors.Is(lastErr, routing.ErrNoAvailableRelay)) {
			failed := false
			f.Result = &failed
		}
	}
	m.pool.ApplyFeedback(hash, version, f)

	if success {
		return domain, nil
	}
	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("latency probe failed")
}

// medianDuration returns the median of values without mutating the input.
func medianDuration(values []time.Duration) time.Duration {
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

// currentLatencyTestURLs returns the primary target followed by configured
// fallbacks, trimmed and de-duplicated. The primary always comes first.
func (m *ProbeManager) currentLatencyTestURLs() []string {
	primary := defaultLatencyTestURL
	if m.latencyTestURL != nil {
		primary = strings.TrimSpace(m.latencyTestURL())
	}

	urls := make([]string, 0, 1)
	seen := make(map[string]struct{})
	if primary != "" {
		urls = append(urls, primary)
		seen[primary] = struct{}{}
	}
	if m.latencyFallbackURLs != nil {
		for _, raw := range m.latencyFallbackURLs() {
			fallback := strings.TrimSpace(raw)
			if fallback == "" {
				continue
			}
			if _, dup := seen[fallback]; dup {
				continue
			}
			seen[fallback] = struct{}{}
			urls = append(urls, fallback)
		}
	}
	if len(urls) == 0 {
		urls = append(urls, defaultLatencyTestURL)
	}
	return urls
}

func (m *ProbeManager) currentLatencyTestURL() string {
	return m.currentLatencyTestURLs()[0]
}

func (m *ProbeManager) currentLatencyProbeSamples() int {
	samples := 1
	if m.latencyProbeSamples != nil {
		samples = m.latencyProbeSamples()
	}
	if samples < 1 {
		samples = 1
	}
	if samples > config.MaxLatencyProbeSamples {
		samples = config.MaxLatencyProbeSamples
	}
	return samples
}
