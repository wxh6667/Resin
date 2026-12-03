package probe

import (
	"errors"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/Resinat/Resin/internal/topology"
)

// storeOutbound sets a non-nil outbound on the entry.
func storeOutbound(entry *node.NodeEntry) {
	ob := testutil.NewNoopOutbound()
	entry.Outbound.Store(&ob)
}

// TestProbeEgress_Success verifies that a successful egress probe calls
// RecordResult(true), RecordLatency("cloudflare.com"), and UpdateNodeEgressIP.
func TestProbeEgress_Success(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"egress-ok"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"egress-ok"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	traceBody := []byte("fl=123\nip=203.0.113.1\nloc=US\nts=1234567890")
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{Body: traceBody, Latency: 42 * time.Millisecond}, nil
		},
	})

	mgr.probeEgress(hash, entry)

	// Verify RecordResult(true) was applied.
	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 failures, got %d", entry.FailureCount.Load())
	}
	if entry.CircuitOpenSince.Load() != 0 {
		t.Fatal("circuit should not be open")
	}

	// Verify UpdateNodeEgressIP.
	got := entry.GetEgressIP()
	want := netip.MustParseAddr("203.0.113.1")
	if got != want {
		t.Fatalf("egress IP: got %v, want %v", got, want)
	}
	if got := entry.GetEgressRegion(); got != "us" {
		t.Fatalf("egress region: got %q, want %q", got, "us")
	}

	// Verify RecordLatency for cloudflare.com.
	if !entry.HasLatency() {
		t.Fatal("expected latency data")
	}
	stats, ok := entry.LatencyTable.GetDomainStats("cloudflare.com")
	if !ok {
		t.Fatal("expected cloudflare.com latency entry")
	}
	if stats.Ewma != 42*time.Millisecond {
		t.Fatalf("ewma: got %v, want %v", stats.Ewma, 42*time.Millisecond)
	}
}

// TestProbeEgress_TargetFailureDoesNotCount verifies that a failed trace
// request records the error but does not accumulate a health failure: the
// exit may block Cloudflare while remaining usable for other targets.
func TestProbeEgress_TargetFailureDoesNotCount(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"egress-fail"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"egress-fail"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	// New nodes start circuit-open; mark this one healthy first so the test
	// observes whether the probe reopens it.
	pool.RecordResult(hash, true)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("connection refused")
		},
	})

	mgr.probeEgress(hash, entry)

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 health failures, got %d", entry.FailureCount.Load())
	}
	if entry.IsCircuitOpen() {
		t.Fatal("circuit should stay closed for a target-only failure")
	}
	if entry.GetLastError() == "" {
		t.Fatal("expected probe error to be recorded")
	}
	if entry.LastEgressUpdateAttempt.Load() == 0 {
		t.Fatal("expected probe attempt timestamp to be recorded")
	}

	// No latency or egress IP should be recorded.
	if entry.HasLatency() {
		t.Fatal("should not have latency on failure")
	}
}

// TestProbeEgress_RepeatedTargetFailuresKeepCircuitClosed verifies that
// repeated trace failures alone never open the circuit.
func TestProbeEgress_RepeatedTargetFailuresKeepCircuitClosed(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 2 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"egress-circuit"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"egress-circuit"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	pool.RecordResult(hash, true)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("timeout")
		},
	})

	mgr.probeEgress(hash, entry)
	mgr.probeEgress(hash, entry)

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 health failures, got %d", entry.FailureCount.Load())
	}
	if entry.CircuitOpenSince.Load() != 0 {
		t.Fatal("circuit should stay closed for target-only failures")
	}
}

// TestProbeLatency_Success verifies latency probe writes RecordResult+RecordLatency.
func TestProbeLatency_Success(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-ok"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-ok"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{Body: []byte("OK"), Latency: 50 * time.Millisecond}, nil
		},
	})

	mgr.probeLatency(hash, entry, []string{"https://www.gstatic.com/generate_204"})

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 failures, got %d", entry.FailureCount.Load())
	}

	// Should have latency recorded.
	if !entry.HasLatency() {
		t.Fatal("expected latency data")
	}
}

// TestProbeLatency_Failure verifies latency probe failure calls RecordResult(false).
func TestProbeLatency_Failure(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-fail"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-fail"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("tls handshake failed")
		},
	})

	mgr.probeLatency(hash, entry, []string{"https://www.gstatic.com/generate_204"})

	if entry.FailureCount.Load() != 1 {
		t.Fatalf("expected 1 failure, got %d", entry.FailureCount.Load())
	}
}

// TestProbeEgress_ZeroLatencyIgnored verifies that a successful probe with a
// non-positive latency sample does not write latency stats.
func TestProbeEgress_ZeroLatencyIgnored(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"egress-zero-latency"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"egress-zero-latency"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	traceBody := []byte("fl=123\nip=203.0.113.1\nts=1234567890")
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{Body: traceBody, Latency: 0}, nil
		},
	})

	mgr.probeEgress(hash, entry)

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 failures, got %d", entry.FailureCount.Load())
	}
	if entry.HasLatency() {
		t.Fatal("zero latency sample should be ignored")
	}
	if got := entry.GetEgressIP(); got != netip.MustParseAddr("203.0.113.1") {
		t.Fatalf("egress IP: got %v, want 203.0.113.1", got)
	}
}

func TestProbeEgress_WithoutLoc_ClearsStoredRegion(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"egress-clear-loc"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"egress-clear-loc"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	entry.SetEgressRegion("jp")

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{Body: []byte("ip=203.0.113.1"), Latency: 10 * time.Millisecond}, nil
		},
	})

	mgr.probeEgress(hash, entry)

	if got := entry.GetEgressRegion(); got != "" {
		t.Fatalf("egress region: got %q, want empty", got)
	}
}

// TestProbeLatency_ZeroLatencyIgnored verifies that successful latency probes
// skip latency writeback when sample <= 0.
func TestProbeLatency_ZeroLatencyIgnored(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-zero"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-zero"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{Body: []byte("ok"), Latency: 0}, nil
		},
	})

	mgr.probeLatency(hash, entry, []string{"https://www.gstatic.com/generate_204"})

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 failures, got %d", entry.FailureCount.Load())
	}
	if entry.HasLatency() {
		t.Fatal("zero latency sample should be ignored")
	}
}

// TestProbeEgress_NilFetcher verifies graceful handling of nil fetcher.
func TestProbeEgress_NilFetcher(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"nil-fetcher"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"nil-fetcher"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}

	mgr := NewProbeManager(ProbeConfig{Pool: pool}) // no Fetcher
	mgr.probeEgress(hash, entry)                    // should not panic
}

// TestTriggerImmediateEgressProbe_WithFetcher is an integration test
// verifying async probe + health writeback.
func TestTriggerImmediateEgressProbe_WithFetcher(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"trigger-egress"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"trigger-egress"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var called sync.WaitGroup
	called.Add(1)
	mgr := NewProbeManager(ProbeConfig{
		Pool:        pool,
		Concurrency: 1,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			defer called.Done()
			return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.1"), Latency: 10 * time.Millisecond}, nil
		},
	})
	mgr.Start()
	defer mgr.Stop()

	mgr.TriggerImmediateEgressProbe(hash)
	called.Wait()

	// Allow goroutines to complete.
	time.Sleep(20 * time.Millisecond)

	got := entry.GetEgressIP()
	if got != netip.MustParseAddr("198.51.100.1") {
		t.Fatalf("egress IP: got %v, want 198.51.100.1", got)
	}
}

func TestTriggerImmediateLatencyProbe_WithFetcher(t *testing.T) {
	subMgr := topology.NewSubscriptionManager()
	sub := subscription.NewSubscription("sub1", "sub1", "url", true, false)
	subMgr.Register(sub)

	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup:              subMgr.Lookup,
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"trigger-latency"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"trigger-latency"}`), "sub1")
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"tag"}})

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var called sync.WaitGroup
	called.Add(1)
	mgr := NewProbeManager(ProbeConfig{
		Pool:        pool,
		Concurrency: 1,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			defer called.Done()
			return netutil.OutboundHTTPResult{Body: []byte("ok"), Latency: 25 * time.Millisecond}, nil
		},
	})
	mgr.Start()
	defer mgr.Stop()

	mgr.TriggerImmediateLatencyProbe(hash)
	called.Wait()
	time.Sleep(20 * time.Millisecond)

	if !entry.HasLatency() {
		t.Fatal("expected latency data after immediate latency probe")
	}
}

func TestScanEgress_SkipsDisabledNodes(t *testing.T) {
	subMgr := topology.NewSubscriptionManager()
	sub := subscription.NewSubscription("sub1", "sub1", "url", false, false)
	subMgr.Register(sub)

	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup:              subMgr.Lookup,
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"scan-egress-disabled"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"scan-egress-disabled"}`), "sub1")
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"tag"}})

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var calls atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			calls.Add(1)
			return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.1"), Latency: 10 * time.Millisecond}, nil
		},
	})

	mgr.scanEgress()
	time.Sleep(30 * time.Millisecond)

	if got := calls.Load(); got != 0 {
		t.Fatalf("disabled node should be skipped by scanEgress, calls=%d", got)
	}
}

func TestScanLatency_SkipsDisabledNodes(t *testing.T) {
	subMgr := topology.NewSubscriptionManager()
	sub := subscription.NewSubscription("sub1", "sub1", "url", false, false)
	subMgr.Register(sub)

	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup:              subMgr.Lookup,
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"scan-latency-disabled"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"scan-latency-disabled"}`), "sub1")
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"tag"}})

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var calls atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			calls.Add(1)
			return netutil.OutboundHTTPResult{Body: []byte("ok"), Latency: 15 * time.Millisecond}, nil
		},
	})

	mgr.scanLatency()
	time.Sleep(30 * time.Millisecond)

	if got := calls.Load(); got != 0 {
		t.Fatalf("disabled node should be skipped by scanLatency, calls=%d", got)
	}
}

func TestQueuedAsyncProbe_SkipsNodeDisabledBeforeExecution(t *testing.T) {
	subMgr := topology.NewSubscriptionManager()
	sub := subscription.NewSubscription("sub1", "sub1", "url", true, false)
	subMgr.Register(sub)

	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup:              subMgr.Lookup,
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"queued-disabled-before-execution"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"queued-disabled-before-execution"}`), "sub1")
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"tag"}})

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var calls atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool:        pool,
		Concurrency: 1,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			calls.Add(1)
			return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.1"), Latency: 10 * time.Millisecond}, nil
		},
	})
	defer mgr.Stop()

	if ok := mgr.enqueueProbe(hash, probeTaskKindEgress, probePriorityNormal); !ok {
		t.Fatal("enqueue should succeed")
	}

	sub.SetEnabled(false)
	mgr.Start()
	time.Sleep(50 * time.Millisecond)

	if got := calls.Load(); got != 0 {
		t.Fatalf("expected disabled queued node to be skipped, calls=%d", got)
	}
}

func TestProbeManager_StopWaitsImmediateProbe(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"stop-immediate"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"stop-immediate"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	mgr := NewProbeManager(ProbeConfig{
		Pool:        pool,
		Concurrency: 1,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-release
			}
			return netutil.OutboundHTTPResult{Body: []byte("ip=203.0.113.1"), Latency: 10 * time.Millisecond}, nil
		},
	})
	mgr.Start()

	mgr.TriggerImmediateEgressProbe(hash)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("immediate probe did not start")
	}

	stopDone := make(chan struct{})
	go func() {
		mgr.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		t.Fatal("Stop returned before in-flight immediate probe finished")
	case <-time.After(30 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatal("Stop did not complete after in-flight immediate probe finished")
	}

	if got := calls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 probe call, got %d", got)
	}
}

func TestProbeQueue_DequeueChoosesNormalWhenSelectorRequests(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hashHigh := node.HashFromRawOptions([]byte(`{"type":"queue-high"}`))
	hashNormal := node.HashFromRawOptions([]byte(`{"type":"queue-normal"}`))
	pool.AddNodeFromSub(hashHigh, []byte(`{"type":"queue-high"}`), "sub1")
	pool.AddNodeFromSub(hashNormal, []byte(`{"type":"queue-normal"}`), "sub1")

	entryHigh, ok := pool.GetEntry(hashHigh)
	if !ok {
		t.Fatal("high entry not found")
	}
	storeOutbound(entryHigh)
	entryNormal, ok := pool.GetEntry(hashNormal)
	if !ok {
		t.Fatal("normal entry not found")
	}
	storeOutbound(entryNormal)

	order := make(chan node.Hash, 2)
	mgr := NewProbeManager(ProbeConfig{
		Pool:        pool,
		Concurrency: 1,
		ChooseNormalWhenBoth: func() bool {
			return true
		},
		Fetcher: func(hash node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			order <- hash
			return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.20"), Latency: 10 * time.Millisecond}, nil
		},
	})
	defer mgr.Stop()

	if ok := mgr.enqueueProbe(hashHigh, probeTaskKindEgress, probePriorityHigh); !ok {
		t.Fatal("enqueue high should succeed")
	}
	if ok := mgr.enqueueProbe(hashNormal, probeTaskKindEgress, probePriorityNormal); !ok {
		t.Fatal("enqueue normal should succeed")
	}

	mgr.Start()

	select {
	case got := <-order:
		if got != hashNormal {
			t.Fatalf("first dequeued hash = %s, want normal %s", got.Hex(), hashNormal.Hex())
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first dequeued task")
	}
}

func TestProbeQueue_HighUpgradeOfQueuedNormalRunsFirstWithoutExtraRun(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hashOther := node.HashFromRawOptions([]byte(`{"type":"queue-upgrade-other"}`))
	hashTarget := node.HashFromRawOptions([]byte(`{"type":"queue-upgrade-target"}`))
	pool.AddNodeFromSub(hashOther, []byte(`{"type":"queue-upgrade-other"}`), "sub1")
	pool.AddNodeFromSub(hashTarget, []byte(`{"type":"queue-upgrade-target"}`), "sub1")

	entryOther, ok := pool.GetEntry(hashOther)
	if !ok {
		t.Fatal("other entry not found")
	}
	storeOutbound(entryOther)
	entryTarget, ok := pool.GetEntry(hashTarget)
	if !ok {
		t.Fatal("target entry not found")
	}
	storeOutbound(entryTarget)

	order := make(chan node.Hash, 3)
	mgr := NewProbeManager(ProbeConfig{
		Pool:        pool,
		Concurrency: 1,
		ChooseNormalWhenBoth: func() bool {
			return false
		},
		Fetcher: func(hash node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			order <- hash
			return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.21"), Latency: 10 * time.Millisecond}, nil
		},
	})
	defer mgr.Stop()

	if ok := mgr.enqueueProbe(hashOther, probeTaskKindEgress, probePriorityNormal); !ok {
		t.Fatal("enqueue other normal should succeed")
	}
	if ok := mgr.enqueueProbe(hashTarget, probeTaskKindEgress, probePriorityNormal); !ok {
		t.Fatal("enqueue target normal should succeed")
	}
	if ok := mgr.enqueueProbe(hashTarget, probeTaskKindEgress, probePriorityHigh); !ok {
		t.Fatal("enqueue target high upgrade should add a high-priority token")
	}

	mgr.Start()

	select {
	case got := <-order:
		if got != hashTarget {
			t.Fatalf("first executed hash = %s, want upgraded target %s", got.Hex(), hashTarget.Hex())
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for upgraded task")
	}

	select {
	case got := <-order:
		if got != hashOther {
			t.Fatalf("second executed hash = %s, want other %s", got.Hex(), hashOther.Hex())
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second executed task")
	}

	select {
	case got := <-order:
		t.Fatalf("unexpected extra probe execution for %s", got.Hex())
	case <-time.After(200 * time.Millisecond):
	}
}

func TestProbeQueue_FullDropsWithoutBlocking(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash1 := node.HashFromRawOptions([]byte(`{"type":"queue-full-1"}`))
	hash2 := node.HashFromRawOptions([]byte(`{"type":"queue-full-2"}`))
	pool.AddNodeFromSub(hash1, []byte(`{"type":"queue-full-1"}`), "sub1")
	pool.AddNodeFromSub(hash2, []byte(`{"type":"queue-full-2"}`), "sub1")

	mgr := NewProbeManager(ProbeConfig{
		Pool:          pool,
		Concurrency:   1,
		QueueCapacity: 1,
	})

	if ok := mgr.enqueueProbe(hash1, probeTaskKindEgress, probePriorityNormal); !ok {
		t.Fatal("first enqueue should succeed")
	}
	if ok := mgr.enqueueProbe(hash2, probeTaskKindEgress, probePriorityNormal); ok {
		t.Fatal("second enqueue should be dropped when queue is full")
	}
}

func TestProbeSync_BypassesAsyncWorkerLimit(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hashAsync := node.HashFromRawOptions([]byte(`{"type":"sync-bypass-async"}`))
	hashSync := node.HashFromRawOptions([]byte(`{"type":"sync-bypass-sync"}`))
	pool.AddNodeFromSub(hashAsync, []byte(`{"type":"sync-bypass-async"}`), "sub1")
	pool.AddNodeFromSub(hashSync, []byte(`{"type":"sync-bypass-sync"}`), "sub1")

	entryAsync, ok := pool.GetEntry(hashAsync)
	if !ok {
		t.Fatal("async entry not found")
	}
	storeOutbound(entryAsync)
	entrySync, ok := pool.GetEntry(hashSync)
	if !ok {
		t.Fatal("sync entry not found")
	}
	storeOutbound(entrySync)

	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	mgr := NewProbeManager(ProbeConfig{
		Pool:        pool,
		Concurrency: 1,
		Fetcher: func(hash node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			if hash == hashAsync {
				startedOnce.Do(func() { close(started) })
				<-release
				return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.31"), Latency: 20 * time.Millisecond}, nil
			}
			return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.32"), Latency: 5 * time.Millisecond}, nil
		},
	})
	mgr.Start()
	defer mgr.Stop()

	mgr.TriggerImmediateEgressProbe(hashAsync)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("async worker did not start")
	}

	done := make(chan error, 1)
	go func() {
		_, err := mgr.ProbeEgressSync(hashSync)
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ProbeEgressSync error: %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("ProbeEgressSync blocked by async worker limit")
	}

	close(release)
}

func TestProbeLatencySync_ReturnsEWMAFromNormalizedDomain(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-sync"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-sync"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{Body: []byte("ok"), Latency: 80 * time.Millisecond}, nil
		},
		LatencyTestURL: func() string {
			return "https://www.gstatic.com/generate_204"
		},
	})

	result, err := mgr.ProbeLatencySync(hash)
	if err != nil {
		t.Fatalf("ProbeLatencySync: %v", err)
	}
	if result.LatencyEwmaMs <= 0 {
		t.Fatalf("latency_ewma_ms = %f, want > 0", result.LatencyEwmaMs)
	}

	stats, ok := entry.LatencyTable.GetDomainStats("gstatic.com")
	if !ok {
		t.Fatal("expected normalized domain latency entry for gstatic.com")
	}
	if stats.Ewma != 80*time.Millisecond {
		t.Fatalf("stored EWMA = %v, want %v", stats.Ewma, 80*time.Millisecond)
	}
}

func TestProbeSync_EmitsProbeEvents(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"probe-sync-events"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"probe-sync-events"}`), "sub1")

	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var gotKinds []string
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			switch url {
			case egressTraceURL:
				return netutil.OutboundHTTPResult{Body: []byte("ip=198.51.100.10"), Latency: 20 * time.Millisecond}, nil
			default:
				return netutil.OutboundHTTPResult{Body: []byte("ok"), Latency: 30 * time.Millisecond}, nil
			}
		},
		LatencyTestURL: func() string {
			return "https://www.gstatic.com/generate_204"
		},
		OnProbeEvent: func(kind string) {
			gotKinds = append(gotKinds, kind)
		},
	})

	if _, err := mgr.ProbeEgressSync(hash); err != nil {
		t.Fatalf("ProbeEgressSync: %v", err)
	}
	if _, err := mgr.ProbeLatencySync(hash); err != nil {
		t.Fatalf("ProbeLatencySync: %v", err)
	}

	wantKinds := []string{"egress", "latency"}
	if len(gotKinds) != len(wantKinds) {
		t.Fatalf("probe event count: got %d, want %d (kinds=%v)", len(gotKinds), len(wantKinds), gotKinds)
	}
	for i := range wantKinds {
		if gotKinds[i] != wantKinds[i] {
			t.Fatalf("probe event kind[%d]: got %q, want %q", i, gotKinds[i], wantKinds[i])
		}
	}
}

func TestLatencyProbeDue_UsesAttemptTimestamps(t *testing.T) {
	mgr := NewProbeManager(ProbeConfig{})
	hash := node.HashFromRawOptions([]byte(`{"type":"due-check"}`))
	entry := node.NewNodeEntry(hash, []byte(`{"type":"due-check"}`), time.Now(), 16)
	now := time.Now()

	// Seed a very recent latency-table sample; due-check should ignore this and
	// rely on attempt timestamps.
	entry.LatencyTable.LoadEntry("example.com", node.DomainLatencyStats{
		Ewma:        20 * time.Millisecond,
		LastUpdated: now,
	})

	entry.LastLatencyProbeAttempt.Store(now.Add(-10 * time.Minute).UnixNano())
	entry.LastAuthorityLatencyProbeAttempt.Store(now.Add(-10 * time.Minute).UnixNano())
	if !mgr.isRegularLatencyProbeDue(entry, now, 5*time.Minute, 15*time.Second) {
		t.Fatal("expected regular due=true when last latency attempt is stale")
	}

	entry.LastLatencyProbeAttempt.Store(now.Add(-1 * time.Minute).UnixNano())
	entry.LastAuthorityLatencyProbeAttempt.Store(now.Add(-2 * time.Hour).UnixNano())
	if mgr.isRegularLatencyProbeDue(entry, now, 5*time.Minute, 15*time.Second) {
		t.Fatal("expected regular due=false when last latency attempt is recent")
	}
	if !mgr.isAuthorityLatencyProbeDue(entry, now, 1*time.Hour, []string{"example.com"}, 15*time.Second) {
		t.Fatal("expected authority due=true when authority attempt is stale")
	}
	if mgr.isAuthorityLatencyProbeDue(entry, now, 1*time.Hour, nil, 15*time.Second) {
		t.Fatal("expected authority due=false without configured authorities")
	}
}

// TestParseCloudflareTrace_Success verifies IP extraction from trace body.
func TestParseCloudflareTrace_Success(t *testing.T) {
	body := []byte("fl=abc\nip=1.2.3.4\nloc=US\nts=12345")
	addr, loc, err := ParseCloudflareTrace(body)
	if err != nil {
		t.Fatal(err)
	}
	if addr != netip.MustParseAddr("1.2.3.4") {
		t.Fatalf("got %v, want 1.2.3.4", addr)
	}
	if loc == nil || *loc != "us" {
		t.Fatalf("loc: got %v, want %q", loc, "us")
	}
}

func TestParseCloudflareTrace_WithoutLoc(t *testing.T) {
	body := []byte("fl=abc\nip=1.2.3.4\nts=12345")
	addr, loc, err := ParseCloudflareTrace(body)
	if err != nil {
		t.Fatal(err)
	}
	if addr != netip.MustParseAddr("1.2.3.4") {
		t.Fatalf("got %v, want 1.2.3.4", addr)
	}
	if loc != nil {
		t.Fatalf("loc: got %v, want nil", loc)
	}
}

// TestParseCloudflareTrace_NoIP verifies error when ip= field is missing.
func TestParseCloudflareTrace_NoIP(t *testing.T) {
	body := []byte("fl=abc\nts=12345")
	_, _, err := ParseCloudflareTrace(body)
	if err == nil {
		t.Fatal("expected error when ip field is missing")
	}
}

// TestProbeLatency_FallbackTargetKeepsNodeHealthy verifies that a node failing
// the primary latency target but reaching a fallback target stays healthy and
// records latency for the fallback domain.
func TestProbeLatency_FallbackTargetKeepsNodeHealthy(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-fallback"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-fallback"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	pool.RecordResult(hash, true)

	const fallback = "https://fallback.example/probe"
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, url string) (netutil.OutboundHTTPResult, error) {
			if url == fallback {
				return netutil.OutboundHTTPResult{StatusCode: 200, Latency: 80 * time.Millisecond}, nil
			}
			return netutil.OutboundHTTPResult{}, errors.New("primary target blocked")
		},
		LatencyTestURL:      func() string { return "https://www.gstatic.com/generate_204" },
		LatencyFallbackURLs: func() []string { return []string{fallback} },
	})

	mgr.probeLatency(hash, entry, mgr.currentLatencyTestURLs())

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 failures, got %d", entry.FailureCount.Load())
	}
	if entry.IsCircuitOpen() {
		t.Fatal("circuit should stay closed when a fallback target succeeded")
	}
	stats, ok := entry.LatencyTable.GetDomainStats("fallback.example")
	if !ok {
		t.Fatal("expected latency recorded for fallback domain")
	}
	if stats.Ewma != 80*time.Millisecond {
		t.Fatalf("ewma: got %v, want %v", stats.Ewma, 80*time.Millisecond)
	}
}

// TestProbeLatency_AllTargetsFailCountsOnce verifies that exhausting every
// target records a single health failure, not one per target.
func TestProbeLatency_AllTargetsFailCountsOnce(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-all-fail"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-all-fail"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var attempts atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			attempts.Add(1)
			return netutil.OutboundHTTPResult{}, errors.New("blocked")
		},
		LatencyTestURL:      func() string { return "https://primary.example/probe" },
		LatencyFallbackURLs: func() []string { return []string{"https://fallback.example/probe"} },
	})

	mgr.probeLatency(hash, entry, mgr.currentLatencyTestURLs())

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected 2 target attempts, got %d", got)
	}
	if entry.FailureCount.Load() != 1 {
		t.Fatalf("expected 1 failure for the whole probe, got %d", entry.FailureCount.Load())
	}
	if entry.HasLatency() {
		t.Fatal("should not have latency when every target failed")
	}
}

func TestProbeLatency_CircuitOpenFailureDoesNotChurnFailureCount(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"latency-open-fail"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-open-fail"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	for range 3 {
		pool.RecordResult(hash, false)
	}
	if !entry.IsCircuitOpen() {
		t.Fatal("expected circuit open before probe")
	}
	before := entry.FailureCount.Load()

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("still blocked")
		},
		LatencyTestURL: func() string { return "https://www.gstatic.com/generate_204" },
	})

	mgr.probeLatency(hash, entry, mgr.currentLatencyTestURLs())

	if !entry.IsCircuitOpen() {
		t.Fatal("circuit must stay open after a failed probe")
	}
	if got := entry.FailureCount.Load(); got != before {
		t.Fatalf("failure count churned: got %d, want %d", got, before)
	}
	if entry.LastLatencyProbeAttempt.Load() == 0 {
		t.Fatal("probe attempt timestamp should still advance")
	}
}

// TestProbeLatency_MedianSamples verifies that multiple samples record the
// median rather than the last or first observation.
func TestProbeLatency_MedianSamples(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-median"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-median"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	samples := []time.Duration{300 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond}
	var calls atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			idx := int(calls.Add(1)) - 1
			return netutil.OutboundHTTPResult{StatusCode: 204, Latency: samples[idx%len(samples)]}, nil
		},
		LatencyTestURL:      func() string { return "https://www.gstatic.com/generate_204" },
		LatencyProbeSamples: func() int { return 3 },
	})

	mgr.probeLatency(hash, entry, mgr.currentLatencyTestURLs())

	if got := calls.Load(); got != 3 {
		t.Fatalf("expected 3 samples, got %d", got)
	}
	stats, ok := entry.LatencyTable.GetDomainStats("gstatic.com")
	if !ok {
		t.Fatal("expected gstatic.com latency entry")
	}
	if stats.Ewma != 200*time.Millisecond {
		t.Fatalf("ewma: got %v, want median 200ms", stats.Ewma)
	}
}

// TestProbeLatency_MinoritySamplesFail verifies the majority rule: two failed
// samples out of three record a failure instead of a latency.
func TestProbeLatency_MinoritySamplesFail(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"latency-minority"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-minority"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	var calls atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			if calls.Add(1) == 1 {
				return netutil.OutboundHTTPResult{StatusCode: 204, Latency: 50 * time.Millisecond}, nil
			}
			return netutil.OutboundHTTPResult{}, errors.New("timeout")
		},
		LatencyTestURL:      func() string { return "https://www.gstatic.com/generate_204" },
		LatencyProbeSamples: func() int { return 3 },
	})

	mgr.probeLatency(hash, entry, mgr.currentLatencyTestURLs())

	if entry.FailureCount.Load() != 1 {
		t.Fatalf("expected 1 failure for minority success, got %d", entry.FailureCount.Load())
	}
	if entry.HasLatency() {
		t.Fatal("minority success must not record latency")
	}
}

// TestProbeEgress_RelayHandshakeFailureStillCountsLanding verifies that the
// target-failure decoupling does not suppress relay-attributed failure
// evidence for a landing node.
func TestProbeEgress_RelayHandshakeFailureStillCountsLanding(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})

	hash := node.HashFromRawOptions([]byte(`{"type":"egress-relay-fail"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"egress-relay-fail"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	pool.RecordResult(hash, true)

	relayErr := &node.RelayError{
		Hash:       node.HashFromRawOptions([]byte(`{"type":"relay"}`)),
		Version:    1,
		ServerDial: false,
		Err:        errors.New("relay handshake failed"),
	}
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, relayErr
		},
	})

	mgr.probeEgress(hash, entry)

	if entry.FailureCount.Load() != 1 {
		t.Fatalf("expected relay handshake failure to count for landing, got %d", entry.FailureCount.Load())
	}
}

func TestEffectiveEgressInterval(t *testing.T) {
	now := time.Now()
	var entry node.NodeEntry

	if got := effectiveEgressInterval(24*time.Hour, &entry, now); got != 24*time.Hour {
		t.Fatalf("stable node interval: got %v, want 24h", got)
	}

	entry.NoteEgressChange(now.Add(-time.Minute))
	if got := effectiveEgressInterval(24*time.Hour, &entry, now); got != time.Hour {
		t.Fatalf("churny node interval: got %v, want 1h", got)
	}
	if got := effectiveEgressInterval(30*time.Minute, &entry, now); got != 15*time.Minute {
		t.Fatalf("churny node half interval: got %v, want 15m", got)
	}
	if got := effectiveEgressInterval(4*time.Minute, &entry, now); got != 4*time.Minute {
		t.Fatalf("short base interval must not grow: got %v, want 4m", got)
	}

	entry.NoteEgressChange(now.Add(-3 * time.Hour))
	if got := effectiveEgressInterval(24*time.Hour, &entry, now); got != 24*time.Hour {
		t.Fatalf("expired churn window: got %v, want 24h", got)
	}
}

func TestProbeAuthority_SuccessRecordsLatency(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
		LatencyAuthorities:     func() []string { return []string{"gstatic.com"} },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"authority-ok"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"authority-ok"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{StatusCode: 204, Latency: 30 * time.Millisecond}, nil
		},
		LatencyAuthorities: func() []string { return []string{"gstatic.com"} },
	})

	mgr.probeAuthority(hash, entry)

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("expected 0 failures, got %d", entry.FailureCount.Load())
	}
	stats, ok := entry.LatencyTable.GetDomainStats("gstatic.com")
	if !ok {
		t.Fatal("expected gstatic.com latency entry")
	}
	if stats.Ewma != 30*time.Millisecond {
		t.Fatalf("ewma: got %v, want 30ms", stats.Ewma)
	}
	if entry.LastAuthorityLatencyProbeAttempt.Load() == 0 || entry.LastLatencyProbeAttempt.Load() == 0 {
		t.Fatal("successful authority probe should advance both attempt timestamps")
	}
}

func TestProbeAuthority_TargetFailureOnlyAdvancesAuthorityAttempt(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"authority-fail"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"authority-fail"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	pool.RecordResult(hash, true)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("authority target blocked")
		},
		LatencyAuthorities: func() []string { return []string{"gstatic.com"} },
	})

	mgr.probeAuthority(hash, entry)

	if entry.FailureCount.Load() != 0 {
		t.Fatalf("target-only failure must not count, got %d", entry.FailureCount.Load())
	}
	if entry.IsCircuitOpen() {
		t.Fatal("circuit should stay closed")
	}
	if entry.LastAuthorityLatencyProbeAttempt.Load() == 0 {
		t.Fatal("authority attempt timestamp should advance")
	}
	if entry.LastLatencyProbeAttempt.Load() != 0 {
		t.Fatal("authority failure must not postpone the regular latency probe")
	}
	if entry.GetLastError() == "" {
		t.Fatal("expected error to be recorded")
	}
	if entry.HasLatency() {
		t.Fatal("failed authority probe should not record latency")
	}
}

func TestAuthorityProbeURL(t *testing.T) {
	cases := map[string]string{
		"gstatic.com":            "https://www.gstatic.com/generate_204",
		"github.com":             "https://github.com/robots.txt",
		"custom.example":         "https://custom.example/",
		"https://x.example/ping": "https://x.example/ping",
		"//x.example/ping":       "https://x.example/ping",
		"custom.example/health":  "https://custom.example/health",
		"":                       "",
	}
	for authority, want := range cases {
		if got := authorityProbeURL(authority); got != want {
			t.Fatalf("authorityProbeURL(%q): got %q, want %q", authority, got, want)
		}
	}
}

func TestProbeAuthority_FullURLAdvancesAuthorityTimestamp(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"authority-url"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"authority-url"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{StatusCode: 200, Latency: 25 * time.Millisecond}, nil
		},
		LatencyAuthorities: func() []string { return []string{"https://x.example/health"} },
	})

	mgr.probeAuthority(hash, entry)

	if entry.LastAuthorityLatencyProbeAttempt.Load() == 0 {
		t.Fatal("full-URL authority success should advance the authority timestamp")
	}
	if _, ok := entry.LatencyTable.GetDomainStats("x.example"); !ok {
		t.Fatal("expected latency recorded for the full-URL authority domain")
	}
}

func TestProbeMedia_StoresTagsAndAttempt(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"media-ok"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"media-ok"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)

	mgr := NewProbeManager(ProbeConfig{
		Pool:           pool,
		MediaCheck:     func() bool { return true },
		MediaPlatforms: func() []string { return []string{"openai", "netflix"} },
		MediaFetcher: func(_ node.Hash, url, _ string) (netutil.OutboundHTTPResult, error) {
			switch {
			case strings.HasPrefix(url, "https://api.openai.com/compliance"):
				return netutil.OutboundHTTPResult{StatusCode: 200, Body: []byte(`{}`)}, nil
			case strings.HasPrefix(url, "https://chat.openai.com/cdn-cgi/trace"):
				return netutil.OutboundHTTPResult{StatusCode: 200, Body: []byte("loc=US\n")}, nil
			case strings.HasPrefix(url, "https://api.fast.com/netflix/speedtest"):
				return netutil.OutboundHTTPResult{StatusCode: 200, Body: []byte(`{"targets":[{"location":{"country":"JP"}}]}`)}, nil
			default:
				return netutil.OutboundHTTPResult{}, errors.New("unexpected url " + url)
			}
		},
	})

	mgr.probeMedia(hash, entry)

	tags := entry.GetMediaTags()
	if tags["openai"] != "GPT-US" || tags["netflix"] != "NF-JP" {
		t.Fatalf("media tags: got %#v", tags)
	}
	if entry.LastMediaProbeAttempt.Load() == 0 {
		t.Fatal("media attempt timestamp should advance")
	}
	if entry.FailureCount.Load() != 0 {
		t.Fatalf("media probe must not affect health, failures=%d", entry.FailureCount.Load())
	}
}

func TestProbeMedia_NetworkFailureKeepsPreviousTags(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"media-stale"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"media-stale"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	entry.SetMediaTags(map[string]string{"openai": "GPT-JP"}, time.Now().Add(-time.Hour))

	mgr := NewProbeManager(ProbeConfig{
		Pool:           pool,
		MediaCheck:     func() bool { return true },
		MediaPlatforms: func() []string { return []string{"openai"} },
		MediaFetcher: func(_ node.Hash, _, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("dial failed")
		},
	})

	mgr.probeMedia(hash, entry)

	if got := entry.GetMediaTags()["openai"]; got != "GPT-JP" {
		t.Fatalf("previous tags should survive all-network-failure, got %q", got)
	}
	if entry.LastMediaProbeAttempt.Load() == 0 {
		t.Fatal("media attempt timestamp should advance even on failure")
	}
}

func TestProbeTaskQueue_LowPriorityMakesProgress(t *testing.T) {
	task := func(kind probeTaskKind) probeTask {
		return probeTask{key: probeTaskKey{hash: node.Hash{}, kind: kind}}
	}

	// While higher-priority work is pending, the low queue is chosen when the
	// selector says so.
	q := newProbeTaskQueue(4, 4, 4, func() bool { return false }, func() bool { return true })
	if !q.Enqueue(task(probeTaskKindEgress), probePriorityHigh) {
		t.Fatal("enqueue high")
	}
	if !q.Enqueue(task(probeTaskKindLatency), probePriorityNormal) {
		t.Fatal("enqueue normal")
	}
	if !q.Enqueue(task(probeTaskKindMedia), probePriorityLow) {
		t.Fatal("enqueue low")
	}
	got, ok := q.Dequeue()
	if !ok || got.key.kind != probeTaskKindMedia {
		t.Fatalf("first dequeue: got %v, want low media task", got.key.kind)
	}

	// Without the selector, high/normal drain before low.
	q = newProbeTaskQueue(4, 4, 4, func() bool { return false }, func() bool { return false })
	q.Enqueue(task(probeTaskKindEgress), probePriorityHigh)
	q.Enqueue(task(probeTaskKindLatency), probePriorityNormal)
	q.Enqueue(task(probeTaskKindMedia), probePriorityLow)
	want := []probeTaskKind{probeTaskKindEgress, probeTaskKindLatency, probeTaskKindMedia}
	for i, kind := range want {
		got, ok := q.Dequeue()
		if !ok || got.key.kind != kind {
			t.Fatalf("dequeue[%d]: got %v, want %v", i, got.key.kind, kind)
		}
	}
}

// TestProbeLatency_DeadNodeFailureReleasesOutbound verifies that a failed
// probe on an already circuit-open node drops its outbound instance, so a
// large dead-node pool does not pin one outbound per dead node.
func TestProbeLatency_DeadNodeFailureReleasesOutbound(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"latency-dead-release"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-dead-release"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	for range 3 {
		pool.RecordResult(hash, false)
	}
	if !entry.IsCircuitOpen() {
		t.Fatal("expected circuit open before probe")
	}

	var released atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		ReleaseOutbound: func(e *node.NodeEntry) {
			released.Add(1)
			e.Outbound.Store(nil) // mimic RemoveNodeOutbound
		},
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("still blocked")
		},
		LatencyTestURL: func() string { return "https://www.gstatic.com/generate_204" },
	})

	mgr.probeLatency(hash, entry, mgr.currentLatencyTestURLs())

	if got := released.Load(); got != 1 {
		t.Fatalf("dead node outbound should be released once, got %d", got)
	}
	if entry.Outbound.Load() != nil {
		t.Fatal("outbound should be nil after release")
	}
}

// TestProbeLatency_HealthyFailureKeepsOutbound verifies that a failure on a
// node that is still not circuit-open keeps its outbound for the retry cycle.
func TestProbeLatency_HealthyFailureKeepsOutbound(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"latency-healthy-retain"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"latency-healthy-retain"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	entry.CircuitOpenSince.Store(0) // not circuit-open

	var released atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		ReleaseOutbound: func(*node.NodeEntry) { released.Add(1) },
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("temporary failure")
		},
		LatencyTestURL: func() string { return "https://www.gstatic.com/generate_204" },
	})

	mgr.probeLatency(hash, entry, mgr.currentLatencyTestURLs())

	if got := released.Load(); got != 0 {
		t.Fatalf("healthy node outbound must not be released, got %d releases", got)
	}
	if entry.Outbound.Load() == nil {
		t.Fatal("outbound should be retained")
	}
}

// TestProbeEgress_DeadNodeFailureReleasesOutbound verifies the egress path
// applies the same release policy as latency probes.
func TestProbeEgress_DeadNodeFailureReleasesOutbound(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"egress-dead-release"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"egress-dead-release"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	entry.CircuitOpenSince.Store(time.Now().Add(-time.Hour).UnixNano())
	entry.FailureCount.Store(0)

	var released atomic.Int32
	mgr := NewProbeManager(ProbeConfig{
		Pool: pool,
		ReleaseOutbound: func(*node.NodeEntry) { released.Add(1) },
		Fetcher: func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) {
			return netutil.OutboundHTTPResult{}, errors.New("still blocked")
		},
	})

	mgr.probeEgress(hash, entry)

	if got := released.Load(); got != 1 {
		t.Fatalf("dead node outbound should be released once on egress failure, got %d", got)
	}
}

// TestDeadNodeBackoff verifies the probe interval tiers for circuit-open nodes
// and that the result is capped.
func TestDeadNodeBackoff(t *testing.T) {
	now := time.Now()
	base := time.Hour
	cases := []struct {
		open time.Duration
		want time.Duration
	}{
		{0, base},
		{30 * time.Minute, base},
		{2 * time.Hour, 2 * base},
		{7 * time.Hour, 4 * base},
		{25 * time.Hour, 8 * base},
		{73 * time.Hour, 24 * base},
		{8 * 24 * time.Hour, 168 * base}, // blacklist tier
	}
	for _, c := range cases {
		got := deadNodeBackoff(base, now.Add(-c.open).UnixNano(), now)
		if got != c.want {
			t.Fatalf("open=%s: got %s, want %s", c.open, got, c.want)
		}
	}
	if got := deadNodeBackoff(base, 0, now); got != base {
		t.Fatalf("openSince=0: got %s, want base %s", got, base)
	}
	if got := deadNodeBackoff(3*time.Hour, now.Add(-30*24*time.Hour).UnixNano(), now); got != maxDeadProbeInterval {
		t.Fatalf("cap: got %s, want %s", got, maxDeadProbeInterval)
	}
}

// TestScanLatency_DeadNodeBackoffDelaysProbe verifies scanLatency applies the
// dead-node backoff instead of the regular interval.
func TestScanLatency_DeadNodeBackoffDelaysProbe(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	hash := node.HashFromRawOptions([]byte(`{"type":"scan-latency-backoff"}`))
	pool.AddNodeFromSub(hash, []byte(`{"type":"scan-latency-backoff"}`), "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("entry not found")
	}
	storeOutbound(entry)
	// Dead for 73h: backed-off interval is the 24h cap for both tasks.
	now := time.Now()
	entry.CircuitOpenSince.Store(now.Add(-73 * time.Hour).UnixNano())
	entry.LastLatencyProbeAttempt.Store(now.Add(-2 * time.Hour).UnixNano())
	entry.LastAuthorityLatencyProbeAttempt.Store(now.Add(-2 * time.Hour).UnixNano())

	mgr := NewProbeManager(ProbeConfig{
		Pool:               pool,
		Fetcher:            func(_ node.Hash, _ string) (netutil.OutboundHTTPResult, error) { return netutil.OutboundHTTPResult{}, nil },
		LatencyAuthorities: func() []string { return []string{"gstatic.com"} },
	})

	// Align the scan tick with the node's shard so the dead-node sharding does
	// not mask the backoff behaviour under test.
	shard := deadScanShard(hash)
	mgr.latencyScanTick.Store(shard)
	mgr.scanLatency()
	if _, ok := mgr.taskStates.Load(probeTaskKey{hash: hash, kind: probeTaskKindLatency}); ok {
		t.Fatal("backed-off dead node should not be queued for latency probe")
	}
	if _, ok := mgr.taskStates.Load(probeTaskKey{hash: hash, kind: probeTaskKindAuthority}); ok {
		t.Fatal("backed-off dead node should not be queued for authority probe")
	}

	// Once the backed-off interval has elapsed, the node is eligible again.
	entry.LastLatencyProbeAttempt.Store(now.Add(-25 * time.Hour).UnixNano())
	entry.LastAuthorityLatencyProbeAttempt.Store(now.Add(-25 * time.Hour).UnixNano())
	mgr.latencyScanTick.Store(shard)
	mgr.scanLatency()
	if _, ok := mgr.taskStates.Load(probeTaskKey{hash: hash, kind: probeTaskKindLatency}); !ok {
		t.Fatal("dead node should be queued once backoff expires")
	}
}

// TestProbeLogLimiter_SuppressesAfterLimit verifies the bounded log window.
func TestProbeLogLimiter_SuppressesAfterLimit(t *testing.T) {
	l := newProbeLogLimiter(2, time.Minute)
	l.printf("line %d", 1)
	l.printf("line %d", 2)
	l.printf("line %d", 3)
	l.mu.Lock()
	used, suppressed := l.used, l.suppressed
	l.mu.Unlock()
	if used != 2 || suppressed != 1 {
		t.Fatalf("used=%d suppressed=%d, want 2/1", used, suppressed)
	}
}
