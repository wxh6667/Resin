package probe

import (
	"sync"
	"time"
)

// probeGate caps how many probe tasks may start per second across all lanes.
// It is a plain token bucket: the bucket refills at rate tokens/second and can
// hold one second's worth as burst. A non-positive rate disables the cap.
//
// The cap exists because a single probe task may open several TCP connections
// to proxy servers. When the upstream path stalls, those connections sit in
// SYN-SENT for the full kernel retry window. Without a global rate the queues
// drain into thousands of half-open sockets at once and can exhaust the home
// router or carrier CGNAT session table, which then blocks every new
// connection and keeps the outage self-sustaining.
type probeGate struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// newProbeGate returns nil when ratePerSecond <= 0 so callers take the
// unlimited fast path without a branch.
func newProbeGate(ratePerSecond int) *probeGate {
	if ratePerSecond <= 0 {
		return nil
	}
	r := float64(ratePerSecond)
	return &probeGate{rate: r, burst: r, tokens: r, last: time.Now()}
}

// wait blocks until a token is available or stop closes. It returns false only
// when stopped before a token could be taken.
func (g *probeGate) wait(stop <-chan struct{}) bool {
	if g == nil {
		return true
	}
	for {
		g.mu.Lock()
		now := time.Now()
		if g.last.IsZero() {
			g.last = now
		}
		if elapsed := now.Sub(g.last).Seconds(); elapsed > 0 {
			g.tokens += elapsed * g.rate
			if g.tokens > g.burst {
				g.tokens = g.burst
			}
			g.last = now
		}
		if g.tokens >= 1 {
			g.tokens--
			g.mu.Unlock()
			return true
		}
		need := (1 - g.tokens) / g.rate
		g.mu.Unlock()

		d := time.Duration(need * float64(time.Second))
		if d < time.Millisecond {
			d = time.Millisecond
		}
		timer := time.NewTimer(d)
		select {
		case <-stop:
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}
