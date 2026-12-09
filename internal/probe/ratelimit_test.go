package probe

import (
	"testing"
	"time"
)

func TestProbeGateDisabled(t *testing.T) {
	g := newProbeGate(0)
	if g != nil {
		t.Fatalf("newProbeGate(0) = %v, want nil", g)
	}
	if !g.wait(nil) {
		t.Fatal("nil gate must not block")
	}
}

func TestProbeGateBurstThenRate(t *testing.T) {
	g := newProbeGate(10)
	start := time.Now()
	for i := 0; i < 10; i++ {
		if !g.wait(nil) {
			t.Fatal("wait returned false")
		}
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("burst of 10 tokens took %v, want under 100ms", elapsed)
	}

	// The 11th token must wait roughly one refill interval (100ms at 10/s).
	waitStart := time.Now()
	if !g.wait(nil) {
		t.Fatal("wait returned false")
	}
	if elapsed := time.Since(waitStart); elapsed < 50*time.Millisecond {
		t.Fatalf("11th token returned after %v, want at least 50ms", elapsed)
	}
}

func TestProbeGateStop(t *testing.T) {
	g := newProbeGate(1)
	if !g.wait(nil) {
		t.Fatal("first token should be available")
	}
	stop := make(chan struct{})
	done := make(chan bool, 1)
	go func() { done <- g.wait(stop) }()
	close(stop)
	select {
	case ok := <-done:
		if ok {
			t.Fatal("wait should return false after stop")
		}
	case <-time.After(time.Second):
		t.Fatal("wait did not observe stop")
	}
}
