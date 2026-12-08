package proxy

import "testing"

func TestDialLimiterCapsAndReleases(t *testing.T) {
	limiter := NewDialLimiter(2)
	if !limiter.acquire() || !limiter.acquire() {
		t.Fatal("expected two slots")
	}
	if limiter.acquire() {
		t.Fatal("third acquire should fail without blocking")
	}
	limiter.release()
	if !limiter.acquire() {
		t.Fatal("released slot should be reusable")
	}
	limiter.release()
	limiter.release()
}

func TestDialLimiterNilIsUnlimited(t *testing.T) {
	var limiter *DialLimiter
	for i := 0; i < 100; i++ {
		if !limiter.acquire() {
			t.Fatal("nil limiter must not block")
		}
	}
	limiter.release()
}

func TestNewDialLimiterNonPositiveIsNil(t *testing.T) {
	if NewDialLimiter(0) != nil || NewDialLimiter(-1) != nil {
		t.Fatal("non-positive limit must disable the limiter")
	}
}
