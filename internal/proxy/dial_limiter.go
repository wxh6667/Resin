package proxy

// DialLimiter caps the number of upstream dials in flight across the forward
// data plane. A nil limiter means unlimited.
//
// Slots are taken non-blockingly: when the cap is reached the dial fails fast
// instead of queueing. Queueing would move the wait into the request path
// without reducing the number of half-open sockets, which is the failure mode
// this limiter exists to prevent.
type DialLimiter struct {
	slots chan struct{}
}

// NewDialLimiter returns nil when limit <= 0, which callers treat as unlimited.
func NewDialLimiter(limit int) *DialLimiter {
	if limit <= 0 {
		return nil
	}
	return &DialLimiter{slots: make(chan struct{}, limit)}
}

// acquire takes a slot without blocking. It returns false when the cap is
// reached. Callers must pair a true result with release.
func (l *DialLimiter) acquire() bool {
	if l == nil {
		return true
	}
	select {
	case l.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// release returns a slot taken by acquire. It must be called exactly once per
// successful acquire; an unmatched release is a programming error and blocks,
// which surfaces the bug instead of silently inflating the cap.
func (l *DialLimiter) release() {
	if l == nil {
		return
	}
	<-l.slots
}
