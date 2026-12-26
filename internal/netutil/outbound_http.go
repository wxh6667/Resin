package netutil

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

const defaultOutboundUserAgent = "Resin/1.0"

type ConnLifecycleOp uint8

const (
	ConnLifecycleOpen ConnLifecycleOp = iota
	ConnLifecycleClose
)

// OutboundHTTPOptions controls outbound-backed HTTP execution behavior.
type OutboundHTTPOptions struct {
	// RequireStatusOK enforces HTTP 200 status; otherwise any status is accepted.
	RequireStatusOK bool
	// Require2xx enforces a 2xx status; any other status is an error. It is
	// intended for probes, whose targets answer 204/200.
	Require2xx bool
	// ExpectedStatus, when non-zero, accepts exactly this status and replaces
	// the RequireStatusOK/Require2xx checks. Probes set it for plain-HTTP
	// targets: a server that is not a proxy can answer a generate_204 URL with
	// 200, so only an exact 204 proves the request went through the node.
	ExpectedStatus int
	// MaxBodyBytes caps the response body; <=0 means unlimited. Probe callers
	// set a small cap so an untrusted node cannot stream an unbounded body.
	MaxBodyBytes int64
	// TruncateBody returns the first MaxBodyBytes instead of failing when the
	// body is larger. Media checks only need a prefix of landing pages.
	TruncateBody bool
	// UserAgent overrides the request User-Agent when non-empty.
	UserAgent string
	// OnConnLifecycle is called with open/close lifecycle events to track connection
	// lifecycle for metrics. Set by probe callers to count outbound connections;
	// left nil for download callers (GeoIP, subscription) to exclude from stats.
	OnConnLifecycle func(op ConnLifecycleOp)
}

// OutboundHTTPResult retains the actual connection's relay on success and failure.
type OutboundHTTPResult struct {
	Body       []byte
	StatusCode int
	Latency    time.Duration
	Relay      node.RelayInfo
}

// HTTPGetViaOutbound executes an HTTP GET through the provided outbound.
// Timeout and cancellation are controlled solely by ctx.
func HTTPGetViaOutbound(
	ctx context.Context,
	outbound adapter.Outbound,
	url string,
	opts OutboundHTTPOptions,
) (result OutboundHTTPResult, err error) {
	if outbound == nil {
		return result, fmt.Errorf("outbound fetch: outbound is nil")
	}
	var relay atomic.Pointer[node.RelayInfo]
	var latency atomic.Int64
	var requestStart atomic.Pointer[time.Time]
	defer func() {
		if measured := latency.Load(); measured > 0 {
			result.Latency = time.Duration(measured)
		} else if err == nil {
			// No TLS handshake sample: a plain-HTTP target (or a transport that
			// hides the handshake) still yields a usable round-trip latency.
			// Without it, a probe that succeeds only over plain HTTP records no
			// observation at all, and the node never satisfies "has latency".
			if began := requestStart.Load(); began != nil {
				result.Latency = time.Since(*began)
			}
		}
		if info := relay.Load(); info != nil {
			result.Relay = *info
			err = info.WrapError(err)
		}
	}()

	transport := &http.Transport{
		DialContext: func(_ context.Context, network, addr string) (net.Conn, error) {
			// net/http detaches the dial context from the request context
			// (context.WithoutCancel) so it can reuse the connection for
			// later requests. That also strips the caller's deadline: a probe
			// would return at its timeout while the outbound dial kept
			// retrying SYN in the background for the kernel retry window,
			// piling up half-open sockets and exhausting the router/CGNAT
			// session table. Drive the dial from the request context instead
			// so timeout and cancellation reach the outbound dial.
			conn, err := outbound.DialContext(WithoutHTTPTrace(ctx), network, M.ParseSocksaddr(addr))
			if err != nil {
				return nil, err
			}
			// Target TLS setup precedes GotConn and may fail. Retain the actual
			// proxy connection's identity as soon as its dial has completed.
			info := node.RelayInfoFromConn(conn)
			relay.Store(&info)
			if opts.OnConnLifecycle != nil {
				opts.OnConnLifecycle(ConnLifecycleOpen)
				return &connCloseHook{Conn: conn, onClose: func() { opts.OnConnLifecycle(ConnLifecycleClose) }}, nil
			}
			return conn, nil
		},
		DisableKeepAlives: true,
		ForceAttemptHTTP2: true,
	}

	client := &http.Client{
		Transport: transport,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return result, err
	}

	userAgent := opts.UserAgent
	if userAgent == "" {
		userAgent = defaultOutboundUserAgent
	}
	req.Header.Set("User-Agent", userAgent)

	var start atomic.Pointer[time.Time]
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { relay.Store(nil) },
		GotConn: func(conn httptrace.GotConnInfo) {
			info := node.RelayInfoFromConn(conn.Conn)
			relay.Store(&info)
		},
		TLSHandshakeStart: func() { now := time.Now(); start.Store(&now) },
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if began := start.Load(); err == nil && began != nil {
				latency.Store(int64(time.Since(*began)))
			}
		},
	}
	req = req.WithContext(httptrace.WithClientTrace(ctx, trace))

	requestBegin := time.Now()
	requestStart.Store(&requestBegin)
	resp, err := client.Do(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	result.StatusCode = resp.StatusCode

	if opts.ExpectedStatus != 0 {
		if resp.StatusCode != opts.ExpectedStatus {
			return result, fmt.Errorf("outbound fetch: unexpected status %d from %s, want %d", resp.StatusCode, url, opts.ExpectedStatus)
		}
	} else {
		if opts.RequireStatusOK && resp.StatusCode != http.StatusOK {
			return result, fmt.Errorf("outbound fetch: unexpected status %d from %s", resp.StatusCode, url)
		}
		if opts.Require2xx && (resp.StatusCode < 200 || resp.StatusCode >= 300) {
			return result, fmt.Errorf("outbound fetch: unexpected status %d from %s", resp.StatusCode, url)
		}
	}

	body, err := readBodyLimited(resp.Body, opts.MaxBodyBytes, opts.TruncateBody)
	if err != nil {
		return result, fmt.Errorf("outbound fetch: read body from %s: %w", url, err)
	}

	result.Body = body
	return result, nil
}

// readBodyLimited reads at most maxBytes from r. When the body exceeds the cap,
// it fails unless truncate is set, in which case it returns the prefix. Strict
// callers (probes) treat an oversized body as invalid; media checks only need a
// prefix of a landing page.
func readBodyLimited(r io.Reader, maxBytes int64, truncate bool) ([]byte, error) {
	if maxBytes <= 0 {
		return io.ReadAll(r)
	}
	body, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		if truncate {
			return body[:maxBytes], nil
		}
		return nil, fmt.Errorf("response body exceeds %d bytes", maxBytes)
	}
	return body, nil
}

// connCloseHook wraps a net.Conn and calls onClose exactly once on Close.
type connCloseHook struct {
	net.Conn
	onClose   func()
	closeOnce sync.Once
	closeErr  error
}

func (c *connCloseHook) Upstream() any { return c.Conn }

func (c *connCloseHook) Close() error {
	c.closeOnce.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
		c.closeErr = c.Conn.Close()
	})
	return c.closeErr
}
