package netutil

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

func TestHTTPGetViaOutbound_RequireStatusOK(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("not found"))
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}
	_, err = HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		RequireStatusOK: true,
	})
	if err == nil {
		t.Fatal("expected non-200 status to return error")
	}
	if !strings.Contains(err.Error(), "unexpected status 404") {
		t.Fatalf("expected status error, got: %v", err)
	}
}

func TestHTTPGetViaOutbound_AllowNon200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("probe-body"))
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}
	result, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		RequireStatusOK: false,
	})
	if err != nil {
		t.Fatalf("expected non-200 response to pass through, got: %v", err)
	}
	if string(result.Body) != "probe-body" {
		t.Fatalf("unexpected body %q", string(result.Body))
	}
}

// TestHTTPGetViaOutbound_PlainHTTPLatencyFallback verifies a successful plain-
// HTTP fetch records a round-trip latency even though no TLS handshake fires.
// Without this, nodes that only reach the probe target over plain HTTP record
// no latency at all and never satisfy the routable "has latency" condition.
func TestHTTPGetViaOutbound_PlainHTTPLatencyFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}
	result, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{})
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	if result.Latency <= 0 {
		t.Fatalf("expected non-zero RTT latency fallback, got %v", result.Latency)
	}
}

// TestHTTPGetViaOutbound_NoLatencyOnError verifies a failed fetch does not
// fabricate a latency sample from the partial round trip.
func TestHTTPGetViaOutbound_NoLatencyOnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}
	result, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		RequireStatusOK: true,
	})
	if err == nil {
		t.Fatal("expected status error")
	}
	if result.Latency != 0 {
		t.Fatalf("failed request must not record latency, got %v", result.Latency)
	}
}

func TestConnCloseHook_CloseIsIdempotentAndConcurrentSafe(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()

	var onCloseCount atomic.Int32
	hook := &connCloseHook{
		Conn: client,
		onClose: func() {
			onCloseCount.Add(1)
		},
	}

	const closers = 32
	var wg sync.WaitGroup
	wg.Add(closers)
	for i := 0; i < closers; i++ {
		go func() {
			defer wg.Done()
			_ = hook.Close()
		}()
	}
	wg.Wait()

	if got := onCloseCount.Load(); got != 1 {
		t.Fatalf("onClose called %d times, want 1", got)
	}
}

func TestHTTPGetViaOutbound_Require2xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}
	result, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		Require2xx: true,
	})
	if err != nil {
		t.Fatalf("expected 204 to pass Require2xx, got: %v", err)
	}
	if result.StatusCode != http.StatusNoContent {
		t.Fatalf("status code: got %d, want %d", result.StatusCode, http.StatusNoContent)
	}
}

func TestHTTPGetViaOutbound_Require2xxRejectsNon2xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("blocked"))
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}
	_, err = HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		Require2xx: true,
	})
	if err == nil {
		t.Fatal("expected non-2xx status to return error")
	}
	if !strings.Contains(err.Error(), "unexpected status 403") {
		t.Fatalf("expected status error, got: %v", err)
	}
}

// TestHTTPGetViaOutbound_ExpectedStatus verifies an exact expected status is
// enforced: 204 passes and a 200 from a server that is not a proxy is rejected.
func TestHTTPGetViaOutbound_ExpectedStatus(t *testing.T) {
	t.Run("204 passes", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
		defer srv.Close()

		ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
		if err != nil {
			t.Fatalf("build outbound: %v", err)
		}
		result, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
			ExpectedStatus: http.StatusNoContent,
		})
		if err != nil {
			t.Fatalf("expected 204 to pass ExpectedStatus, got: %v", err)
		}
		if result.StatusCode != http.StatusNoContent {
			t.Fatalf("status code: got %d, want %d", result.StatusCode, http.StatusNoContent)
		}
	})

	t.Run("200 rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
		if err != nil {
			t.Fatalf("build outbound: %v", err)
		}
		_, err = HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
			ExpectedStatus: http.StatusNoContent,
		})
		if err == nil {
			t.Fatal("expected 200 to be rejected when 204 is required")
		}
		if !strings.Contains(err.Error(), "unexpected status 200") || !strings.Contains(err.Error(), "want 204") {
			t.Fatalf("expected exact-status error, got: %v", err)
		}
	})

	// ExpectedStatus=0 must leave the Require2xx check in charge.
	t.Run("zero keeps Require2xx", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
		defer srv.Close()

		ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
		if err != nil {
			t.Fatalf("build outbound: %v", err)
		}
		if _, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
			Require2xx: true,
		}); err != nil {
			t.Fatalf("ExpectedStatus=0 should keep Require2xx behavior, got: %v", err)
		}
	})
}

func TestHTTPGetViaOutbound_MaxBodyBytes(t *testing.T) {
	body := strings.Repeat("x", 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}

	_, err = HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		MaxBodyBytes: 128,
	})
	if err == nil {
		t.Fatal("expected oversized body to return error")
	}
	if !strings.Contains(err.Error(), "exceeds 128 bytes") {
		t.Fatalf("expected body-size error, got: %v", err)
	}

	result, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		MaxBodyBytes: 2048,
	})
	if err != nil {
		t.Fatalf("expected body within cap to pass, got: %v", err)
	}
	if string(result.Body) != body {
		t.Fatal("body should be returned intact when within cap")
	}
}

func TestHTTPGetViaOutbound_TruncateBody(t *testing.T) {
	body := strings.Repeat("y", 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	ob, err := (&testutil.StubOutboundBuilder{}).Build(nil)
	if err != nil {
		t.Fatalf("build outbound: %v", err)
	}
	result, err := HTTPGetViaOutbound(context.Background(), ob, srv.URL, OutboundHTTPOptions{
		MaxBodyBytes: 128,
		TruncateBody: true,
	})
	if err != nil {
		t.Fatalf("expected truncated body to pass, got: %v", err)
	}
	if len(result.Body) != 128 {
		t.Fatalf("body length: got %d, want 128", len(result.Body))
	}
}
func TestHTTPGetViaOutbound_RedirectRelayIdentity(t *testing.T) {
	bindingA, bindingB := &outboundHTTPTestBinding{}, &outboundHTTPTestBinding{}
	relayA := node.RelayInfo{Hash: node.Hash{1}, Tag: "relay-a", Version: 11, Binding: bindingA}
	relayB := node.RelayInfo{Hash: node.Hash{2}, Tag: "relay-b", Version: 22, Binding: bindingB}
	dialErr := errors.New("redirect target dial failed")

	// DisableKeepAlives prevents traditional idle-connection retries. A real
	// redirect exercises the next GetConn, which must clear the previous relay
	// even when the new attempt fails before GotConn.
	for _, tc := range []struct {
		name        string
		secondRelay node.RelayInfo
		dialErr     error
	}{
		{name: "relay_b_certificate_failure", secondRelay: relayB},
		{name: "dial_failure", dialErr: dialErr},
		{name: "unmarked_connection_certificate_failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("failed TLS verification must not reach the target HTTP handler")
			}))
			target.Config.ErrorLog = log.New(io.Discard, "", 0)
			target.StartTLS()
			defer target.Close()

			var redirects atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirects.Add(1)
				http.Redirect(w, r, target.URL, http.StatusFound)
			}))
			defer first.Close()

			var dials atomic.Int32
			var dialer net.Dialer
			ob := &outboundHTTPTestOutbound{
				Outbound: testutil.NewNoopOutbound(),
				dialContext: func(ctx context.Context, network string, addr M.Socksaddr) (net.Conn, error) {
					attempt := dials.Add(1)
					if attempt > 2 {
						return nil, fmt.Errorf("unexpected dial attempt %d", attempt)
					}
					info, wantAddr := relayA, first.Listener.Addr().String()
					if attempt == 2 {
						info, wantAddr = tc.secondRelay, target.Listener.Addr().String()
					}
					if addr.String() != wantAddr {
						return nil, fmt.Errorf("dial %d destination = %s, want %s", attempt, addr, wantAddr)
					}
					if attempt == 2 && tc.dialErr != nil {
						return nil, tc.dialErr
					}
					conn, err := dialer.DialContext(ctx, network, addr.String())
					if err != nil {
						return nil, err
					}
					if info == (node.RelayInfo{}) {
						return conn, nil
					}
					return &outboundHTTPTestMarkedConn{Conn: conn, info: info}, nil
				},
			}

			var getConns, gotConns atomic.Int32
			var firstRelay atomic.Pointer[node.RelayInfo]
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
				GetConn: func(string) { getConns.Add(1) },
				GotConn: func(conn httptrace.GotConnInfo) {
					info := node.RelayInfoFromConn(conn.Conn)
					firstRelay.Store(&info)
					gotConns.Add(1)
				},
			})
			result, err := HTTPGetViaOutbound(ctx, ob, first.URL, OutboundHTTPOptions{
				OnConnLifecycle: func(ConnLifecycleOp) {},
			})
			if err == nil {
				t.Fatal("expected the redirected request to fail")
			}
			if redirects.Load() != 1 || dials.Load() != 2 || getConns.Load() != 2 || gotConns.Load() != 1 {
				t.Fatalf("want one HTTP response and a failure before the second GotConn: redirects=%d dials=%d GetConn=%d GotConn=%d",
					redirects.Load(), dials.Load(), getConns.Load(), gotConns.Load())
			}
			if got := firstRelay.Load(); got == nil || *got != relayA {
				t.Fatalf("first response relay = %+v, want %+v", got, relayA)
			}
			if tc.dialErr != nil {
				if !errors.Is(err, tc.dialErr) {
					t.Fatalf("lost redirect dial failure: %v", err)
				}
			} else {
				var certificate x509.UnknownAuthorityError
				if !errors.As(err, &certificate) {
					t.Fatalf("lost target certificate failure: %v", err)
				}
			}
			if result.Relay != tc.secondRelay {
				t.Fatalf("redirect result relay = %+v, want %+v", result.Relay, tc.secondRelay)
			}
			if got := node.BindingFromError(err); got != tc.secondRelay.Binding {
				t.Fatalf("redirect error binding = %v, want %v: %v", got, tc.secondRelay.Binding, err)
			}
			var evidence *node.RelayError
			if tc.secondRelay.Hash.IsZero() {
				if errors.As(err, &evidence) {
					t.Fatalf("redirect inherited relay evidence from the first response: %+v", evidence)
				}
			} else if !errors.As(err, &evidence) || evidence.Hash != relayB.Hash || evidence.Version != relayB.Version || evidence.ServerDial {
				t.Fatalf("target TLS failure lost relay B attribution: %v", err)
			}
		})
	}
}

type outboundHTTPTestOutbound struct {
	adapter.Outbound
	dialContext func(context.Context, string, M.Socksaddr) (net.Conn, error)
}

func (o *outboundHTTPTestOutbound) DialContext(ctx context.Context, network string, addr M.Socksaddr) (net.Conn, error) {
	return o.dialContext(ctx, network, addr)
}

type outboundHTTPTestMarkedConn struct {
	net.Conn
	info node.RelayInfo
}

func (c *outboundHTTPTestMarkedConn) RelayInfo() node.RelayInfo { return c.info }

type outboundHTTPTestBinding struct{ invalidated atomic.Bool }

func (b *outboundHTTPTestBinding) Invalidate() { b.invalidated.Store(true) }

// TestHTTPGetViaOutbound_RequestDeadlineReachesDial guards against net/http
// detaching the dial context from the request context. Without the deadline
// reaching outbound.DialContext, a probe returns at its request timeout while
// the outbound dial keeps retrying SYN in the background for the kernel retry
// window (~127s), piling up half-open sockets and exhausting the home router /
// carrier CGNAT session table.
func TestHTTPGetViaOutbound_RequestDeadlineReachesDial(t *testing.T) {
	dialCtxCh := make(chan context.Context, 1)
	dialDone := make(chan error, 1)
	ob := &outboundHTTPTestOutbound{
		Outbound: testutil.NewNoopOutbound(),
		dialContext: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
			select {
			case dialCtxCh <- ctx:
			default:
			}
			<-ctx.Done()
			select {
			case dialDone <- ctx.Err():
			default:
			}
			return nil, ctx.Err()
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, err := HTTPGetViaOutbound(ctx, ob, "http://probe.invalid/", OutboundHTTPOptions{MaxBodyBytes: 1024})
		errCh <- err
	}()

	var dialCtx context.Context
	select {
	case dialCtx = <-dialCtxCh:
	case <-time.After(time.Second):
		t.Fatal("outbound dial was not attempted")
	}
	if _, ok := dialCtx.Deadline(); !ok {
		t.Fatal("dial context has no deadline; request timeout cannot cancel the outbound dial")
	}

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected HTTPGetViaOutbound to fail at the request deadline")
		}
	case <-time.After(time.Second):
		t.Fatal("HTTPGetViaOutbound did not return at the request deadline")
	}

	select {
	case <-dialDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("outbound dial was not canceled after the request deadline")
	}
}
