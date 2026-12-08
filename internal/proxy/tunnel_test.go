package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	M "github.com/sagernet/sing/common/metadata"
)

type tunnelTestBinding struct{ invalidations atomic.Int32 }

func (b *tunnelTestBinding) Invalidate() { b.invalidations.Add(1) }

func awaitTunnelResultFeedback(t *testing.T, recorder *feedbackCapture) node.Feedback {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		select {
		case f := <-recorder.events:
			if f.Result != nil {
				return f
			}
		case <-deadline:
			t.Fatal("missing tunnel result feedback")
		}
	}
}

func TestPreparedTunnelZeroTrafficFailureRetainsBinding(t *testing.T) {
	for _, name := range []string{"binding_only", "known_relay"} {
		t.Run(name, func(t *testing.T) {
			env := newProxyE2EEnv(t)
			binding := new(tunnelTestBinding)
			info := node.RelayInfo{Binding: binding}
			if name == "known_relay" {
				info.Hash, info.Version = node.Hash{42}, 7
			}
			setProxyE2EOutboundDialFunc(t, env, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
				conn, peer := net.Pipe()
				_ = peer.Close()
				return &logTestRelayConn{Conn: conn, info: info}, nil
			})
			recorder := &feedbackCapture{events: make(chan node.Feedback, 8)}
			// CONNECT and SOCKS share the prepared session's recordResult callback.
			prepared := prepareConnectTunnel(context.Background(), tunnelDeps{router: env.router, pool: env.pool, health: recorder}, "plat", "", "example.com:443")
			if prepared.session == nil {
				t.Fatalf("prepare failed: %+v", prepared)
			}
			defer prepared.session.upstreamConn.Close()

			// Another request opens the landing circuit after this connection was made.
			for range 3 {
				env.pool.RecordResult(prepared.route.NodeHash, false)
			}
			entry, _ := env.pool.GetEntry(prepared.route.NodeHash)
			if !entry.IsCircuitOpen() {
				t.Fatal("landing circuit must be open before recording the tunnel result")
			}

			client, peer := net.Pipe()
			defer client.Close()
			defer peer.Close()
			result := pumpPreparedTunnelReader(client, strings.NewReader(""), prepared.session, tunnelPumpOptions{requireBidirectionalTraffic: true})
			if result.netOK || result.upstreamErr != nil || result.upstreamStage != "connect_zero_traffic" || result.ingressBytes != 0 || result.egressBytes != 0 {
				t.Fatalf("expected zero-traffic failure without a network error: %+v", result)
			}
			prepared.session.recordResult(result.netOK, result.upstreamErr, result.clientSide)
			f := awaitTunnelResultFeedback(t, recorder)
			if *f.Result || f.Err != nil || f.Relay != info {
				t.Fatalf("nil-error failure lost connection binding or invented an error: %+v", f)
			}
			if !env.pool.ApplyFeedback(prepared.route.NodeHash, prepared.route.NodeVersion, f) {
				t.Fatal("pool rejected tunnel failure feedback")
			}
			if got := binding.invalidations.Load(); got != 1 {
				t.Fatalf("binding invalidations: got %d, want 1", got)
			}
		})
	}
}

func TestPumpPreparedTunnelReader_NoIngressAfterClientDataTimesOut(t *testing.T) {
	clientConn, clientPeer := net.Pipe()
	upstreamConn, upstreamPeer := net.Pipe()
	defer clientPeer.Close()
	defer upstreamPeer.Close()

	received := make(chan string, 1)
	go func() {
		buf := make([]byte, len("hello"))
		if _, err := io.ReadFull(upstreamPeer, buf); err != nil {
			received <- ""
			return
		}
		received <- string(buf)
		// Keep the upstream connection open without replying so the tunnel stalls.
		_, _ = io.Copy(io.Discard, upstreamPeer)
	}()

	resultCh := make(chan tunnelRelayResult, 1)
	go func() {
		resultCh <- pumpPreparedTunnelReader(
			clientConn,
			clientConn,
			&preparedTunnel{
				upstreamConn: upstreamConn,
				recordResult: func(bool, error, bool) {},
			},
			tunnelPumpOptions{firstByteTimeout: 100 * time.Millisecond},
		)
	}()

	if _, err := clientPeer.Write([]byte("hello")); err != nil {
		t.Fatalf("write client data: %v", err)
	}
	select {
	case got := <-received:
		if got != "hello" {
			t.Fatalf("upstream payload: got %q, want %q", got, "hello")
		}
	case <-time.After(time.Second):
		t.Fatal("upstream did not receive client data")
	}

	select {
	case result := <-resultCh:
		if result.netOK {
			t.Fatalf("stalled tunnel reported success: %+v", result)
		}
		if result.upstreamStage != "connect_no_ingress_traffic" {
			t.Fatalf("upstream_stage: got %q, want %q", result.upstreamStage, "connect_no_ingress_traffic")
		}
		if !errors.Is(result.upstreamErr, errTunnelFirstByteTimeout) {
			t.Fatalf("upstream_err: got %v, want %v", result.upstreamErr, errTunnelFirstByteTimeout)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pump did not abort a tunnel with client data and no upstream response")
	}
}

func TestPumpPreparedTunnelReader_IngressCancelsFirstByteTimeout(t *testing.T) {
	clientConn, clientPeer := net.Pipe()
	upstreamConn, upstreamPeer := net.Pipe()
	defer clientPeer.Close()
	defer upstreamPeer.Close()

	go func() {
		buf := make([]byte, len("hello"))
		if _, err := io.ReadFull(upstreamPeer, buf); err != nil {
			return
		}
		_, _ = upstreamPeer.Write([]byte("world"))
		_ = upstreamPeer.Close()
	}()

	resultCh := make(chan tunnelRelayResult, 1)
	go func() {
		resultCh <- pumpPreparedTunnelReader(
			clientConn,
			clientConn,
			&preparedTunnel{
				upstreamConn: upstreamConn,
				recordResult: func(bool, error, bool) {},
			},
			tunnelPumpOptions{firstByteTimeout: 100 * time.Millisecond},
		)
	}()

	if _, err := clientPeer.Write([]byte("hello")); err != nil {
		t.Fatalf("write client data: %v", err)
	}
	buf := make([]byte, len("world"))
	if _, err := io.ReadFull(clientPeer, buf); err != nil {
		t.Fatalf("read upstream data: %v", err)
	}
	if string(buf) != "world" {
		t.Fatalf("upstream payload: got %q, want %q", string(buf), "world")
	}

	select {
	case result := <-resultCh:
		if !result.netOK {
			t.Fatalf("tunnel with upstream ingress failed: %+v", result)
		}
		if errors.Is(result.upstreamErr, errTunnelFirstByteTimeout) {
			t.Fatal("first-byte timeout fired despite upstream ingress")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pump did not finish after upstream close")
	}
}

func TestClassifyTunnelCopy_AttributesClientSideFailures(t *testing.T) {
	reset := syscall.ECONNRESET

	t.Run("ingress client write failure", func(t *testing.T) {
		result := classifyTunnelCopy(
			tunnelCopyResult{n: 10, err: reset, writeErr: reset},
			tunnelCopyResult{},
			true,
		)
		if !result.clientSide || result.proxyErr != ErrClientDisconnected || result.netOK {
			t.Fatalf("got %+v, want client-side disconnect", result)
		}
		if result.upstreamStage != "connect_upstream_to_client_copy" {
			t.Fatalf("stage: got %q", result.upstreamStage)
		}
	})

	t.Run("egress client read failure", func(t *testing.T) {
		result := classifyTunnelCopy(
			tunnelCopyResult{},
			tunnelCopyResult{n: 10, err: reset},
			true,
		)
		if !result.clientSide || result.proxyErr != ErrClientDisconnected || result.netOK {
			t.Fatalf("got %+v, want client-side disconnect", result)
		}
		if result.upstreamStage != "connect_client_to_upstream_copy" {
			t.Fatalf("stage: got %q", result.upstreamStage)
		}
	})

	t.Run("egress upstream write failure", func(t *testing.T) {
		result := classifyTunnelCopy(
			tunnelCopyResult{},
			tunnelCopyResult{n: 10, err: reset, writeErr: reset},
			true,
		)
		if result.clientSide || result.proxyErr != ErrUpstreamRequestFailed || result.netOK {
			t.Fatalf("got %+v, want upstream failure", result)
		}
	})

	t.Run("ingress upstream read failure", func(t *testing.T) {
		result := classifyTunnelCopy(
			tunnelCopyResult{n: 10, err: reset},
			tunnelCopyResult{},
			true,
		)
		if result.clientSide || result.proxyErr != ErrUpstreamRequestFailed || result.netOK {
			t.Fatalf("got %+v, want upstream failure", result)
		}
	})

	t.Run("clean EOF is not a failure", func(t *testing.T) {
		result := classifyTunnelCopy(
			tunnelCopyResult{n: 10, err: io.EOF},
			tunnelCopyResult{n: 10, err: io.EOF},
			true,
		)
		if !result.netOK || result.clientSide {
			t.Fatalf("got %+v, want success", result)
		}
	})
}

func TestPrepareConnectTunnel_RetriesDialOnSameIPNode(t *testing.T) {
	env := newProxyE2EEnv(t)
	egress := netip.MustParseAddr("203.0.113.10")
	hashA := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	hashB := addProxyE2ENode(t, env, json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":2}`), egress)

	var dialA, dialB atomic.Int32
	setProxyE2ENodeDialFunc(t, env, hashA, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		dialA.Add(1)
		return nil, errors.New("dial A failed")
	})
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	setProxyE2ENodeDialFunc(t, env, hashB, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		dialB.Add(1)
		return conn, nil
	})

	now := time.Now()
	if err := env.router.UpsertLease(model.Lease{
		PlatformID:     "plat-id",
		Account:        "acct-retry",
		NodeHash:       hashA.Hex(),
		EgressIP:       egress.String(),
		CreatedAtNs:    now.UnixNano(),
		ExpiryNs:       now.Add(time.Hour).UnixNano(),
		LastAccessedNs: now.UnixNano(),
	}); err != nil {
		t.Fatalf("seed lease: %v", err)
	}

	prepared := prepareConnectTunnel(
		context.Background(),
		tunnelDeps{router: env.router, pool: env.pool, dialRetries: 1},
		"plat",
		"acct-retry",
		"example.com:443",
	)
	if prepared.session == nil {
		t.Fatalf("retry did not produce a tunnel: %+v", prepared)
	}
	defer prepared.session.upstreamConn.Close()
	if prepared.route.NodeHash != hashB {
		t.Fatalf("retry selected %s, want same-IP node %s", prepared.route.NodeHash.Hex(), hashB.Hex())
	}
	if dialA.Load() != 1 || dialB.Load() != 1 {
		t.Fatalf("dial attempts: A=%d B=%d, want 1/1", dialA.Load(), dialB.Load())
	}
	lease := env.router.ReadLease(model.LeaseKey{PlatformID: "plat-id", Account: "acct-retry"})
	if lease == nil || lease.NodeHash != hashB.Hex() {
		t.Fatalf("sticky lease was not moved to the retry node: %+v", lease)
	}
}

func TestPrepareTunnelDialFailurePreservesBindingEvidence(t *testing.T) {
	env := newProxyE2EEnv(t)
	binding := new(tunnelTestBinding)
	info := node.RelayInfo{Hash: node.Hash{42}, Version: 7, Binding: binding}
	cause := &node.RelayError{Hash: info.Hash, Version: info.Version, ServerDial: true, Err: io.ErrUnexpectedEOF}
	dialErr := info.WrapError(cause)
	setProxyE2EOutboundDialFunc(t, env, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, dialErr
	})
	recorder := &feedbackCapture{events: make(chan node.Feedback, 8)}
	prepared := prepareConnectTunnel(context.Background(), tunnelDeps{router: env.router, pool: env.pool, health: recorder}, "plat", "", "example.com:443")
	if prepared.session != nil || prepared.upstreamErr != dialErr {
		t.Fatalf("expected immediate dial failure: %+v", prepared)
	}
	f := awaitTunnelResultFeedback(t, recorder)
	if *f.Result || f.Err != dialErr || f.Relay != (node.RelayInfo{}) || node.BindingFromError(f.Err) != binding {
		t.Fatalf("dial failure replaced lower-level evidence with connection metadata: %+v", f)
	}
}

func TestPumpPreparedTunnelReader_FallsBackToFullCloseWhenHalfCloseUnavailable(t *testing.T) {
	clientBase, clientPeer := net.Pipe()
	upstreamBase, upstreamPeer := net.Pipe()
	defer clientPeer.Close()
	defer upstreamPeer.Close()

	clientConn := &connCloseNotifier{
		Conn: clientBase,
		sink: newCountingConnTestSink(),
	}
	upstreamConn := newTLSLatencyConn(newCountingConn(upstreamBase, newCountingConnTestSink()), nil)

	clientPayloadDone := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(clientPeer)
		clientPayloadDone <- data
	}()

	done := make(chan struct{})
	go func() {
		_ = pumpPreparedTunnelReader(
			clientConn,
			clientConn,
			&preparedTunnel{
				upstreamConn: upstreamConn,
				recordResult: func(bool, error, bool) {},
			},
			tunnelPumpOptions{},
		)
		close(done)
	}()

	go func() {
		_, _ = upstreamPeer.Write([]byte("server-push"))
		_ = upstreamPeer.Close()
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pumpPreparedTunnelReader should fall back to full close when CloseWrite is unavailable")
	}

	select {
	case payload := <-clientPayloadDone:
		if string(payload) != "server-push" {
			t.Fatalf("client payload: got %q, want %q", string(payload), "server-push")
		}
	case <-time.After(time.Second):
		t.Fatal("expected client peer to receive upstream payload and EOF")
	}
}

func TestPumpPreparedTunnelReader_ClientReadResetAfterIngressDoesNotFail(t *testing.T) {
	clientLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen client side: %v", err)
	}
	defer clientLn.Close()

	clientAccepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := clientLn.Accept()
		if acceptErr != nil {
			clientAccepted <- nil
			return
		}
		clientAccepted <- conn
	}()

	clientConn, err := net.Dial("tcp", clientLn.Addr().String())
	if err != nil {
		t.Fatalf("dial client side: %v", err)
	}
	clientTCP, ok := clientConn.(*net.TCPConn)
	if !ok {
		t.Fatalf("client conn type: got %T, want *net.TCPConn", clientConn)
	}
	defer clientTCP.Close()

	proxyClientConn := <-clientAccepted
	if proxyClientConn == nil {
		t.Fatal("accept client side failed")
	}
	defer proxyClientConn.Close()

	upstreamLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen upstream side: %v", err)
	}
	defer upstreamLn.Close()

	upstreamAccepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := upstreamLn.Accept()
		if acceptErr != nil {
			upstreamAccepted <- nil
			return
		}
		upstreamAccepted <- conn
	}()

	upstreamPeer, err := net.Dial("tcp", upstreamLn.Addr().String())
	if err != nil {
		t.Fatalf("dial upstream side: %v", err)
	}
	defer upstreamPeer.Close()

	proxyUpstreamConn := <-upstreamAccepted
	if proxyUpstreamConn == nil {
		t.Fatal("accept upstream side failed")
	}
	defer proxyUpstreamConn.Close()

	resultCh := make(chan tunnelRelayResult, 1)
	go func() {
		resultCh <- pumpPreparedTunnelReader(
			proxyClientConn,
			proxyClientConn,
			&preparedTunnel{
				upstreamConn: proxyUpstreamConn,
				recordResult: func(bool, error, bool) {},
			},
			tunnelPumpOptions{},
		)
	}()

	const request = "client-hello"
	const response = "server-reply"
	upstreamDone := make(chan error, 1)
	go func() {
		defer close(upstreamDone)
		buf := make([]byte, len(request))
		if _, err := io.ReadFull(upstreamPeer, buf); err != nil {
			upstreamDone <- err
			return
		}
		if string(buf) != request {
			upstreamDone <- io.ErrUnexpectedEOF
			return
		}
		if _, err := upstreamPeer.Write([]byte(response)); err != nil {
			upstreamDone <- err
			return
		}
		_, _ = io.Copy(io.Discard, upstreamPeer)
		upstreamDone <- nil
	}()

	if _, err := clientTCP.Write([]byte(request)); err != nil {
		t.Fatalf("write client request: %v", err)
	}

	respBuf := make([]byte, len(response))
	if _, err := io.ReadFull(clientTCP, respBuf); err != nil {
		t.Fatalf("read client response: %v", err)
	}
	if string(respBuf) != response {
		t.Fatalf("response: got %q, want %q", string(respBuf), response)
	}

	if err := clientTCP.SetLinger(0); err != nil {
		t.Fatalf("set linger: %v", err)
	}
	if err := clientTCP.Close(); err != nil {
		t.Fatalf("close client with reset: %v", err)
	}

	select {
	case result := <-resultCh:
		if !result.netOK {
			t.Fatalf("netOK: got false, want true (stage=%q err=%v)", result.upstreamStage, result.upstreamErr)
		}
		if result.proxyErr != nil {
			t.Fatalf("proxyErr: got %+v, want nil", result.proxyErr)
		}
		if result.upstreamStage != "" {
			t.Fatalf("upstreamStage: got %q, want empty", result.upstreamStage)
		}
		if result.ingressBytes != int64(len(response)) {
			t.Fatalf("ingressBytes: got %d, want %d", result.ingressBytes, len(response))
		}
		if result.egressBytes != int64(len(request)) {
			t.Fatalf("egressBytes: got %d, want %d", result.egressBytes, len(request))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected tunnel relay result")
	}

	select {
	case err := <-upstreamDone:
		if err != nil {
			t.Fatalf("upstream side failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected upstream side to finish")
	}
}

func TestPrepareConnectTunnelBoundsDialTimeout(t *testing.T) {
	env := newProxyE2EEnv(t)
	setProxyE2EOutboundDialFunc(t, env, func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})

	start := time.Now()
	prepared := prepareConnectTunnel(context.Background(), tunnelDeps{
		router:      env.router,
		pool:        env.pool,
		dialTimeout: 40 * time.Millisecond,
	}, "plat", "", "example.com:443")
	if prepared.proxyErr != ErrUpstreamTimeout {
		t.Fatalf("expected ErrUpstreamTimeout, got %+v", prepared)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("dial was not bounded, took %v", elapsed)
	}
}

func TestPrepareConnectTunnelRejectsWhenDialLimiterSaturated(t *testing.T) {
	env := newProxyE2EEnv(t)
	setProxyE2EOutboundDialFunc(t, env, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		t.Fatal("dial must not run when the limiter is saturated")
		return nil, errors.New("unreachable")
	})

	limiter := NewDialLimiter(1)
	if !limiter.acquire() {
		t.Fatal("failed to occupy the only slot")
	}
	defer limiter.release()

	prepared := prepareConnectTunnel(context.Background(), tunnelDeps{
		router:      env.router,
		pool:        env.pool,
		dialTimeout: time.Second,
		limiter:     limiter,
	}, "plat", "", "example.com:443")
	if prepared.proxyErr != ErrDialSaturated {
		t.Fatalf("expected ErrDialSaturated, got %+v", prepared)
	}
}
