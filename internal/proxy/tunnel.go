package proxy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/routing"
	M "github.com/sagernet/sing/common/metadata"
)

type tunnelDeps struct {
	router      *routing.Router
	pool        outbound.PoolAccessor
	health      HealthRecorder
	metricsSink MetricsEventSink
	bypass      *TargetBypassMatcher
	dialRetries int
	// dialTimeout bounds one upstream connect. Zero falls back to the
	// transport default so a zero-value tunnelDeps in tests stays bounded.
	dialTimeout time.Duration
	// limiter caps in-flight dials. Nil means unlimited.
	limiter *DialLimiter
}

func (d tunnelDeps) effectiveDialTimeout() time.Duration {
	if d.dialTimeout > 0 {
		return d.dialTimeout
	}
	return defaultTransportDialTimeout
}

// dialBounded takes a limiter slot, applies the dial deadline, and releases the
// slot on every return path. The slot only covers the connect, not the
// subsequent tunnel pump.
func (d tunnelDeps) dialBounded(ctx context.Context, dial func(context.Context) (net.Conn, error)) (net.Conn, error) {
	if !d.limiter.acquire() {
		return nil, errDialSaturated
	}
	defer d.limiter.release()
	dialCtx, cancel := context.WithTimeout(ctx, d.effectiveDialTimeout())
	defer cancel()
	return dial(dialCtx)
}

type preparedTunnel struct {
	upstreamConn net.Conn
	recordResult func(ok bool, err error, clientSide bool)
}

type tunnelPrepareResult struct {
	route         routing.RouteResult
	relay         node.RelayInfo
	session       *preparedTunnel
	proxyErr      *ProxyError
	upstreamStage string
	upstreamErr   error
	canceled      bool
}

type tunnelRelayResult struct {
	ingressBytes  int64
	egressBytes   int64
	netOK         bool
	proxyErr      *ProxyError
	upstreamStage string
	upstreamErr   error
	// clientSide reports that the failure came from the client side
	// (client read/write aborted), so node health must not be penalised.
	clientSide bool
}

type tunnelPumpOptions struct {
	requireBidirectionalTraffic bool
	onFirstIngressByte          func()
	// firstByteTimeout aborts a tunnel that has forwarded client bytes but
	// received no upstream bytes within the timeout. Zero disables it.
	firstByteTimeout time.Duration
}

var errTunnelFirstByteTimeout = errors.New("no upstream bytes after client data")

// tunnelStallGuard closes a tunnel once client data has been forwarded and the
// upstream side stays silent for too long. Idle tunnels (no client data) are
// left alone so long-lived sessions are not penalised.
type tunnelStallGuard struct {
	timeout   time.Duration
	closeBoth func()

	mu          sync.Mutex
	started     bool
	ingressSeen bool
	timedOut    bool
	timer       *time.Timer
}

func newTunnelStallGuard(timeout time.Duration, closeBoth func()) *tunnelStallGuard {
	if timeout <= 0 {
		return nil
	}
	return &tunnelStallGuard{timeout: timeout, closeBoth: closeBoth}
}

func (g *tunnelStallGuard) onEgress(n int) {
	if g == nil || n <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.started || g.ingressSeen || g.timedOut {
		return
	}
	g.started = true
	g.timer = time.AfterFunc(g.timeout, g.fire)
}

func (g *tunnelStallGuard) onIngress(n int) {
	if g == nil || n <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ingressSeen {
		return
	}
	g.ingressSeen = true
	if g.timer != nil {
		g.timer.Stop()
	}
}

func (g *tunnelStallGuard) fire() {
	g.mu.Lock()
	if g.ingressSeen || g.timedOut {
		g.mu.Unlock()
		return
	}
	g.timedOut = true
	g.mu.Unlock()
	g.closeBoth()
}

func (g *tunnelStallGuard) stop() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.timer != nil {
		g.timer.Stop()
	}
	g.mu.Unlock()
}

func (g *tunnelStallGuard) didTimeout() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.timedOut
}

type readObserver struct {
	reader  io.Reader
	observe func(int)
}

func (r *readObserver) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 && r.observe != nil {
		r.observe(n)
	}
	return n, err
}

// writeErrorRecorder remembers whether an io.Copy failure came from the
// destination write (upstream/client) rather than the source read. This is how
// Envoy-style UF/UC vs DC/DR attribution is done locally.
type writeErrorRecorder struct {
	writer io.Writer
	err    error
}

func (w *writeErrorRecorder) Write(p []byte) (int, error) {
	n, err := w.writer.Write(p)
	if err != nil {
		w.err = err
	} else if n < len(p) {
		w.err = io.ErrShortWrite
	}
	return n, err
}

type firstByteReader struct {
	reader      io.Reader
	onFirstByte func()
	once        sync.Once
}

func (r *firstByteReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 && r.onFirstByte != nil {
		r.once.Do(r.onFirstByte)
	}
	return n, err
}

func prepareConnectTunnel(
	ctx context.Context,
	deps tunnelDeps,
	platformName string,
	account string,
	target string,
) tunnelPrepareResult {
	if deps.bypass != nil && deps.bypass.ShouldBypass(target) {
		return prepareDirectConnectTunnel(ctx, deps, target)
	}

	domain := netutil.ExtractDomain(target)
	retries := deps.dialRetries
	if retries < 0 {
		retries = 0
	}
	exclude := make(map[node.Hash]struct{}, retries+1)
	var lastFailure tunnelPrepareResult

	for attempt := 0; attempt <= retries; attempt++ {
		routed, routeErr := resolveRoutedOutbound(deps.router, deps.pool, platformName, account, target, exclude)
		if routeErr != nil {
			if attempt == 0 {
				return tunnelPrepareResult{proxyErr: routeErr}
			}
			// No further candidate: keep the real dial error instead of
			// reporting a misleading NO_AVAILABLE_NODES.
			break
		}

		if deps.health != nil {
			go recordLatencyForVersion(deps.health, routed.Route.NodeHash, routed.Route.NodeVersion, domain, nil)
		}

		rawConn, err := deps.dialBounded(ctx, func(dialCtx context.Context) (net.Conn, error) {
			return routed.Outbound.DialContext(dialCtx, "tcp", M.ParseSocksaddr(target))
		})
		if err != nil {
			if errors.Is(err, errDialSaturated) {
				return tunnelPrepareResult{proxyErr: ErrDialSaturated}
			}
			proxyErr := classifyConnectError(err)
			if proxyErr == nil {
				return tunnelPrepareResult{
					route:    routed.Route,
					canceled: true,
				}
			}
			if deps.health != nil {
				recordPassiveFailureAsync(deps.health, routed.Route, err, node.RelayInfo{})
			}
			lastFailure = tunnelPrepareResult{
				route:         routed.Route,
				proxyErr:      proxyErr,
				upstreamStage: "connect_dial",
				upstreamErr:   err,
			}
			exclude[routed.Route.NodeHash] = struct{}{}
			continue
		}

		return prepareDialedTunnel(deps, routed, rawConn, domain)
	}
	return lastFailure
}

func prepareDialedTunnel(
	deps tunnelDeps,
	routed routedOutbound,
	rawConn net.Conn,
	domain string,
) tunnelPrepareResult {
	relayInfo := node.RelayInfoFromConn(rawConn)
	recordResult := func(ok bool, err error, clientSide bool) {
		if deps.health == nil {
			return
		}
		if ok {
			recordPassiveResultAsync(deps.health, routed.Route, true, relayInfo)
			return
		}
		// Client-side aborts (client closed/reset its side) are not node
		// failures and must not trip the circuit breaker.
		if clientSide {
			return
		}
		recordPassiveFailureAsync(deps.health, routed.Route, relayInfo.WrapError(err), relayInfo)
	}

	var upstreamBase net.Conn = rawConn
	if deps.metricsSink != nil {
		deps.metricsSink.OnConnectionLifecycle(ConnectionOutbound, ConnectionOpen)
		upstreamBase = newCountingConn(rawConn, deps.metricsSink)
	}

	upstreamConn := newTLSLatencyConn(upstreamBase, func(latency time.Duration) {
		if deps.health != nil {
			recordLatencyForVersion(deps.health, routed.Route.NodeHash, routed.Route.NodeVersion, domain, &latency)
		}
	})

	return tunnelPrepareResult{
		route: routed.Route,
		relay: relayInfo,
		session: &preparedTunnel{
			upstreamConn: upstreamConn,
			recordResult: recordResult,
		},
	}
}

func prepareDirectConnectTunnel(ctx context.Context, deps tunnelDeps, target string) tunnelPrepareResult {
	rawConn, err := deps.dialBounded(ctx, func(dialCtx context.Context) (net.Conn, error) {
		dialer := &net.Dialer{Timeout: deps.effectiveDialTimeout(), KeepAlive: 30 * time.Second}
		return dialer.DialContext(dialCtx, "tcp", target)
	})
	if err != nil {
		proxyErr := classifyConnectError(err)
		if proxyErr == nil {
			return tunnelPrepareResult{canceled: true}
		}
		return tunnelPrepareResult{
			proxyErr:      proxyErr,
			upstreamStage: "connect_direct_dial",
			upstreamErr:   err,
		}
	}

	var upstreamConn net.Conn = rawConn
	if deps.metricsSink != nil {
		deps.metricsSink.OnConnectionLifecycle(ConnectionOutbound, ConnectionOpen)
		upstreamConn = newCountingConn(rawConn, deps.metricsSink)
	}
	return tunnelPrepareResult{
		session: &preparedTunnel{
			upstreamConn: upstreamConn,
			recordResult: func(bool, error, bool) {},
		},
	}
}

func pumpPreparedTunnel(
	clientConn net.Conn,
	clientReader *bufio.Reader,
	session *preparedTunnel,
	opts tunnelPumpOptions,
) tunnelRelayResult {
	clientToUpstream, err := makeTunnelClientReader(clientConn, clientReader)
	if err != nil {
		if session != nil && session.upstreamConn != nil {
			_ = session.upstreamConn.Close()
		}
		if clientConn != nil {
			_ = clientConn.Close()
		}
		return tunnelRelayResult{
			proxyErr:      ErrUpstreamRequestFailed,
			upstreamStage: "connect_client_prefetch_drain",
			upstreamErr:   err,
		}
	}
	return pumpPreparedTunnelReader(clientConn, clientToUpstream, session, opts)
}

func pumpPreparedTunnelReader(
	clientConn net.Conn,
	clientToUpstream io.Reader,
	session *preparedTunnel,
	opts tunnelPumpOptions,
) tunnelRelayResult {
	if clientConn == nil || clientToUpstream == nil || session == nil || session.upstreamConn == nil {
		return tunnelRelayResult{}
	}

	var closeBothOnce sync.Once
	closeBoth := func() {
		closeBothOnce.Do(func() {
			_ = clientConn.Close()
			_ = session.upstreamConn.Close()
		})
	}
	guard := newTunnelStallGuard(opts.firstByteTimeout, closeBoth)
	defer guard.stop()

	ingressBytesCh := make(chan tunnelCopyResult, 1)
	egressBytesCh := make(chan tunnelCopyResult, 1)
	go func() {
		var clientReader io.Reader = clientToUpstream
		if guard != nil {
			clientReader = &readObserver{reader: clientReader, observe: guard.onEgress}
		}
		upstreamWriter := &writeErrorRecorder{writer: session.upstreamConn}
		n, copyErr := io.Copy(upstreamWriter, clientReader)
		if !isBenignTunnelCopyError(copyErr) || !closeWriteConn(session.upstreamConn) {
			closeBoth()
		}
		egressBytesCh <- tunnelCopyResult{n: n, err: copyErr, writeErr: upstreamWriter.err}
	}()
	go func() {
		var upstreamReader io.Reader = session.upstreamConn
		if guard != nil {
			upstreamReader = &readObserver{reader: upstreamReader, observe: guard.onIngress}
		}
		if opts.onFirstIngressByte != nil {
			// 隧道首字耗时以目标站点返回的第一批字节为准，而不是 CONNECT/SOCKS 握手完成。
			upstreamReader = &firstByteReader{reader: upstreamReader, onFirstByte: opts.onFirstIngressByte}
		}
		clientWriter := &writeErrorRecorder{writer: clientConn}
		n, copyErr := io.Copy(clientWriter, upstreamReader)
		if !isBenignTunnelCopyError(copyErr) || !closeWriteConn(clientConn) {
			closeBoth()
		}
		ingressBytesCh <- tunnelCopyResult{n: n, err: copyErr, writeErr: clientWriter.err}
	}()

	ingressResult := <-ingressBytesCh
	egressResult := <-egressBytesCh
	closeBoth()

	if guard.didTimeout() {
		return tunnelRelayResult{
			ingressBytes:  ingressResult.n,
			egressBytes:   egressResult.n,
			netOK:         false,
			proxyErr:      ErrUpstreamRequestFailed,
			upstreamStage: "connect_no_ingress_traffic",
			upstreamErr:   errTunnelFirstByteTimeout,
		}
	}

	return classifyTunnelCopy(ingressResult, egressResult, opts.requireBidirectionalTraffic)
}

type tunnelCopyResult struct {
	n        int64
	err      error
	writeErr error
}

func classifyTunnelCopy(ingressResult, egressResult tunnelCopyResult, requireBidirectionalTraffic bool) tunnelRelayResult {
	ingressErrBenign := isBenignTunnelCopyError(ingressResult.err)
	egressErrBenign := isBenignTunnelCopyError(egressResult.err)
	// A client-side TCP reset after the upstream response has already started is
	// a shutdown artifact, not an upstream failure. This commonly happens when a
	// tunnel client exits immediately after consuming the response.
	if !egressErrBenign && ingressResult.n > 0 && egressResult.writeErr == nil && isClientReadResetError(egressResult.err) {
		egressErrBenign = true
	}

	result := tunnelRelayResult{
		ingressBytes: ingressResult.n,
		egressBytes:  egressResult.n,
		netOK:        true,
	}
	switch {
	case !ingressErrBenign:
		result.netOK = false
		result.upstreamErr = ingressResult.err
		result.upstreamStage = "connect_upstream_to_client_copy"
		if ingressResult.writeErr != nil {
			// Writing the upstream stream to the client failed: downstream
			// abort, not an upstream node failure.
			result.clientSide = true
			result.proxyErr = ErrClientDisconnected
		} else {
			result.proxyErr = tunnelCopyError(ingressResult.err)
		}
	case !egressErrBenign:
		result.netOK = false
		result.upstreamErr = egressResult.err
		result.upstreamStage = "connect_client_to_upstream_copy"
		if egressResult.writeErr == nil {
			// Reading the client stream failed: downstream abort, not an
			// upstream node failure.
			result.clientSide = true
			result.proxyErr = ErrClientDisconnected
		} else {
			result.proxyErr = tunnelCopyError(egressResult.err)
		}
	case requireBidirectionalTraffic && (ingressResult.n == 0 || egressResult.n == 0):
		result.netOK = false
		result.proxyErr = ErrUpstreamRequestFailed
		switch {
		case ingressResult.n == 0 && egressResult.n == 0:
			result.upstreamStage = "connect_zero_traffic"
		case ingressResult.n == 0:
			result.upstreamStage = "connect_no_ingress_traffic"
		default:
			result.upstreamStage = "connect_no_egress_traffic"
		}
	}
	return result
}

func closeWriteConn(conn net.Conn) bool {
	return closeWriteErr(conn) == nil
}

// makeTunnelClientReader returns a reader for client->upstream copy that
// preserves any bytes already buffered by a protocol reader before tunneling.
func makeTunnelClientReader(clientConn net.Conn, buffered *bufio.Reader) (io.Reader, error) {
	if buffered == nil {
		return clientConn, nil
	}
	n := buffered.Buffered()
	if n == 0 {
		return clientConn, nil
	}
	prefetched := make([]byte, n)
	if _, err := io.ReadFull(buffered, prefetched); err != nil {
		return nil, err
	}
	return io.MultiReader(bytes.NewReader(prefetched), clientConn), nil
}

func tunnelCopyError(err error) *ProxyError {
	if errors.Is(err, routing.ErrNoAvailableRelay) {
		return ErrNoAvailableRelay
	}
	return ErrUpstreamRequestFailed
}
