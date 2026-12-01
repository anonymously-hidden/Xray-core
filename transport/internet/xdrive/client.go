package xdrive

import (
	"cmp"
	"context"
	gotls "crypto/tls"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apernet/quic-go"
	"github.com/apernet/quic-go/http3"
	utls "github.com/refraction-networking/utls"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/net/cnc"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/common/utils"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/hysteria/congestion"
	"github.com/xtls/xray-core/transport/internet/splithttp"
	"github.com/xtls/xray-core/transport/internet/tls"
)

var (
	errStalled       = errors.New("the request made no progress")
	errSessionClosed = errors.New("the session is closed")
	tcpConnectionID  atomic.Uint64
)

type serviceTransport struct {
	ctx     context.Context // Owns the sockets opened by this transport.
	cancel  context.CancelFunc
	plain   *http.Transport // Plain HTTP and parallel HTTP/1 after ALPN discovery.
	h1Hosts *sync.Map       // Hosts observed negotiating HTTP/1 on the single-connection transport.
	secure  interface {
		http.RoundTripper
		CloseIdleConnections()
	}
	stall time.Duration
}

func (t *serviceTransport) IsClosed() bool { return t.ctx.Err() != nil }

func (t *serviceTransport) Close() error {
	t.cancel()
	return nil
}

func (t *serviceTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return t.roundTrip(r, func() {})
}

func (t *serviceTransport) roundTrip(r *http.Request, release func()) (*http.Response, error) {
	next := t.secure
	if r.URL.Scheme != "https" {
		next = t.plain
	} else if t.h1Hosts != nil {
		if _, known := t.h1Hosts.Load(r.URL.Host); known {
			next = t.plain
		}
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	alive, watch := t.watch(ctx, cancel)
	r = r.Clone(ctx)
	utils.TryDefaultHeadersWith(r.Header, "fetch")
	upload := func(body io.ReadCloser, err error) (io.ReadCloser, error) {
		if body != nil && body != http.NoBody {
			body = &progressBody{Reader: body, close: body.Close, alive: alive}
		}
		return body, err
	}
	r.Body, _ = upload(r.Body, nil)
	if getBody := r.GetBody; getBody != nil {
		r.GetBody = func() (io.ReadCloser, error) { return upload(getBody()) }
	}
	resp, err := next.RoundTrip(r)
	if err != nil {
		watch.Close()
		cancel(err)
		release()
		return nil, context.Cause(ctx)
	}
	if next == t.secure && t.h1Hosts != nil && resp.ProtoMajor == 1 {
		t.h1Hosts.Store(r.URL.Host, true)
	}
	alive()
	body := resp.Body
	resp.Body = &progressBody{Reader: body, alive: alive, ctx: ctx, close: sync.OnceValue(func() error {
		defer release()
		defer cancel(nil)
		defer watch.Close()
		return body.Close()
	})}
	return resp, nil
}

func (t *serviceTransport) watch(ctx context.Context, cancel context.CancelCauseFunc) (func(), *task.Periodic) {
	read, _ := ctx.Value(mediaReadKey{}).(*mediaRead)
	start := time.Now()
	var progress atomic.Int64
	watch := new(task.Periodic)
	watch.Execute = func() error {
		idle := time.Since(start) - time.Duration(progress.Load())
		left := t.stall - idle
		if read != nil && read.head != nil {
			head := 5 * time.Second
			if isClosedChan(read.head) && !read.store.cooling() {
				head -= idle
			}
			left = min(left, head)
		}
		if left <= 0 {
			cancel(errStalled)
			return errStalled
		}
		watch.Interval = left
		return ctx.Err()
	}
	watch.Start()
	return func() { progress.Store(int64(time.Since(start))) }, watch
}

func (t *serviceTransport) CloseIdleConnections() {
	t.plain.CloseIdleConnections()
	if t.secure != t.plain {
		t.secure.CloseIdleConnections()
	}
}

type progressBody struct {
	io.Reader
	alive func()
	close func() error
	ctx   context.Context // response request context; nil for uploads
}

func (b *progressBody) Read(p []byte) (int, error) {
	if b.ctx == nil {
		p = p[:min(len(p), 16<<10)] // Record progress during slow uploads.
	}
	n, err := b.Reader.Read(p)
	if n > 0 {
		b.alive()
	}
	if err != nil && err != io.EOF && b.ctx != nil && context.Cause(b.ctx) == errStalled {
		err = errStalled // HTTP/2 can surface a stall as ordinary cancellation.
	}
	return n, err
}

func (b *progressBody) Close() error { return b.close() }

func serviceDial[T any](owner context.Context, settings *internet.MemoryStreamConfig, handshake func(context.Context, net.Conn, net.Destination) (T, error)) func(context.Context, string, string) (T, error) {
	return func(ctx context.Context, network, addr string) (zero T, err error) {
		if err := owner.Err(); err != nil {
			return zero, err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer context.AfterFunc(owner, cancel)() // Both lifetimes cover the handshake.
		defer cancel()
		host, err := net.ParseDestination(network + ":" + addr)
		if err != nil {
			return zero, errors.New("bad address: ", addr).Base(err)
		}
		target := host // The front replaces the address, not the transport network or TLS name.
		if front := settings.Destination; front != nil {
			target.Address, target.Port = front.Address, cmp.Or(front.Port, host.Port)
		}
		var conn net.Conn
		switch mask := settings.FinalMask; {
		case mask == nil:
			conn, err = internet.DialSystem(ctx, target, settings.SocketSettings)
		case target.Network == net.Network_UDP:
			conn, err = mask.DialUDP(ctx, target)
		default:
			conn, err = mask.DialTCP(ctx, target)
		}
		if err != nil {
			return zero, errors.New("failed to dial to dest").Base(err)
		}
		return handshake(ctx, conn, host)
	}
}

// Browser presets supply their own ALPN. An explicit offer belongs in the real
// ClientHello; with ECH, uTLS already takes the inner offer from the config.
func setFingerprintALPN(conn *tls.UConn, protocols []string) error {
	if err := conn.BuildHandshakeState(); err != nil {
		return err
	}
	for _, ext := range conn.Extensions {
		if alpn, ok := ext.(*utls.ALPNExtension); ok {
			alpn.AlpnProtocols = protocols
			return nil
		}
	}
	conn.Extensions = append(conn.Extensions, &utls.ALPNExtension{AlpnProtocols: protocols})
	return nil
}

func newServiceClient(connCtx context.Context, h1Hosts *sync.Map, streamSettings *internet.MemoryStreamConfig, stall time.Duration, maxConns int) *http.Client {
	connCtx, cancel := context.WithCancel(connCtx)
	streamSettings = cmp.Or(streamSettings, &internet.MemoryStreamConfig{})
	tlsConfig := cmp.Or(tls.ConfigFromStreamSettings(streamSettings), &tls.Config{})
	config, _ := streamSettings.ProtocolSettings.(*Config)
	period := config.GetXmux().GetHKeepAlivePeriod()
	h3KeepAlive := time.Duration(max(period, 0)) * time.Second
	h1Only := slices.Equal(tlsConfig.NextProtocol, []string{"http/1.1"})
	fingerprint := tls.GetFingerprint(tlsConfig.Fingerprint)
	dialTCP := func(secure bool) func(context.Context, string, string) (net.Conn, error) {
		return serviceDial(connCtx, streamSettings, func(ctx context.Context, raw net.Conn, host net.Destination) (net.Conn, error) {
			closeSocket := sync.OnceValue(raw.Close)
			stop := context.AfterFunc(connCtx, func() { closeSocket() })
			conn := &ctxConn{Conn: raw, id: tcpConnectionID.Add(1), stop: stop, closeSocket: closeSocket}
			if !secure {
				return conn, nil
			}
			cfg := tlsConfig.GetTLSConfig(tls.WithDestination(host))
			var tlsConn tls.Interface
			if fingerprint != nil {
				uconn := tls.UClient(conn, cfg, fingerprint).(*tls.UConn)
				if len(tlsConfig.NextProtocol) > 0 && cfg.EncryptedClientHelloConfigList == nil && *fingerprint != utls.HelloGolang {
					if err := setFingerprintALPN(uconn, cfg.NextProtos); err != nil {
						conn.Close()
						return nil, err
					}
				}
				tlsConn = uconn
			} else {
				tlsConn = tls.Client(conn, cfg).(*tls.Conn)
			}
			ctx, cancel := context.WithTimeout(ctx, stall)
			defer cancel()
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				conn.Close()
				return nil, err
			}
			// HTTP over TLS without ALPN falls back to HTTP/1.1.
			proto := cmp.Or(tlsConn.NegotiatedProtocol(), "http/1.1")
			if (proto != "h2" && proto != "http/1.1") || (len(tlsConfig.NextProtocol) > 0 && !slices.Contains(tlsConfig.NextProtocol, proto)) {
				conn.Close()
				return nil, errors.New("unsupported TCP HTTP protocol: ", proto, " (configured ALPN: ", tlsConfig.NextProtocol, ")")
			}
			return tlsConn, nil
		})
	}
	plain := &http.Transport{
		DialContext: dialTCP(false), IdleConnTimeout: net.ConnIdleTimeout,
		MaxIdleConnsPerHost: maxConns, MaxIdleConns: maxConns, MaxConnsPerHost: maxConns,
	}
	t := &serviceTransport{ctx: connCtx, cancel: cancel, plain: plain, secure: plain, stall: stall}
	defer context.AfterFunc(connCtx, t.CloseIdleConnections)
	if !slices.Equal(tlsConfig.NextProtocol, []string{http3.NextProtoH3}) { // Mixed ALPN uses TCP.
		h2 := &http.HTTP2Config{SendPingTimeout: 1500 * time.Millisecond, PingTimeout: 2500 * time.Millisecond}
		if config.GetService() == "google-drive" || config.GetService() == "Google Drive" {
			h2.SendPingTimeout, h2.PingTimeout = 10*time.Second, driveReconnectGrace
		} else if period != 0 {
			h2.PingTimeout = 0
		}
		if period != 0 {
			h2.SendPingTimeout = h3KeepAlive
		}
		plain.DialTLSContext, plain.ForceAttemptHTTP2, plain.HTTP2 = dialTCP(true), true, h2
		if !h1Only {
			secure := plain.Clone()
			secure.MaxConnsPerHost = 1 // Discover multiplexing; explicit H1 can use parallel sockets immediately.
			t.secure, t.h1Hosts = secure, h1Hosts
		}
		return &http.Client{Transport: t}
	}
	quicParams := cmp.Or(streamSettings.QuicParams, &internet.QuicParams{}) // Empty BBR profile selects standard.
	h3 := &http3.Transport{QUICConfig: &quic.Config{
		InitialStreamReceiveWindow:     quicParams.InitStreamReceiveWindow,
		MaxStreamReceiveWindow:         quicParams.MaxStreamReceiveWindow,
		InitialConnectionReceiveWindow: quicParams.InitConnReceiveWindow,
		MaxConnectionReceiveWindow:     quicParams.MaxConnReceiveWindow,
		MaxIdleTimeout:                 time.Duration(quicParams.MaxIdleTimeout) * time.Second,
		KeepAlivePeriod:                cmp.Or(time.Duration(quicParams.KeepAlivePeriod)*time.Second, h3KeepAlive),
		MaxIncomingStreams:             quicParams.MaxIncomingStreams,
		DisablePathMTUDiscovery:        quicParams.DisablePathMtuDiscovery || (runtime.GOOS != "linux" && runtime.GOOS != "windows" && runtime.GOOS != "darwin"),
		ChromeParrot:                   !quicParams.DisableChromeParrot,
	}}

	h3.Dial = func(ctx context.Context, addr string, _ *gotls.Config, cfg *quic.Config) (*quic.Conn, error) {
		if cc := quicParams.Congestion; cc != "" && cc != congestion.TypeBBR && cc != congestion.TypeReno {
			return nil, errors.New("unsupported congestion control over h3: ", cc)
		}
		dialQUIC := serviceDial(connCtx, streamSettings, func(ctx context.Context, conn net.Conn, host net.Destination) (*quic.Conn, error) {
			if stream, ok := conn.(*cnc.Connection); ok {
				fake := &internet.FakePacketConn{Conn: stream}
				conn = &net.PacketConnWrapper{PacketConn: fake, Dest: fake.LocalAddr()}
			}
			packet, ok := conn.(*net.PacketConnWrapper)
			if !ok {
				conn.Close()
				return nil, fmt.Errorf("unexpected UDP connection type %T", conn)
			}

			gotlsConfig := tlsConfig.GetTLSConfig(tls.WithDestination(host))
			gotlsConfig.GetCertificate = nil // ChromeParrot rejects server callbacks.
			tr := &quic.Transport{Conn: packet.PacketConn, DisableGSO: quicParams.DisableGSO}
			if !quicParams.DisableChromeParrot {
				tr.ConnectionIDGenerator = quic.ZeroLengthConnectionIDGenerator{}
			}
			closers := common.ChainedClosable{packet.PacketConn, tr} // Unblock reads before closing QUIC.
			qconn, err := tr.Dial(ctx, packet.RemoteAddr(), gotlsConfig, cfg)
			if err != nil {
				closers.Close()
				return nil, err
			}
			context.AfterFunc(qconn.Context(), func() { closers.Close() })
			congestion.UseConfigured(qconn, quicParams.Congestion, quicParams.BbrProfile)
			return qconn, nil
		})
		return dialQUIC(ctx, "udp", addr)
	}
	t.secure = h3
	context.AfterFunc(connCtx, func() { h3.Close() }) // HTTP/3 owns all active QUIC connections.
	return &http.Client{Transport: t}
}

type ctxConn struct {
	net.Conn
	id          uint64 // Process-local; contains no endpoint information.
	stop        func() bool
	closeSocket func() error
}

func (c *ctxConn) Close() error {
	c.stop()
	return c.closeSocket()
}

type connPool struct {
	mu     sync.Mutex
	lanes  []connLane // One pinned manager, or one per Drive media connection.
	spread bool
	next   int
	ctx    context.Context
	Close  context.CancelFunc
}

type connLane struct {
	manager *splithttp.XmuxManager
	pending atomic.Int64 // Charged until the body closes, including across lease rotation.
}

func (p *connPool) charge(r *http.Request) (*connLane, int64) {
	if !p.spread {
		return &p.lanes[0], 0
	}
	read, _ := r.Context().Value(mediaReadKey{}).(*mediaRead)
	work := max(0, r.ContentLength) + (256 << 10)
	best := -1
	for off := range p.lanes {
		i := (p.next + off) % len(p.lanes)
		lane := &p.lanes[i]
		if len(p.lanes) > 1 && read != nil && lane == read.stalled {
			continue // A retry uses a different connection when there is one.
		}
		if best < 0 || lane.pending.Load() < p.lanes[best].pending.Load() {
			best = i
		}
	}
	p.next = (best + 1) % len(p.lanes)
	lane := &p.lanes[best]
	if read != nil && len(p.lanes) > 1 {
		read.lane, read.stalled = lane, nil
	}
	lane.pending.Add(work)
	return lane, work
}

func newConnPool(config *splithttp.XmuxConfig, conns int32, newClient func(context.Context) *http.Client) *connPool {
	ctx, cancel := context.WithCancel(context.Background())
	p := &connPool{ctx: ctx, Close: cancel, spread: conns > 0, lanes: make([]connLane, max(1, conns))}
	newConn := func() splithttp.XmuxConn { return newClient(ctx).Transport.(*serviceTransport) }
	maxConnections := config.GetMaxConnections()
	if p.spread {
		maxConnections = &splithttp.RangeConfig{From: 1, To: 1}
	}
	for i := range p.lanes {
		p.lanes[i].manager = splithttp.NewXmuxManager(splithttp.XmuxConfig{
			MaxConnections: maxConnections, MaxConcurrency: config.GetMaxConcurrency(),
			CMaxReuseTimes: config.GetCMaxReuseTimes(), HMaxRequestTimes: config.GetHMaxRequestTimes(),
			HMaxReusableSecs: config.GetHMaxReusableSecs(), HKeepAlivePeriod: config.GetHKeepAlivePeriod(),
		}, newConn)
	}
	return p
}

type sessionTransport struct {
	pool   *connPool
	client *splithttp.XmuxClient // guarded by pool.mu
	closed bool
}

func (t *sessionTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	p := t.pool
	p.mu.Lock()
	if t.closed || p.ctx.Err() != nil || r.Context().Err() != nil {
		p.mu.Unlock()
		common.Close(r.Body)
		return nil, cmp.Or[error](r.Context().Err(), errSessionClosed)
	}
	lane, work := p.charge(r)
	c := t.client // Media never pins a session lease.
	if c == nil || c.XmuxConn.IsClosed() || c.LeftRequests.Load() <= 0 || (!c.UnreusableAt.IsZero() && time.Now().After(c.UnreusableAt)) {
		if c != nil {
			c.DoneRunning()
		}
		c = lane.manager.GetXmuxClient(r.Context())
		if !p.spread {
			c.AddRunning()
			t.client = c
		}
	}
	c.LeftRequests.Add(-1)
	c.AddRunning()
	p.mu.Unlock()
	return c.XmuxConn.(*serviceTransport).roundTrip(r, func() {
		lane.pending.Add(-work)
		c.DoneRunning()
	})
}

func (t *sessionTransport) Close() {
	t.pool.mu.Lock()
	defer t.pool.mu.Unlock()
	t.closed = true
	if t.client != nil {
		t.client.DoneRunning()
		t.client = nil
	}
}
