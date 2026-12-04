package xdrive

import (
	"context"
	stderrors "errors"
	"io"
	"sync"
	"time"

	"github.com/xtaci/smux"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

const (
	multiplexPreface      = "XDMUX02\n"
	multiplexSetupTimeout = 15 * time.Second
)

// MultiplexEnabled reports whether the parsed settings opt in to XDrive's TCP-only mux.
func MultiplexEnabled(settings any) bool {
	cfg, ok := settings.(*Config)
	return ok && cfg.GetMultiplex()
}

func multiplexConfig() *smux.Config {
	cfg := smux.DefaultConfig()
	// XDrive already applies flow control to the carrier. SMUX v1 avoids per-stream credit updates.
	cfg.Version = 1
	cfg.MaxFrameSize = 16 << 10
	cfg.MaxStreamBuffer = 4 << 20
	cfg.MaxReceiveBuffer = 8 << 20
	cfg.KeepAliveInterval = 30 * time.Second
	cfg.KeepAliveTimeout = 2 * time.Minute
	return cfg
}

// MultiplexClient owns the physical carriers for one outbound and its TCP streams.
type MultiplexClient struct {
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	lanes  [2]multiplexLane
}

type multiplexLane struct {
	opening chan struct{}
	mux     *streamCarrier
}

type streamCarrier struct {
	*smux.Session
	raw       stat.Connection
	control   *smux.Stream
	openMu    sync.Mutex
	abortGate chan struct{}
	streams   map[*multiplexTrackedStream]struct{} // protected by the owning MultiplexClient.mu
	warmOnce  sync.Once
}

func abortStreamConn(conn stat.Connection) {
	if raw, ok := conn.(*Conn); ok {
		raw.fail(nil)
	}
	_ = conn.Close()
}

func NewMultiplexClient() *MultiplexClient {
	ctx, cancel := context.WithCancel(context.Background())
	return &MultiplexClient{ctx: ctx, cancel: cancel}
}

func (p *MultiplexClient) Dial(ctx context.Context, dest net.Destination, cfg *internet.MemoryStreamConfig) (stat.Connection, error) {
	settings, _ := cfg.ProtocolSettings.(*Config)
	split := settings.GetMultiplexSplit()
	auto := split == "lazy" || split == "warm" || split == "eager"
	lane := 0
	var busy [2]int
	if auto {
		lane, busy = p.chooseLane(time.Now())
	}
	carrier, err := p.session(ctx, dest, cfg, lane)
	var stream *smux.Stream
	if err == nil {
		stream, err = p.openOnCarrier(ctx, carrier, lane)
	}
	if err != nil && auto && ctx.Err() == nil && p.ctx.Err() == nil {
		other := 1 - lane
		p.mu.Lock()
		fallback := p.lanes[other].mux
		p.mu.Unlock()
		if fallback != nil && !fallback.IsClosed() {
			var fallbackErr error
			stream, fallbackErr = p.openOnCarrier(ctx, fallback, other)
			if fallbackErr == nil {
				errors.LogDebugInner(ctx, err, "xdrive multiplex using existing fallback lane ", other+1)
				carrier, lane, err = fallback, other, nil
			} else {
				err = stderrors.Join(err, fallbackErr)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = stream.Close()
		return nil, err
	}
	var sourcePort net.Port
	if inbound := session.InboundFromContext(ctx); inbound != nil {
		sourcePort = inbound.Source.Port
	}
	errors.LogDebug(ctx, "xdrive multiplex opened stream ", stream.ID(), " lane ", lane+1,
		" source port ", sourcePort, " busy ", busy[0], "/", busy[1])
	conn := &multiplexClientStream{Stream: stream, carrier: carrier, owner: p.ctx}
	if !auto {
		return conn, nil
	}
	tracked := &multiplexTrackedStream{Connection: conn, pool: p, carrier: carrier}
	tracked.onBulk = func() {
		errors.LogDebug(ctx, "xdrive multiplex observed bulk stream ", stream.ID(), " lane ", lane+1,
			" source port ", sourcePort)
		if split == "warm" && lane == 0 {
			p.warmStandby(ctx, dest, cfg, carrier)
		}
	}
	p.mu.Lock()
	if carrier.streams == nil {
		carrier.streams = make(map[*multiplexTrackedStream]struct{})
	}
	carrier.streams[tracked] = struct{}{}
	p.mu.Unlock()
	if split == "eager" && lane == 0 {
		p.warmStandby(ctx, dest, cfg, carrier)
	}
	return tracked, nil
}

func (p *MultiplexClient) warmStandby(ctx context.Context, dest net.Destination, cfg *internet.MemoryStreamConfig, carrier *streamCarrier) {
	carrier.warmOnce.Do(func() {
		go func() {
			warmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), multiplexSetupTimeout)
			defer cancel()
			_, err := p.session(warmCtx, dest, cfg, 1)
			if err != nil {
				errors.LogDebugInner(warmCtx, err, "xdrive multiplex standby lane could not open")
			} else {
				errors.LogDebug(warmCtx, "xdrive multiplex standby lane ready for local stream opens")
			}
		}()
	})
}

func (p *MultiplexClient) openOnCarrier(ctx context.Context, carrier *streamCarrier, lane int) (*smux.Stream, error) {
	stream, err := openStream(ctx, p.ctx, func() (*smux.Stream, error) {
		// Keep SYN order identical to stream ID order for the peer's abort reader.
		carrier.openMu.Lock()
		defer carrier.openMu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := p.ctx.Err(); err != nil {
			return nil, err
		}
		return carrier.OpenStream()
	})
	if err == nil || ctx.Err() != nil || p.ctx.Err() != nil || err == smux.ErrTimeout {
		return stream, err
	}
	p.mu.Lock()
	if p.lanes[lane].mux == carrier {
		p.lanes[lane].mux = nil
	}
	p.mu.Unlock()
	abortStreamConn(carrier.raw)
	_ = carrier.Close()
	return nil, err
}

func openStream(ctx, owner context.Context, open func() (*smux.Stream, error)) (*smux.Stream, error) {
	type result struct {
		stream *smux.Stream
		err    error
	}
	completed := make(chan result)
	go func() {
		stream, err := open()
		select {
		case completed <- result{stream, err}:
			return
		case <-ctx.Done():
		case <-owner.Done():
		}
		if stream != nil {
			_ = stream.Close()
		}
	}()
	select {
	case outcome := <-completed:
		return outcome.stream, outcome.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-owner.Done():
		return nil, io.ErrClosedPipe
	}
}

func (p *MultiplexClient) session(ctx context.Context, dest net.Destination, cfg *internet.MemoryStreamConfig, index int) (*streamCarrier, error) {
	lane := &p.lanes[index]
	for {
		p.mu.Lock()
		if p.ctx.Err() != nil || ctx.Err() != nil {
			p.mu.Unlock()
			return nil, io.ErrClosedPipe
		}
		if lane.mux != nil && !lane.mux.IsClosed() {
			mux := lane.mux
			p.mu.Unlock()
			return mux, nil
		}
		if pending := lane.opening; pending != nil {
			p.mu.Unlock()
			select {
			case <-pending:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-p.ctx.Done():
				return nil, io.ErrClosedPipe
			}
		}
		lane.opening = make(chan struct{})
		p.mu.Unlock()

		dialCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(p.ctx, cancel)
		mux, err := dialMultiplex(dialCtx, dest, cfg)
		stop()
		cancel()

		p.mu.Lock()
		lane.mux = mux
		close(lane.opening)
		lane.opening = nil
		p.mu.Unlock()
		return mux, err
	}
}

func dialMultiplex(ctx context.Context, dest net.Destination, cfg *internet.MemoryStreamConfig) (*streamCarrier, error) {
	conn, err := internet.Dial(ctx, dest, cfg)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(multiplexSetupTimeout)
	if until, ok := ctx.Deadline(); ok && until.Before(deadline) {
		deadline = until
	}
	_ = conn.SetWriteDeadline(deadline)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetWriteDeadline(time.Now())
		close(done)
	})
	_, err = io.WriteString(conn, multiplexPreface)
	if !stop() {
		<-done
	}
	_ = conn.SetWriteDeadline(time.Time{})
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		abortStreamConn(conn)
		return nil, err
	}
	mux, err := smux.Client(conn, multiplexConfig())
	if err != nil {
		abortStreamConn(conn)
		return nil, err
	}
	control, err := openStream(ctx, ctx, mux.OpenStream)
	if err != nil {
		abortStreamConn(conn)
		_ = mux.Close()
		return nil, err
	}
	return &streamCarrier{Session: mux, raw: conn, control: control, abortGate: make(chan struct{}, 1)}, nil
}

func (p *MultiplexClient) Close() error {
	p.cancel()
	var wg sync.WaitGroup
	var result [2]error
	for i := range p.lanes {
		wg.Go(func() {
			lane := &p.lanes[i]
			p.mu.Lock()
			pending := lane.opening
			p.mu.Unlock()
			if pending != nil {
				<-pending
			}
			p.mu.Lock()
			mux := lane.mux
			lane.mux = nil
			p.mu.Unlock()
			if mux != nil && !mux.IsClosed() {
				result[i] = mux.Close()
			}
		})
	}
	wg.Wait()
	return stderrors.Join(result[:]...)
}
