package xdrive

import (
	"context"
	"encoding/binary"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtaci/smux"
	"github.com/xtls/xray-core/common/errors"
)

const multiplexDataLimit = 128

type multiplexInboundStreams struct {
	mu      sync.Mutex
	streams map[uint32]*multiplexInboundStream
	aborts  sync.WaitGroup
	lastID  uint32
	updated chan struct{}
}

type multiplexInboundStream struct {
	*smux.Stream
	owner  *multiplexInboundStreams
	ctx    context.Context
	cancel context.CancelFunc
	closed atomic.Bool
}

func (s *multiplexInboundStream) XDriveAbortContext() context.Context { return s.ctx }

func (s *multiplexInboundStream) Close() error {
	if !s.startClose() {
		return io.ErrClosedPipe
	}
	return s.finishClose()
}

func (s *multiplexInboundStream) startClose() bool {
	if s.closed.Swap(true) {
		return false
	}
	s.cancel()
	return true
}

func (s *multiplexInboundStream) finishClose() error {
	err := s.Stream.Close()
	s.owner.mu.Lock()
	delete(s.owner.streams, s.ID())
	s.owner.mu.Unlock()
	return err
}

func (m *multiplexInboundStreams) register(ctx context.Context, stream *smux.Stream) (*multiplexInboundStream, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if stream.ID() <= m.lastID {
		return nil, false
	}
	m.lastID = stream.ID()
	select {
	case m.updated <- struct{}{}:
	default:
	}
	if len(m.streams) >= multiplexDataLimit {
		return nil, true
	}
	ctx, cancel := context.WithCancel(ctx)
	tracked := &multiplexInboundStream{Stream: stream, owner: m, ctx: ctx, cancel: cancel}
	m.streams[stream.ID()] = tracked
	return tracked, true
}

func (m *multiplexInboundStreams) readAborts(ctx context.Context, control *smux.Stream) {
	var message [4]byte
	for ctx.Err() == nil {
		if _, err := io.ReadFull(control, message[:]); err != nil {
			return
		}
		id := binary.BigEndian.Uint32(message[:])
		// The SYN precedes the abort on the wire, but AcceptStream may not
		// have registered the target by the time the control reader runs.
		wait, cancel := context.WithTimeout(ctx, multiplexSetupTimeout)
		target := m.find(wait, id)
		cancel()
		if target != nil && target.startClose() {
			errors.LogDebug(ctx, "xdrive multiplex abort stream ", id)
			// The canceled stream retains its registry slot until FIN is sent.
			// A delayed FIN must not stop subsequent aborts from reaching their targets.
			m.aborts.Go(func() { _ = target.finishClose() })
		}
	}
}

func (m *multiplexInboundStreams) find(ctx context.Context, id uint32) *multiplexInboundStream {
	for {
		m.mu.Lock()
		if id <= m.lastID {
			stream := m.streams[id]
			m.mu.Unlock()
			return stream
		}
		m.mu.Unlock()
		select {
		case <-m.updated:
		case <-ctx.Done():
			return nil
		}
	}
}

func (l *Listener) acceptMultiplex(conn *Conn) {
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(multiplexSetupTimeout))
	var preface [len(multiplexPreface)]byte
	if _, err := io.ReadFull(conn, preface[:]); err != nil || string(preface[:]) != multiplexPreface {
		conn.fail(errors.New("invalid XDrive multiplex preface"))
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	mux, err := smux.Server(conn, multiplexConfig())
	if err != nil {
		return
	}
	_ = mux.SetDeadline(time.Now().Add(multiplexSetupTimeout))
	control, err := mux.AcceptStream()
	_ = mux.SetDeadline(time.Time{})
	if err != nil {
		_ = mux.Close()
		return
	}
	ctx, cancel := context.WithCancel(l.ctx)
	registry := &multiplexInboundStreams{streams: make(map[uint32]*multiplexInboundStream), lastID: control.ID(), updated: make(chan struct{}, 1)}
	controlDone := make(chan struct{})
	go func() {
		defer close(controlDone)
		registry.readAborts(ctx, control)
		cancel()
		_ = mux.Close()
	}()
	defer func() {
		cancel()
		_ = mux.Close()
		<-controlDone
		registry.aborts.Wait()
	}()
	for {
		stream, err := mux.AcceptStream()
		if err != nil {
			return
		}
		tracked, ordered := registry.register(ctx, stream)
		if !ordered {
			conn.fail(errors.New("unexpected XDrive multiplex stream order"))
			return
		}
		if tracked == nil {
			_ = stream.Close()
			continue
		}
		l.addConn(tracked)
	}
}
