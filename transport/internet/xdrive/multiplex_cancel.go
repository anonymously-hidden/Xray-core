package xdrive

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"github.com/xtaci/smux"
	xerrors "github.com/xtls/xray-core/common/errors"
)

type multiplexClientStream struct {
	*smux.Stream
	carrier *streamCarrier
	owner   context.Context
	peerEOF atomic.Bool
	closed  atomic.Bool
}

func (s *multiplexClientStream) Read(b []byte) (int, error) {
	n, err := s.Stream.Read(b)
	if err == io.EOF {
		s.peerEOF.Store(true)
	}
	return n, err
}

func (s *multiplexClientStream) Close() error {
	if s.closed.Swap(true) {
		return io.ErrClosedPipe
	}
	if s.peerEOF.Load() || s.carrier.IsClosed() || s.owner.Err() != nil {
		return s.Stream.Close()
	}
	// The control stream remains writable after the application's CloseWrite.
	// Close the local stream independently of publishing the abort.
	closed := make(chan error, 1)
	go func() { closed <- s.Stream.Close() }()
	err := s.carrier.abort(s.owner, s.ID())
	if err != nil && s.owner.Err() == nil && !s.carrier.IsClosed() {
		xerrors.LogDebugInner(s.owner, err, "xdrive multiplex could not abort stream ", s.ID())
	}
	return errors.Join(err, <-closed)
}

func (c *streamCarrier) abort(owner context.Context, id uint32) error {
	ctx, cancel := context.WithTimeout(owner, multiplexSetupTimeout)
	defer cancel()
	select {
	case c.abortGate <- struct{}{}:
		defer func() { <-c.abortGate }()
	case <-ctx.Done():
		return ctx.Err()
	case <-c.CloseChan():
		return io.ErrClosedPipe
	}
	var message [4]byte
	binary.BigEndian.PutUint32(message[:], id)
	deadline, _ := ctx.Deadline()
	_ = c.control.SetWriteDeadline(deadline)
	n, err := c.control.Write(message[:])
	_ = c.control.SetWriteDeadline(time.Time{})
	if err == nil && n != len(message) {
		return io.ErrShortWrite
	}
	return err
}
