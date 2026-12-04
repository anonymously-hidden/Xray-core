package xdrive

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/transport/internet/stat"
)

const (
	multiplexBulkWindow = 4 * time.Second
	multiplexBulkIdle   = 8 * time.Second
	multiplexBulkBytes  = 128 << 10
)

func (p *MultiplexClient) chooseLane(now time.Time) (int, [2]int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var heavy, open [2]int
	for i, lane := range p.lanes {
		if lane.mux == nil || lane.mux.IsClosed() {
			continue
		}
		open[i] = len(lane.mux.streams)
		for stream := range lane.mux.streams {
			if until := stream.bulkUntil.Load(); until != nil && now.Before(*until) {
				heavy[i]++
			}
		}
	}
	if heavy[1] < heavy[0] || heavy[0] > 0 && heavy[0] == heavy[1] && open[1] < open[0] {
		return 1, heavy
	}
	return 0, heavy
}

// An open stream keeps its lane. Only an observed burst influences later dials.
type multiplexTrackedStream struct {
	stat.Connection
	pool      *MultiplexClient
	carrier   *streamCarrier
	bulkUntil atomic.Pointer[time.Time]
	closed    atomic.Bool
	mu        sync.Mutex
	started   time.Time
	observed  int
	onBulk    func()
}

func (s *multiplexTrackedStream) Read(b []byte) (int, error) {
	n, err := s.Connection.Read(b)
	s.observe(n, time.Now())
	return n, err
}

func (s *multiplexTrackedStream) Write(b []byte) (int, error) {
	n, err := s.Connection.Write(b)
	s.observe(n, time.Now())
	return n, err
}

func (s *multiplexTrackedStream) observe(n int, now time.Time) {
	if n == 0 || s.closed.Load() {
		return
	}
	s.mu.Lock()
	if now.Sub(s.started) >= multiplexBulkWindow {
		s.started, s.observed = now, 0
	}
	s.observed += n
	becameBulk := false
	if s.observed >= multiplexBulkBytes {
		until := s.bulkUntil.Load()
		becameBulk = until == nil || !now.Before(*until)
		if becameBulk || now.Add(multiplexBulkIdle).Sub(*until) >= time.Second {
			s.bulkUntil.Store(new(now.Add(multiplexBulkIdle)))
		}
	}
	s.mu.Unlock()
	if becameBulk && s.onBulk != nil && !s.closed.Load() {
		s.onBulk()
	}
}

func (s *multiplexTrackedStream) CloseWrite() error {
	return s.Connection.(interface{ CloseWrite() error }).CloseWrite()
}

func (s *multiplexTrackedStream) Close() error {
	s.closed.Store(true)
	s.pool.mu.Lock()
	delete(s.carrier.streams, s)
	s.pool.mu.Unlock()
	return s.Connection.Close()
}
