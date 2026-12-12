package multiplex

import (
	"cmp"
	"context"
	"crypto/rand"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/session"
)

const (
	xtcpLaneFast             = 0
	xtcpLaneBulk             = 1
	xtcpMaxFramePayload      = 65535
	xtcpPendingEntryOverhead = 64
	xtcpServerIdleTimeout    = 60 * time.Second
)

var errXTCPReorderOverflow = errors.New("XTCP reorder buffer overflow")

// XTCPPolicy configures dual-lane multipath TCP striping for a multiplex outbound.
type XTCPPolicy struct {
	Enabled         bool
	FastThreshold   int
	BurstThreshold  int
	BurstWindow     time.Duration
	MaxReorderBytes int64
}

func DefaultXTCPPolicy() XTCPPolicy {
	return XTCPPolicy{
		Enabled:         true,
		FastThreshold:   15 << 10,
		BurstThreshold:  64 << 10,
		BurstWindow:     200 * time.Millisecond,
		MaxReorderBytes: 4 << 20,
	}
}

func posOr[T cmp.Ordered](v, def T) T {
	var zero T
	if v <= zero {
		return def
	}
	return v
}

func normalizeXTCPPolicy(p XTCPPolicy) XTCPPolicy {
	def := DefaultXTCPPolicy()
	p.FastThreshold = posOr(p.FastThreshold, def.FastThreshold)
	p.BurstThreshold = posOr(p.BurstThreshold, def.BurstThreshold)
	p.BurstWindow = posOr(p.BurstWindow, def.BurstWindow)
	p.MaxReorderBytes = posOr(p.MaxReorderBytes, def.MaxReorderBytes)
	return p
}

var (
	xtcpPoliciesMu sync.RWMutex
	xtcpPolicies   = make(map[string]XTCPPolicy)
)

func RegisterXTCPPolicy(tag string, p XTCPPolicy) {
	if tag == "" {
		return
	}
	xtcpPoliciesMu.Lock()
	xtcpPolicies[tag] = p
	xtcpPoliciesMu.Unlock()
}

func UnregisterXTCPPolicy(tag string) {
	if tag == "" {
		return
	}
	xtcpPoliciesMu.Lock()
	delete(xtcpPolicies, tag)
	xtcpPoliciesMu.Unlock()
}

func LookupXTCPPolicy(tag string) XTCPPolicy {
	if tag == "" {
		return XTCPPolicy{}
	}
	xtcpPoliciesMu.RLock()
	p := xtcpPolicies[tag]
	xtcpPoliciesMu.RUnlock()
	return p
}

func xtcpLaneIdx(isBulk bool) int {
	if isBulk {
		return xtcpLaneBulk
	}
	return xtcpLaneFast
}

type xtcpLaneClassifier struct {
	fastThreshold  int
	burstThreshold int
	burstWindow    time.Duration
	windowStart    time.Time
	burstBytes     int
}

func newXTCPLaneClassifier(p XTCPPolicy) xtcpLaneClassifier {
	p = normalizeXTCPPolicy(p)
	return xtcpLaneClassifier{
		fastThreshold:  p.FastThreshold,
		burstThreshold: p.BurstThreshold,
		burstWindow:    p.BurstWindow,
	}
}

func (c *xtcpLaneClassifier) classify(now time.Time, n int) bool {
	if c.windowStart.IsZero() || now.Sub(c.windowStart) > c.burstWindow {
		c.windowStart = now
		c.burstBytes = 0
	}
	c.burstBytes += n
	return n > c.fastThreshold || c.burstBytes > c.burstThreshold
}

type xtcpReorder struct {
	nextSeq          uint64
	pending          map[uint64]buf.MultiBuffer
	endSeq           uint64
	hasEnd           bool
	closed           bool
	bufferedBytes    int64
	maxBufferedBytes int64
}

func newXTCPReorder(maxBytes int64) *xtcpReorder {
	return &xtcpReorder{
		pending:          make(map[uint64]buf.MultiBuffer),
		maxBufferedBytes: posOr(maxBytes, DefaultXTCPPolicy().MaxReorderBytes),
	}
}

func appendNonEmpty(dst []buf.MultiBuffer, mb buf.MultiBuffer) []buf.MultiBuffer {
	if !mb.IsEmpty() {
		return append(dst, mb)
	}
	buf.ReleaseMulti(mb)
	return dst
}

func (r *xtcpReorder) Push(seq uint64, mb buf.MultiBuffer, isEnd bool) (ready []buf.MultiBuffer, eof bool, err error) {
	if r.closed {
		buf.ReleaseMulti(mb)
		return nil, false, io.ErrClosedPipe
	}
	if seq < r.nextSeq {
		buf.ReleaseMulti(mb)
		return nil, false, nil
	}
	if isEnd && (!r.hasEnd || seq < r.endSeq) {
		r.endSeq = seq
		r.hasEnd = true
	}
	if r.hasEnd && seq > r.endSeq {
		buf.ReleaseMulti(mb)
		return nil, false, nil
	}
	if seq == r.nextSeq {
		ready = appendNonEmpty(ready, mb)
		r.nextSeq++
		if isEnd || (r.hasEnd && seq == r.endSeq) {
			eof = true
		} else {
			for {
				p, ok := r.pending[r.nextSeq]
				if ok {
					delete(r.pending, r.nextSeq)
					r.bufferedBytes -= int64(p.Len()) + xtcpPendingEntryOverhead
					ready = appendNonEmpty(ready, p)
				}
				if r.hasEnd && r.nextSeq == r.endSeq {
					r.nextSeq++
					eof = true
					break
				}
				if !ok {
					break
				}
				r.nextSeq++
			}
		}
		if eof {
			r.Close()
		}
		return ready, eof, nil
	}

	if isEnd && mb.IsEmpty() {
		buf.ReleaseMulti(mb)
		return nil, false, nil
	}
	if _, dup := r.pending[seq]; dup {
		buf.ReleaseMulti(mb)
		return nil, false, nil
	}
	n := int64(mb.Len()) + xtcpPendingEntryOverhead
	if r.bufferedBytes+n > r.maxBufferedBytes {
		buf.ReleaseMulti(mb)
		r.Close()
		return nil, false, errXTCPReorderOverflow
	}
	r.pending[seq] = mb
	r.bufferedBytes += n
	return nil, false, nil
}

func (r *xtcpReorder) Close() {
	r.closed = true
	for _, mb := range r.pending {
		buf.ReleaseMulti(mb)
	}
	clear(r.pending)
	r.bufferedBytes = 0
}

func releaseMultiSlice(s []buf.MultiBuffer) {
	for i, mb := range s {
		buf.ReleaseMulti(mb)
		s[i] = nil
	}
}

func popMultiBuffer(q *[]buf.MultiBuffer) buf.MultiBuffer {
	s := *q
	mb := s[0]
	s[0] = nil
	s = s[1:]
	if len(s) == 0 {
		s = nil
	}
	*q = s
	return mb
}

func splitXTCPChunks(mb buf.MultiBuffer, maxChunk int32) []buf.MultiBuffer {
	if mb.IsEmpty() {
		buf.ReleaseMulti(mb)
		return nil
	}
	if mb.Len() <= maxChunk {
		return []buf.MultiBuffer{mb}
	}
	var chunks []buf.MultiBuffer
	for !mb.IsEmpty() {
		var chunk buf.MultiBuffer
		mb, chunk = buf.SplitSize(mb, maxChunk)
		if !chunk.IsEmpty() {
			chunks = append(chunks, chunk)
		}
	}
	buf.ReleaseMulti(mb)
	return chunks
}

func xtcpKeepMeta(id [8]byte, seq uint64, bulk bool) FrameMetadata {
	opt := OptionSeq | OptionData
	if bulk {
		opt.Set(OptionBulk)
	}
	return FrameMetadata{SessionStatus: SessionStatusKeep, Option: opt, GlobalID: id, Seq: seq}
}

func xtcpEndMeta(id [8]byte, seq uint64) FrameMetadata {
	return FrameMetadata{SessionStatus: SessionStatusEnd, Option: OptionSeq, GlobalID: id, Seq: seq}
}

func writeXTCPFrame(w buf.Writer, meta FrameMetadata, payload buf.MultiBuffer) error {
	frame := buf.New()
	hasData := !payload.IsEmpty()
	if hasData {
		meta.Option.Set(OptionData)
	} else {
		meta.Option.Clear(OptionData)
	}
	if err := meta.WriteTo(frame); err != nil {
		frame.Release()
		buf.ReleaseMulti(payload)
		return err
	}
	if !hasData {
		buf.ReleaseMulti(payload)
		return w.WriteMultiBuffer(buf.MultiBuffer{frame})
	}
	if _, err := serial.WriteUint16(frame, uint16(payload.Len())); err != nil {
		frame.Release()
		buf.ReleaseMulti(payload)
		return err
	}
	mb := make(buf.MultiBuffer, 0, len(payload)+1)
	mb = append(mb, frame)
	mb = append(mb, payload...)
	return w.WriteMultiBuffer(mb)
}

func writeXTCPToCarrier(c *carrier, meta FrameMetadata, payload buf.MultiBuffer) error {
	if g := c.gate.Load(); g != nil {
		return writeXTCPFrame(g, meta, payload)
	}
	c.writeMutex.Lock()
	if c.Closed() {
		c.writeMutex.Unlock()
		buf.ReleaseMulti(payload)
		return io.ErrClosedPipe
	}
	err := writeXTCPFrame(c.link.Writer, meta, payload)
	if err != nil {
		c.cancel(err)
	}
	c.writeMutex.Unlock()
	return err
}

// --- Client ---

type xtcpLane struct {
	mu      sync.Mutex
	opening chan struct{}
	worker  *ClientWorker
}

func (l *xtcpLane) getOrOpen(ctx context.Context, xc *xtcpClient) (*ClientWorker, error) {
	l.mu.Lock()
	for {
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return nil, err
		}
		if xc.ctx.Err() != nil {
			l.mu.Unlock()
			return nil, io.ErrClosedPipe
		}
		if l.worker != nil && !l.worker.Closed() {
			w := l.worker
			l.mu.Unlock()
			return w, nil
		}
		if l.opening == nil {
			l.opening = make(chan struct{})
			break
		}
		wait := l.opening
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-xc.ctx.Done():
			return nil, io.ErrClosedPipe
		case <-wait:
		}
		l.mu.Lock()
	}
	l.mu.Unlock()

	opening, cancel := context.WithCancel(xc.ctx)
	stopCaller := context.AfterFunc(ctx, cancel)
	physicalCtx, physicalLink, err := xc.open(opening)
	if !stopCaller() && err == nil {
		err = context.Canceled
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if xc.ctx.Err() != nil {
		err = io.ErrClosedPipe
	}

	l.mu.Lock()
	close(l.opening)
	l.opening = nil
	var worker *ClientWorker
	useV2 := false
	if err == nil {
		useV2 = xc.resume.Enabled && !isV2Banned(xc.tag)
		if useV2 {
			worker = newResumableClientWorker(xc.ctx, physicalCtx, cancel, *physicalLink, ClientStrategy{}, xc.resume, xc.tag, xc.open, nil)
		} else {
			worker = NewClientWorker(physicalCtx, *physicalLink, ClientStrategy{})
		}
		worker.setXTCPRx(xc.handleDownlink)
		l.worker = worker
	}
	l.mu.Unlock()

	if err != nil {
		cancel()
		if physicalLink != nil {
			common.Interrupt(physicalLink.Reader)
			common.Interrupt(physicalLink.Writer)
		}
		return nil, err
	}

	context.AfterFunc(worker.ctx, func() {
		if !useV2 {
			cancel()
		}
		l.mu.Lock()
		if l.worker == worker {
			l.worker = nil
		}
		l.mu.Unlock()
		xc.onCarrierClosed(worker.carrier)
	})
	return worker, nil
}

type xtcpClient struct {
	ctx     context.Context
	policy  XTCPPolicy
	resume  ResumePolicy
	tag     string
	open    func(context.Context) (context.Context, *buf.Link, error)
	lanes   [2]*xtcpLane
	mu      sync.RWMutex
	streams map[[8]byte]*xtcpClientStream
}

func newXTCPClient(ctx context.Context, policy XTCPPolicy, resume ResumePolicy, tag string, open func(context.Context) (context.Context, *buf.Link, error)) *xtcpClient {
	return &xtcpClient{
		ctx:     ctx,
		policy:  normalizeXTCPPolicy(policy),
		resume:  resume,
		tag:     tag,
		open:    open,
		lanes:   [2]*xtcpLane{{}, {}},
		streams: make(map[[8]byte]*xtcpClientStream),
	}
}

func (xc *xtcpClient) allocStream(link *buf.Link) (*xtcpClientStream, error) {
	var id [8]byte
	for {
		if _, err := rand.Read(id[:]); err != nil {
			return nil, err
		}
		if id == ([8]byte{}) {
			continue
		}
		xc.mu.Lock()
		if _, exists := xc.streams[id]; !exists {
			s := &xtcpClientStream{
				id:         id,
				xc:         xc,
				link:       link,
				txSeq:      1, // seq 0 is reserved for New
				classifier: newXTCPLaneClassifier(xc.policy),
				reorder:    newXTCPReorder(xc.policy.MaxReorderBytes),
				bound:      make(map[*carrier]struct{}, 2),
			}
			s.rxCond = sync.NewCond(&s.rxMu)
			xc.streams[id] = s
			xc.mu.Unlock()
			return s, nil
		}
		xc.mu.Unlock()
	}
}

func (xc *xtcpClient) removeStream(id [8]byte, s *xtcpClientStream) {
	xc.mu.Lock()
	if xc.streams[id] == s {
		delete(xc.streams, id)
	}
	xc.mu.Unlock()
}

func (xc *xtcpClient) onCarrierClosed(c *carrier) {
	xc.mu.RLock()
	var affected []*xtcpClientStream
	for _, s := range xc.streams {
		if s.isBound(c) {
			affected = append(affected, s)
		}
	}
	xc.mu.RUnlock()
	for _, s := range affected {
		s.abort(io.ErrClosedPipe)
	}
}

func (xc *xtcpClient) handleDownlink(meta *FrameMetadata, mb buf.MultiBuffer) error {
	xc.mu.RLock()
	s := xc.streams[meta.GlobalID]
	xc.mu.RUnlock()
	if s == nil {
		buf.ReleaseMulti(mb)
		return nil
	}
	if meta.Option.Has(OptionBulk) && s.bulkBound.CompareAndSwap(false, true) {
		go s.bindBulkLane()
	}
	s.pushDownlink(meta.Seq, mb, meta.SessionStatus == SessionStatusEnd)
	return nil
}

func (s *xtcpClientStream) bindBulkLane() {
	w, err := s.xc.lanes[xtcpLaneBulk].getOrOpen(s.xc.ctx, s.xc)
	if err != nil {
		return
	}
	if !s.bindCarrier(w.carrier) {
		return
	}
	bindMeta := FrameMetadata{
		SessionStatus: SessionStatusKeep,
		Option:        OptionSeq | OptionBulk,
		GlobalID:      s.id,
	}
	_ = writeXTCPToCarrier(w.carrier, bindMeta, nil)
}

func (xc *xtcpClient) Dispatch(ctx context.Context, link *buf.Link) error {
	outbounds := session.OutboundsFromContext(ctx)
	target := outbounds[len(outbounds)-1].Target

	s, err := xc.allocStream(link)
	if err != nil {
		return err
	}
	defer func() {
		xc.removeStream(s.id, s)
		s.cleanup()
	}()

	fastWorker, err := xc.lanes[xtcpLaneFast].getOrOpen(ctx, xc)
	if err != nil {
		return err
	}
	s.bindCarrier(fastWorker.carrier)

	newMeta := FrameMetadata{
		SessionStatus: SessionStatusNew,
		Option:        OptionSeq,
		Target:        target,
		GlobalID:      s.id,
	}
	if err := writeXTCPToCarrier(fastWorker.carrier, newMeta, nil); err != nil {
		return err
	}

	uplinkDone := make(chan struct{})
	go func() {
		defer close(uplinkDone)
		s.uplinkLoop(ctx, target)
	}()

	defer context.AfterFunc(ctx, func() { s.abort(ctx.Err()) })()

	err = s.downlinkLoop()
	common.Interrupt(link.Reader)
	<-uplinkDone
	return err
}

type xtcpClientStream struct {
	id   [8]byte
	xc   *xtcpClient
	link *buf.Link

	txMu       sync.Mutex
	txSeq      uint64
	classifier xtcpLaneClassifier

	boundMu     sync.Mutex
	bound       map[*carrier]struct{}
	boundClosed bool
	bulkBound   atomic.Bool

	rxMu     sync.Mutex
	rxCond   *sync.Cond
	reorder  *xtcpReorder
	rxQueue  []buf.MultiBuffer
	rxEOF    bool
	rxClosed bool
	rxErr    error
}

func (s *xtcpClientStream) bindCarrier(c *carrier) bool {
	s.boundMu.Lock()
	if s.boundClosed {
		s.boundMu.Unlock()
		return false
	}
	if _, ok := s.bound[c]; !ok {
		s.bound[c] = struct{}{}
		c.addXTCPActive(1)
	}
	s.boundMu.Unlock()
	return true
}

func (s *xtcpClientStream) isBound(c *carrier) bool {
	s.boundMu.Lock()
	_, ok := s.bound[c]
	s.boundMu.Unlock()
	return ok
}

func (s *xtcpClientStream) cleanup() {
	s.abort(io.ErrClosedPipe)
	s.boundMu.Lock()
	s.boundClosed = true
	for c := range s.bound {
		c.addXTCPActive(-1)
	}
	clear(s.bound)
	s.boundMu.Unlock()
}

func (s *xtcpClientStream) abortLocked(err error) {
	if s.rxClosed {
		return
	}
	s.rxClosed = true
	if err != nil {
		s.rxErr = err
	}
	s.reorder.Close()
	releaseMultiSlice(s.rxQueue)
	s.rxQueue = nil
	s.rxCond.Broadcast()
}

func (s *xtcpClientStream) abort(err error) {
	s.rxMu.Lock()
	s.abortLocked(err)
	s.rxMu.Unlock()
}

func (s *xtcpClientStream) pushDownlink(seq uint64, mb buf.MultiBuffer, isEnd bool) {
	s.rxMu.Lock()
	if s.rxClosed || s.rxEOF {
		s.rxMu.Unlock()
		buf.ReleaseMulti(mb)
		return
	}
	ready, eof, err := s.reorder.Push(seq, mb, isEnd)
	if err != nil {
		s.abortLocked(err)
		s.rxMu.Unlock()
		return
	}
	if len(ready) > 0 {
		s.rxQueue = append(s.rxQueue, ready...)
	}
	if eof {
		s.rxEOF = true
	}
	if len(ready) > 0 || eof {
		s.rxCond.Signal()
	}
	s.rxMu.Unlock()
}

func (s *xtcpClientStream) downlinkLoop() error {
	for {
		s.rxMu.Lock()
		for len(s.rxQueue) == 0 && !s.rxEOF && !s.rxClosed {
			s.rxCond.Wait()
		}
		if s.rxClosed {
			err := cmp.Or(s.rxErr, io.ErrClosedPipe)
			s.rxMu.Unlock()
			return err
		}
		if len(s.rxQueue) == 0 && s.rxEOF {
			s.rxMu.Unlock()
			return nil
		}
		mb := popMultiBuffer(&s.rxQueue)
		s.rxMu.Unlock()

		if err := s.link.Writer.WriteMultiBuffer(mb); err != nil {
			s.abort(err)
			return err
		}
	}
}

func (s *xtcpClientStream) uplinkLoop(ctx context.Context, target net.Destination) {
	errors.LogInfo(ctx, "XTCP dispatching request to ", target)
	for {
		mb, err := s.link.Reader.ReadMultiBuffer()
		if err != nil {
			s.sendEnd(ctx)
			return
		}
		if mb.IsEmpty() {
			buf.ReleaseMulti(mb)
			continue
		}
		chunks := splitXTCPChunks(mb, xtcpMaxFramePayload)
		for i, chunk := range chunks {
			s.txMu.Lock()
			seq := s.txSeq
			s.txSeq++
			isBulk := s.classifier.classify(time.Now(), int(chunk.Len()))
			s.txMu.Unlock()

			laneIdx := xtcpLaneIdx(isBulk)
			worker, werr := s.xc.lanes[laneIdx].getOrOpen(ctx, s.xc)
			if werr != nil && laneIdx == xtcpLaneBulk {
				isBulk = false
				worker, werr = s.xc.lanes[xtcpLaneFast].getOrOpen(ctx, s.xc)
			}
			if werr != nil {
				releaseMultiSlice(chunks[i:])
				s.abort(werr)
				return
			}
			s.bindCarrier(worker.carrier)
			if werr := writeXTCPToCarrier(worker.carrier, xtcpKeepMeta(s.id, seq, isBulk), chunk); werr != nil {
				releaseMultiSlice(chunks[i+1:])
				s.abort(werr)
				return
			}
		}
	}
}

func (s *xtcpClientStream) sendEnd(ctx context.Context) {
	s.rxMu.Lock()
	aborted := s.rxClosed
	s.rxMu.Unlock()
	if aborted {
		return
	}

	s.txMu.Lock()
	seq := s.txSeq
	s.txSeq++
	s.txMu.Unlock()

	if worker, err := s.xc.lanes[xtcpLaneFast].getOrOpen(ctx, s.xc); err == nil {
		_ = writeXTCPToCarrier(worker.carrier, xtcpEndMeta(s.id, seq), nil)
	}
}

// --- Server ---

type xtcpManager struct {
	sync.Mutex
	Map            map[[8]byte]*xtcpFlow
	sweeperStarted bool
}

var XTCPManager = &xtcpManager{Map: make(map[[8]byte]*xtcpFlow)}

func (m *xtcpManager) ensureSweeperLocked() {
	if m.sweeperStarted {
		return
	}
	m.sweeperStarted = true
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			m.sweep()
		}
	}()
}

func (m *xtcpManager) sweep() {
	now := time.Now()
	var expired []*xtcpFlow
	m.Lock()
	for id, f := range m.Map {
		f.mu.Lock()
		idle := now.Sub(f.lastActive) > xtcpServerIdleTimeout
		laneDead := func(c *carrier) bool {
			return c == nil || (c.Closed() && (c.serverWorker == nil || !c.serverWorker.parkOnce.Load()))
		}
		dead := f.closed || (idle && (!f.started || (laneDead(f.lanes[xtcpLaneFast]) && laneDead(f.lanes[xtcpLaneBulk]))))
		f.mu.Unlock()
		if dead {
			delete(m.Map, id)
			expired = append(expired, f)
		}
	}
	m.Unlock()
	for _, f := range expired {
		f.abort()
	}
}

func (m *xtcpManager) detachCarrier(c *carrier) {
	var toAbort []*xtcpFlow
	m.Lock()
	for id, f := range m.Map {
		f.mu.Lock()
		changed := false
		for i := range f.lanes {
			if f.lanes[i] == c {
				f.lanes[i] = nil
				changed = true
			}
		}
		f.mu.Unlock()
		if changed {
			delete(m.Map, id)
			toAbort = append(toAbort, f)
		}
	}
	m.Unlock()
	for _, f := range toAbort {
		f.abort()
	}
}

func (m *xtcpManager) rebindCarrier(oldC, newC *carrier) int {
	if oldC == nil || newC == nil || oldC == newC {
		return 0
	}
	rebound := 0
	m.Lock()
	for _, f := range m.Map {
		f.mu.Lock()
		for i := range f.lanes {
			if f.lanes[i] == oldC {
				f.bindLaneLocked(i, newC)
				rebound++
			}
		}
		f.mu.Unlock()
	}
	m.Unlock()
	return rebound
}

func (m *xtcpManager) remove(id [8]byte, f *xtcpFlow) {
	m.Lock()
	if m.Map[id] == f {
		delete(m.Map, id)
	}
	m.Unlock()
}

type xtcpFlow struct {
	id [8]byte

	mu         sync.Mutex
	upCond     *sync.Cond
	reorder    *xtcpReorder
	upQueue    []buf.MultiBuffer
	upEOF      bool
	started    bool
	closed     bool
	lastActive time.Time
	lanes      [2]*carrier
	cancel     context.CancelFunc

	txMu       sync.Mutex
	txSeq      uint64
	txClosed   bool
	classifier xtcpLaneClassifier
}

func newXTCPFlow(id [8]byte) *xtcpFlow {
	def := DefaultXTCPPolicy()
	f := &xtcpFlow{
		id:         id,
		reorder:    newXTCPReorder(def.MaxReorderBytes),
		lastActive: time.Now(),
		classifier: newXTCPLaneClassifier(def),
	}
	f.upCond = sync.NewCond(&f.mu)
	return f
}

func (f *xtcpFlow) bindLaneLocked(laneIdx int, c *carrier) {
	prev := f.lanes[laneIdx]
	if prev == c {
		return
	}
	if prev != nil {
		prev.addXTCPActive(-1)
	}
	f.lanes[laneIdx] = c
	if c != nil {
		c.addXTCPActive(1)
	}
}

func (f *xtcpFlow) abort() {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	f.closed = true
	f.reorder.Close()
	releaseMultiSlice(f.upQueue)
	f.upQueue = nil
	for i := range f.lanes {
		f.bindLaneLocked(i, nil)
	}
	cancel := f.cancel
	f.cancel = nil
	f.upCond.Broadcast()
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (f *xtcpFlow) popUpLocked() (buf.MultiBuffer, error, bool) {
	if len(f.upQueue) > 0 {
		return popMultiBuffer(&f.upQueue), nil, true
	}
	if f.upEOF {
		return nil, io.EOF, true
	}
	if f.closed {
		return nil, io.ErrClosedPipe, true
	}
	return nil, nil, false
}

func (f *xtcpFlow) ReadMultiBuffer() (buf.MultiBuffer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for {
		if mb, err, done := f.popUpLocked(); done {
			return mb, err
		}
		f.upCond.Wait()
	}
}

func (f *xtcpFlow) ReadMultiBufferTimeout(duration time.Duration) (buf.MultiBuffer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if mb, err, done := f.popUpLocked(); done {
		return mb, err
	}
	timedOut := false
	timer := time.AfterFunc(duration, func() {
		f.mu.Lock()
		timedOut = true
		f.upCond.Broadcast()
		f.mu.Unlock()
	})
	defer timer.Stop()
	for {
		if mb, err, done := f.popUpLocked(); done {
			return mb, err
		}
		if timedOut {
			return nil, buf.ErrReadTimeout
		}
		f.upCond.Wait()
	}
}

func (f *xtcpFlow) Interrupt() {
	XTCPManager.remove(f.id, f)
	f.abort()
}

func (f *xtcpFlow) pickDownlinkCarrier(isBulk bool) (*carrier, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, false
	}
	primary, fallback := xtcpLaneFast, xtcpLaneBulk
	if isBulk {
		primary, fallback = xtcpLaneBulk, xtcpLaneFast
	}
	if c := f.lanes[primary]; c != nil && !c.Closed() {
		return c, primary == xtcpLaneBulk
	}
	if c := f.lanes[fallback]; c != nil && !c.Closed() {
		return c, fallback == xtcpLaneBulk
	}
	return nil, false
}

func (f *xtcpFlow) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if mb.IsEmpty() {
		buf.ReleaseMulti(mb)
		return nil
	}
	chunks := splitXTCPChunks(mb, xtcpMaxFramePayload)
	for i, chunk := range chunks {
		f.txMu.Lock()
		if f.txClosed {
			f.txMu.Unlock()
			releaseMultiSlice(chunks[i:])
			return io.ErrClosedPipe
		}
		seq := f.txSeq
		f.txSeq++
		isBulk := f.classifier.classify(time.Now(), int(chunk.Len()))
		f.txMu.Unlock()

		c, _ := f.pickDownlinkCarrier(isBulk)
		if c == nil {
			releaseMultiSlice(chunks[i:])
			return io.ErrClosedPipe
		}
		if err := writeXTCPToCarrier(c, xtcpKeepMeta(f.id, seq, isBulk), chunk); err != nil {
			releaseMultiSlice(chunks[i+1:])
			return err
		}
	}
	return nil
}

func (f *xtcpFlow) Close() error {
	f.txMu.Lock()
	if f.txClosed {
		f.txMu.Unlock()
		return nil
	}
	f.txClosed = true
	seq := f.txSeq
	f.txSeq++
	f.txMu.Unlock()

	if c, _ := f.pickDownlinkCarrier(false); c != nil {
		_ = writeXTCPToCarrier(c, xtcpEndMeta(f.id, seq), nil)
	}
	XTCPManager.remove(f.id, f)
	f.abort()
	return nil
}

func (w *ServerWorker) handleServerXTCPFrame(ctx context.Context, meta *FrameMetadata, mb buf.MultiBuffer) error {
	if meta.GlobalID == ([8]byte{}) {
		buf.ReleaseMulti(mb)
		return errors.New("XTCP frame with empty GlobalID")
	}

	XTCPManager.Lock()
	XTCPManager.ensureSweeperLocked()
	f := XTCPManager.Map[meta.GlobalID]
	if f == nil {
		if meta.SessionStatus == SessionStatusEnd || (meta.SessionStatus == SessionStatusKeep && !meta.Option.Has(OptionData)) {
			XTCPManager.Unlock()
			buf.ReleaseMulti(mb)
			return nil
		}
		f = newXTCPFlow(meta.GlobalID)
		XTCPManager.Map[meta.GlobalID] = f
	}
	XTCPManager.Unlock()

	f.mu.Lock()
	if f.closed || f.upEOF {
		f.mu.Unlock()
		buf.ReleaseMulti(mb)
		return nil
	}
	if w.carrier.Closed() {
		f.mu.Unlock()
		buf.ReleaseMulti(mb)
		XTCPManager.remove(f.id, f)
		f.abort()
		return nil
	}
	f.lastActive = time.Now()
	f.bindLaneLocked(xtcpLaneIdx(meta.Option.Has(OptionBulk)), w.carrier)
	if meta.SessionStatus == SessionStatusKeep && !meta.Option.Has(OptionData) {
		f.mu.Unlock()
		buf.ReleaseMulti(mb)
		return nil
	}

	ready, eof, err := f.reorder.Push(meta.Seq, mb, meta.SessionStatus == SessionStatusEnd)
	if err != nil {
		f.mu.Unlock()
		XTCPManager.remove(f.id, f)
		f.abort()
		return nil
	}
	if len(ready) > 0 {
		f.upQueue = append(f.upQueue, ready...)
	}
	if eof {
		f.upEOF = true
	}
	if len(ready) > 0 || eof {
		f.upCond.Broadcast()
	}

	var spawnTarget net.Destination
	var spawnCtx context.Context
	if meta.SessionStatus == SessionStatusNew && !f.started {
		f.started = true
		spawnTarget = meta.Target
		subCtx := session.SubContextFromMuxInbound(ctx)
		msg := &log.AccessMessage{To: meta.Target, Status: log.AccessAccepted}
		if inbound := session.InboundFromContext(subCtx); inbound != nil && inbound.Source.IsValid() {
			msg.From = inbound.Source
			if inbound.User != nil {
				msg.Email = inbound.User.Email
			}
		}
		subCtx = log.ContextWithAccessMessage(subCtx, msg)
		dctx, cancel := context.WithCancel(context.WithoutCancel(subCtx))
		f.cancel = cancel
		spawnCtx = dctx
	}
	f.mu.Unlock()

	if spawnCtx != nil {
		errors.LogInfo(spawnCtx, "XTCP received request for ", spawnTarget)
		go func() {
			if err := w.dispatch(spawnCtx, spawnTarget, &buf.Link{Reader: f, Writer: f}); err != nil {
				errors.LogInfoInner(spawnCtx, err, "XTCP failed to dispatch request to ", spawnTarget)
				_ = f.Close()
			}
		}()
	}
	return nil
}
