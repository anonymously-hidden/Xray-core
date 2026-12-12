package multiplex

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
)

type ackTracker struct {
	mu       sync.Mutex
	lastSent uint64
	lastTime time.Time
	pending  bool
}

// Control intents carry no encoded DATA or caller payload.
type carrier struct {
	sync.RWMutex
	sessions map[uint16]*Session

	ready      map[uint16]*Session // nil is a bounded END for an unknown wire ID
	unknown    int
	count      uint16
	active     int
	client     bool
	link       buf.Link
	writeMutex sync.Mutex
	control    *sync.Cond
	ctx        context.Context
	cancel     context.CancelCauseFunc
	timer      *time.Timer

	physMu     sync.Mutex
	physLink   buf.Link
	physCancel context.CancelFunc

	gate          atomic.Pointer[carrierGate]
	rx            rxState
	ackMu         ackTracker
	ackIntervalMs int64

	clientWorker *ClientWorker
	serverWorker *ServerWorker
	xtcpRx       atomic.Pointer[func(*FrameMetadata, buf.MultiBuffer) error]
}

func (c *carrier) setXTCPRx(fn func(*FrameMetadata, buf.MultiBuffer) error) {
	if fn == nil {
		c.xtcpRx.Store(nil)
		return
	}
	c.xtcpRx.Store(&fn)
}

func newCarrier(parent context.Context, link buf.Link, idle time.Duration, client bool) *carrier {
	ctx, cancel := context.WithCancelCause(parent)
	c := &carrier{
		sessions: make(map[uint16]*Session, 16), link: link, physLink: link,
		ctx: ctx, cancel: cancel, client: client,
	}
	c.control = sync.NewCond(&c.RWMutex)
	c.ready = make(map[uint16]*Session)
	context.AfterFunc(c.ctx, func() { c.interruptPhysRW(true, false) })
	c.Lock()
	checkSize, checkCount := c.active, c.count
	c.timer = time.AfterFunc(idle, func() {
		c.Lock()
		defer c.Unlock()
		if c.Closed() {
			return
		}
		if c.active == 0 && checkSize == 0 && c.count == checkCount && !c.isGateSuspended() {
			c.cancel(nil)
			return
		}
		checkSize, checkCount = c.active, c.count
		c.timer.Reset(idle)
	})
	c.Unlock()
	context.AfterFunc(c.ctx, c.shutdown)
	go c.controlLoop()
	return c
}

func (c *carrier) setPhys(link buf.Link, cancel context.CancelFunc) {
	c.physMu.Lock()
	c.physLink = link
	c.physCancel = cancel
	c.physMu.Unlock()
}

func (c *carrier) replacePhys(link buf.Link, cancel context.CancelFunc) {
	c.physMu.Lock()
	oldLink, oldCancel := c.physLink, c.physCancel
	c.physLink = link
	c.physCancel = cancel
	c.physMu.Unlock()
	if oldCancel != nil {
		oldCancel()
	}
	common.Interrupt(oldLink.Reader)
	common.Interrupt(oldLink.Writer)
}

func (c *carrier) cancelPhys() {
	c.physMu.Lock()
	cancel := c.physCancel
	c.physCancel = nil
	c.physMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *carrier) interruptPhys() { c.interruptPhysRW(true, true) }

func (c *carrier) interruptPhysRW(reader, writer bool) {
	c.physMu.Lock()
	link := c.physLink
	c.physMu.Unlock()
	if reader {
		common.Interrupt(link.Reader)
	}
	if writer {
		common.Interrupt(link.Writer)
	}
}

func (c *carrier) rxDir() string {
	if c.client {
		return "down"
	}
	return "up"
}

func (c *carrier) isGateSuspended() bool {
	if g := c.gate.Load(); g != nil {
		return g.isSuspended()
	}
	return false
}

func (c *carrier) flushAckLocked(g *carrierGate, count, tip uint64, now time.Time) {
	c.ackMu.lastSent = count
	c.ackMu.lastTime = now
	c.ackMu.mu.Unlock()
	if g != nil {
		g.writeAck(count, tip)
	}
}

func (c *carrier) maybeSendAck() {
	g := c.gate.Load()
	if g == nil {
		return
	}
	intervalMs := c.ackIntervalMs
	if intervalMs <= 0 {
		intervalMs = 500
	}
	interval := time.Duration(intervalMs) * time.Millisecond
	now := time.Now()
	c.ackMu.mu.Lock()
	count, tip := c.rx.tipSnapshot()
	advanced := count != c.ackMu.lastSent
	if advanced && (count-c.ackMu.lastSent >= 8 || now.Sub(c.ackMu.lastTime) >= interval) {
		c.flushAckLocked(g, count, tip, now)
		return
	}
	if advanced && !c.ackMu.pending {
		c.ackMu.pending = true
		wait := interval - now.Sub(c.ackMu.lastTime)
		c.ackMu.mu.Unlock()
		time.AfterFunc(wait, c.sendTrailingAck)
		return
	}
	c.ackMu.mu.Unlock()
}

func (c *carrier) sendTrailingAck() {
	if c.Closed() {
		return
	}
	if w := c.serverWorker; w != nil && w.parkOnce.Load() {
		return
	}
	c.ackMu.mu.Lock()
	c.ackMu.pending = false
	count, tip := c.rx.tipSnapshot()
	if count == c.ackMu.lastSent {
		c.ackMu.mu.Unlock()
		return
	}
	c.flushAckLocked(c.gate.Load(), count, tip, time.Now())
}

func (c *carrier) admitLocked(s *Session) bool {
	if c.Closed() || s.phase != outputOpen || c.sessions[s.ID] != nil {
		return false
	}
	c.count++
	c.active++
	c.invalidateUnknownLocked(s.ID)
	c.sessions[s.ID] = s
	return true
}

func (c *carrier) queueReadyLocked(s *Session) {
	if c.ready[s.ID] != s {
		c.ready[s.ID] = s
		c.control.Broadcast()
	}
}

func (c *carrier) scheduleLocked(s *Session) {
	if !c.Closed() && c.sessions[s.ID] == s && (s.phase == outputDone || s.packetReady()) {
		c.queueReadyLocked(s)
	}
}

func (c *carrier) invalidateUnknownLocked(id uint16) bool {
	if s, ok := c.ready[id]; ok && s == nil {
		delete(c.ready, id)
		c.unknown--
		c.control.Broadcast()
		return true
	}
	return false
}

func (c *carrier) unknownEnd(id uint16) {
	c.Lock()
	defer c.Unlock()
	for !c.Closed() {
		if _, queued := c.ready[id]; queued || c.sessions[id] != nil {
			return
		}
		if c.unknown < 16 {
			c.ready[id] = nil
			c.unknown++
			c.control.Broadcast()
			return
		}
		c.control.Wait()
	}
}

func (c *carrier) controlLoop() {
	c.Lock()
	defer c.Unlock()
	for !c.Closed() {
		if len(c.ready) == 0 {
			c.control.Wait()
			continue
		}
		// Advance the iterator under the lock. Physical sends never hold it.
		for id, selected := range c.ready {
			c.Unlock()
			if g := c.gate.Load(); g != nil {
				raw, terminal := c.responseTurn(id, selected)
				var err error
				if terminal {
					err = g.WriteMultiBuffer(endFrame(id, selected != nil && selected.endFailed))
				} else if len(raw) != 0 {
					err = selected.writeFrames(g, &raw, 0)
					buf.ReleaseMulti(raw)
					if err == io.ErrClosedPipe && selected.isClosed() && !c.Closed() {
						err = nil
					}
				}
				if err != nil {
					c.cancel(err)
				}
				c.Lock()
				if err != nil || c.Closed() {
					return
				}
				continue
			}
			c.writeMutex.Lock()
			var frames buf.MultiBuffer
			var err error
			raw, terminal := c.responseTurn(id, selected)
			if terminal {
				frames = endFrame(id, selected != nil && selected.endFailed)
			} else if len(raw) != 0 {
				frames, err = selected.encodeBatch(&raw)
				buf.ReleaseMulti(raw)
			}
			err = c.writeAndUnlock(frames, err)
			c.Lock()
			if err != nil || c.Closed() {
				return
			}
		}
	}
}

// No logical lock spans physical I/O or a codec/address callback.
func (c *carrier) writeAndUnlock(frames buf.MultiBuffer, err error) error {
	if err != nil || c.Closed() {
		buf.ReleaseMulti(frames)
	} else if len(frames) != 0 {
		if r, ok := c.link.Reader.(*responseReader); ok {
			r.activity.Update()
		}
		err = c.link.Writer.WriteMultiBuffer(frames)
	}
	if err != nil {
		c.cancel(err)
	}
	c.writeMutex.Unlock()
	return err
}

func (c *carrier) ActiveConnections() uint32 {
	c.RLock()
	defer c.RUnlock()
	return uint32(c.active)
}
func (c *carrier) Closed() bool                { return c.ctx.Err() != nil }
func (c *carrier) WaitClosed() <-chan struct{} { return c.ctx.Done() }

// Err reports the first close cause, excluding normal cancellation.
func (c *carrier) Err() error {
	err := context.Cause(c.ctx)
	if err == context.Canceled {
		return nil
	}
	return err
}

func (c *carrier) Close() error {
	c.cancel(nil)
	return nil
}

func (c *carrier) addXTCPActive(delta int) {
	c.Lock()
	if !c.Closed() {
		c.active += delta
		if c.active < 0 {
			c.active = 0
		}
		if delta > 0 {
			c.count++
		}
	}
	c.Unlock()
}

func (c *carrier) shutdown() {
	c.Lock()
	c.timer.Stop()
	c.ready = nil
	c.control.Broadcast()
	sessions := c.sessions
	c.sessions, c.active = nil, 0
	c.Unlock()
	for _, s := range sessions {
		s.abort()
	}
	if !c.client && (c.serverWorker == nil || !c.serverWorker.parkOnce.Load()) {
		XTCPManager.detachCarrier(c)
	}
	c.cancelPhys()
	c.interruptPhysRW(false, true)
}

func (c *carrier) readFrame(ctx context.Context, gen uint64, meta *FrameMetadata, reader *buf.BufferedReader, accept func(context.Context, uint64, *FrameMetadata, *buf.BufferedReader) error) error {
	var target *Session
	data := meta.Option.Has(OptionData)
	g := c.gate.Load()
	if g != nil {
		g.touchAckTime()
	}
	if meta.Option.Has(OptionSeq) {
		var mb buf.MultiBuffer
		if data {
			var err error
			mb, err = readFullPayload(reader)
			if err != nil {
				return err
			}
		}
		if g != nil {
			counted := (meta.SessionStatus != SessionStatusKeep || data) && !(meta.SessionStatus == SessionStatusKeep && meta.Option.Has(OptionBulk))
			n, ok := c.rx.admit(gen, counted, meta.SessionID, mb)
			if !ok {
				buf.ReleaseMulti(mb)
				return nil
			}
			if counted {
				traceAdmit(nil, n, meta.SessionID, mb, c.rxDir())
				c.maybeSendAck()
			}
		}
		if c.client {
			if fn := c.xtcpRx.Load(); fn != nil && *fn != nil {
				return (*fn)(meta, mb)
			}
			buf.ReleaseMulti(mb)
			return nil
		}
		if c.serverWorker != nil {
			return c.serverWorker.handleServerXTCPFrame(ctx, meta, mb)
		}
		buf.ReleaseMulti(mb)
		return nil
	}
	switch meta.SessionStatus {
	case SessionStatusResume:
		if c.client && c.clientWorker != nil {
			return c.clientWorker.handleClientResumeReply(meta, reader)
		}
		if !c.client && c.serverWorker != nil {
			return c.serverWorker.handleStatusResume(ctx, meta, reader)
		}
		return nonParkable(errors.New("unknown status: ", meta.SessionStatus))
	case SessionStatusAck:
		if c.client && c.clientWorker != nil {
			return c.clientWorker.handleStatusAck(meta, reader)
		}
		if !c.client && c.serverWorker != nil {
			return c.serverWorker.handleStatusAck(meta, reader)
		}
		return nonParkable(errors.New("unknown status: ", meta.SessionStatus))
	case SessionStatusNew:
		if accept != nil {
			return accept(session.ContextWithIsReverseMux(ctx, false), gen, meta, reader)
		}
		if g != nil && meta.Target.Network != net.Network_UDP {
			var mb buf.MultiBuffer
			if data {
				var err error
				mb, err = readFullPayload(reader)
				if err != nil {
					return err
				}
			}
			if n, ok := c.rx.admit(gen, true, meta.SessionID, mb); ok {
				traceAdmit(nil, n, meta.SessionID, mb, "down")
				c.maybeSendAck()
			}
			buf.ReleaseMulti(mb)
			return nil
		}
	case SessionStatusKeep:
		if !data {
			return nil
		}
		c.RLock()
		s, found := c.sessions[meta.SessionID]
		if found && s.phase == outputOpen {
			target = s
		}
		c.RUnlock()
		isBulk := meta.Option.Has(OptionBulk)
		if g != nil && meta.Target.Network != net.Network_UDP && isBulk {
			if _, ok := c.rx.admit(gen, false, meta.SessionID, nil); !ok {
				return copyFramePayload(reader, nil, meta.Target)
			}
		}
		if isBulk && target != nil {
			target.bulk.Store(true)
		}
		if g != nil && meta.Target.Network != net.Network_UDP && !isBulk {
			mb, err := readFullPayload(reader)
			if err != nil {
				return err
			}
			n, ok := c.rx.admit(gen, true, meta.SessionID, mb)
			if !ok {
				buf.ReleaseMulti(mb)
				return nil
			}
			traceAdmit(target, n, meta.SessionID, mb, c.rxDir())
			if !found && !c.client {
				c.unknownEnd(meta.SessionID)
			}
			if target == nil || mb.IsEmpty() {
				buf.ReleaseMulti(mb)
			} else if werr := target.writePayload(mb); werr != nil {
				target.Interrupt()
			}
			c.maybeSendAck()
			return nil
		}
		if !found && !c.client {
			c.unknownEnd(meta.SessionID)
		}
	case SessionStatusEnd:
		if g != nil {
			var mb buf.MultiBuffer
			if data {
				var err error
				mb, err = readFullPayload(reader)
				if err != nil {
					return err
				}
			}
			n, ok := c.rx.admit(gen, true, meta.SessionID, mb)
			if !ok {
				buf.ReleaseMulti(mb)
				return nil
			}
			traceAdmit(nil, n, meta.SessionID, mb, c.rxDir())
			buf.ReleaseMulti(mb)
			c.RLock()
			s := c.sessions[meta.SessionID]
			c.RUnlock()
			if s != nil {
				s.abort()
			}
			c.maybeSendAck()
			return nil
		}
		c.RLock()
		s := c.sessions[meta.SessionID]
		c.RUnlock()
		if s != nil {
			s.abort()
		}
	case SessionStatusKeepAlive:
	default:
		return nonParkable(errors.New("unknown status: ", meta.SessionStatus))
	}
	if data {
		return copyFramePayload(reader, target, meta.Target)
	}
	return nil
}

func (c *carrier) run(ctx context.Context, accept func(context.Context, *FrameMetadata, *buf.BufferedReader) error) {
	var acceptGen func(context.Context, uint64, *FrameMetadata, *buf.BufferedReader) error
	if accept != nil {
		acceptGen = func(ctx context.Context, _ uint64, meta *FrameMetadata, reader *buf.BufferedReader) error {
			return accept(ctx, meta, reader)
		}
	}
	c.runPhys(ctx, 0, c.link.Reader, acceptGen, nil)
}

func (c *carrier) runPhys(physCtx context.Context, gen uint64, physReader buf.Reader, accept func(context.Context, uint64, *FrameMetadata, *buf.BufferedReader) error, runDone chan struct{}) {
	if runDone != nil {
		defer close(runDone)
	}
	if c.serverWorker != nil {
		c.runServer(physCtx, gen, physReader, accept)
		return
	}
	if c.clientWorker != nil && c.gate.Load() != nil {
		c.runClientV2(physCtx, gen, physReader)
		return
	}
	var err error
	defer func() { c.cancel(err) }()
	reader := &buf.BufferedReader{Reader: physReader}
	defer func() { buf.ReleaseMulti(reader.Buffer) }()
	for !c.Closed() {
		var meta FrameMetadata
		err = meta.Unmarshal(reader, session.IsReverseMuxFromContext(physCtx))
		if errors.Cause(err) == io.EOF {
			err = nil // clean EOF before the next metadata prefix
			return
		}
		if err == nil {
			err = frameReadError(c.readFrame(physCtx, gen, &meta, reader, accept))
		}
		if err != nil {
			errors.LogInfoInner(physCtx, err, "failed to process multiplex frame")
			return
		}
	}
}

func (c *carrier) runClientV2(physCtx context.Context, gen uint64, physReader buf.Reader) {
	w := c.clientWorker
	stopPhys := context.AfterFunc(physCtx, func() { common.Interrupt(physReader) })
	defer stopPhys()
	reader := &buf.BufferedReader{Reader: physReader}
	defer func() { buf.ReleaseMulti(reader.Buffer) }()

	var err error
	for !c.Closed() {
		if c.rx.generation() != gen {
			return
		}
		var meta FrameMetadata
		err = meta.Unmarshal(reader, session.IsReverseMuxFromContext(physCtx))
		if errors.Cause(err) == io.EOF {
			err = io.EOF
			break
		}
		if err == nil {
			err = frameReadError(c.readFrame(physCtx, gen, &meta, reader, nil))
		}
		if err != nil {
			break
		}
	}

	if c.Closed() || c.rx.generation() != gen {
		return
	}
	if isNonParkable(err) {
		errors.LogInfoInner(physCtx, err, "failed to process multiplex frame")
		c.cancel(err)
		return
	}
	// Instant-death handshake failure before any Resume reply: record v2 failure
	// streak and fail fast instead of suspending against a non-v2 server.
	if !w.halfOpenTriggered.Load() && !w.sawResumeReply.Load() && time.Since(w.createdAt) < 5*time.Second {
		if w.tag != "" && recordV2Fail(w.tag) >= 3 {
			banV2(w.tag, w.resume.NoV2CacheTTL)
			clearV2Fails(w.tag)
		}
		if errors.Cause(err) == io.EOF {
			err = nil
		}
		c.cancel(err)
		return
	}
	if w.sawResumeReply.Load() && c.ActiveConnections() > 0 {
		w.enterSuspend()
		w.startSupervisor()
		return
	}
	if errors.Cause(err) == io.EOF {
		err = nil
	} else if err != nil {
		errors.LogInfoInner(physCtx, err, "failed to process multiplex frame")
	}
	c.cancel(err)
}

func (c *carrier) runServer(physCtx context.Context, gen uint64, physReader buf.Reader, accept func(context.Context, uint64, *FrameMetadata, *buf.BufferedReader) error) {
	w := c.serverWorker
	stopPhys := context.AfterFunc(physCtx, func() {
		common.Interrupt(physReader)
		if !w.parkForResume(physCtx) {
			c.cancel(physCtx.Err())
		}
	})
	defer stopPhys()

	var err error
	parked := false
	defer func() {
		close(w.quiesced)
		w.rsMu.Lock()
		td := w.resumeDone
		parkedOnce := w.parkOnce.Load()
		token := w.resumeToken
		hasToken := w.resumeHasToken
		w.rsMu.Unlock()
		c.cancel(err)
		if td != nil && !parked && !parkedOnce {
			td.close()
		}
		if hasToken {
			liveRegRemove(token, w)
		}
	}()

	reader := &buf.BufferedReader{Reader: physReader}
	defer func() { buf.ReleaseMulti(reader.Buffer) }()

	var first FrameMetadata
	err = first.Unmarshal(reader, session.IsReverseMuxFromContext(physCtx))
	if errors.Cause(err) == io.EOF {
		err = nil
		return
	}
	if err == nil {
		if first.SessionStatus == SessionStatusResume && first.Option.Has(OptionData) {
			err = frameReadError(w.handleStatusResume(physCtx, &first, reader))
		} else {
			err = frameReadError(c.readFrame(physCtx, gen, &first, reader, accept))
		}
	}
	if err != nil {
		if !isNonParkable(err) && w.parkForResume(physCtx) {
			parked = true
			err = nil
			return
		}
		errors.LogInfoInner(physCtx, err, "failed to process multiplex frame")
		return
	}

	for !c.Closed() {
		if physCtx.Err() != nil {
			if w.parkForResume(physCtx) {
				parked = true
				err = nil
				return
			}
			err = physCtx.Err()
			return
		}
		var meta FrameMetadata
		err = meta.Unmarshal(reader, session.IsReverseMuxFromContext(physCtx))
		if errors.Cause(err) == io.EOF {
			err = nil
			if w.parkForResume(physCtx) {
				parked = true
			}
			return
		}
		if err == nil {
			err = frameReadError(c.readFrame(physCtx, gen, &meta, reader, accept))
		}
		if err != nil {
			if !isNonParkable(err) && w.parkForResume(physCtx) {
				parked = true
				err = nil
				return
			}
			errors.LogInfoInner(physCtx, err, "failed to process multiplex frame")
			return
		}
	}
}
