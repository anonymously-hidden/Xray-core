package multiplex

// Client-side resume lifecycle: suspend, redial supervisor, half-open watchdog,
// and ack heartbeat.

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
)

func newResumableClientWorker(
	poolCtx context.Context,
	physCtx context.Context,
	physCancel context.CancelFunc,
	stream buf.Link,
	strategy ClientStrategy,
	policy ResumePolicy,
	tag string,
	open func(context.Context) (context.Context, *buf.Link, error),
) *ClientWorker {
	token, err := NewToken()
	if err != nil {
		return NewClientWorker(physCtx, stream, strategy)
	}
	c := newCarrier(poolCtx, stream, 16*time.Second, true)
	c.setPhys(stream, physCancel)
	c.ackIntervalMs = policy.AckEveryMs
	w := &ClientWorker{
		carrier:   c,
		strategy:  strategy,
		resume:    policy,
		tag:       tag,
		open:      open,
		token:     token,
		createdAt: time.Now(),
		negReply:  make(chan struct{}, 1),
		reboundCh: make(chan struct{}, 1),
	}
	w.epoch.Store(1)
	c.clientWorker = w

	g := newCarrierGate(stream.Writer, c.ctx.Done(), policy)
	g.dir = "up"
	g.SetLabel(tokenString(token))
	g.setOnCarrierError(func() {
		w.enterSuspend()
		w.startSupervisor()
	})
	c.gate.Store(g)
	w.targetEpoch.Store(g.targetEpoch.Load())

	payload := encodeResume(ResumePayload{
		Token:   token,
		Epoch:   1,
		RxCount: 0,
		Hash:    0,
		HasHash: true,
	})
	if err := writeControlFrame(stream.Writer, SessionStatusResume, payload); err != nil {
		c.cancel(err)
		return w
	}

	go c.runPhys(physCtx, c.rx.generation(), stream.Reader, nil, nil)
	go w.watchHalfOpen()
	go w.ackHeartbeat()
	return w
}

func (m *ClientWorker) IsSuspended() bool {
	g := m.gate.Load()
	if g == nil {
		return false
	}
	return g.isSuspended()
}

func (m *ClientWorker) enterSuspend() {
	m.suspMu.Lock()
	firstEntry := m.suspendEnd.IsZero()
	if firstEntry {
		timeout := m.resume.SuspendTimeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		m.suspendEnd = time.Now().Add(timeout)
	}
	m.suspMu.Unlock()

	m.rx.seal()
	changed := true
	if g := m.gate.Load(); g != nil {
		changed = g.setSuspended(true)
	}
	if firstEntry || changed {
		errors.LogInfo(context.Background(), "multiplex resume: suspend worker token ", tokenString(m.token), " sessions ", m.ActiveConnections())
	}
	m.cancelPhys()
	m.interruptPhys()
}

func (m *ClientWorker) suspendDeadline() time.Time {
	m.suspMu.Lock()
	defer m.suspMu.Unlock()
	if m.suspendEnd.IsZero() {
		return time.Now().Add(10 * time.Second)
	}
	return m.suspendEnd
}

func (m *ClientWorker) clearSuspendedForEpoch(expectedEpoch, peerRx uint64) bool {
	g := m.gate.Load()
	if g != nil && !g.clearSuspendedForEpoch(expectedEpoch, peerRx) {
		return false
	}
	m.suspMu.Lock()
	if g == nil || g.targetEpoch.Load() == expectedEpoch {
		m.suspendEnd = time.Time{}
	}
	m.suspMu.Unlock()
	select {
	case m.reboundCh <- struct{}{}:
	default:
	}
	return true
}

func (m *ClientWorker) startSupervisor() {
	if m.open == nil || m.Closed() {
		return
	}
	if !m.supervising.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer func() {
			m.supervising.Store(false)
			if !m.Closed() && m.IsSuspended() && !time.Now().After(m.suspendDeadline()) {
				m.startSupervisor()
			}
		}()
		delays := m.resume.RedialDelays
		if len(delays) == 0 {
			delays = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}
		}
		di := 0
		for {
			if m.Closed() || !m.IsSuspended() {
				return
			}
			rem := time.Until(m.suspendDeadline())
			if rem <= 0 {
				m.cancel(io.ErrClosedPipe)
				return
			}
			dl := delays[di%len(delays)]
			di++
			if dl > rem {
				dl = rem
			}
			t := time.NewTimer(dl)
			select {
			case <-m.ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			if m.Closed() || !m.IsSuspended() {
				return
			}
			if time.Now().After(m.suspendDeadline()) {
				m.cancel(io.ErrClosedPipe)
				return
			}
			m.redialAttempt()
		}
	}()
}

func (m *ClientWorker) redialAttempt() {
	if m.Closed() || !m.IsSuspended() || m.open == nil {
		return
	}
	select {
	case <-m.negReply:
	default:
	}
	select {
	case <-m.reboundCh:
	default:
	}

	wait := 8 * time.Second
	rem := time.Until(m.suspendDeadline())
	if rem <= 0 {
		return
	}
	if rem < wait {
		wait = rem
	}

	attemptCtx, attemptCancel := context.WithCancel(m.ctx)
	dialTimer := time.AfterFunc(wait, attemptCancel)
	physCtx, physLink, err := m.open(attemptCtx)
	if !dialTimer.Stop() && err == nil {
		err = context.DeadlineExceeded
	}
	if err != nil {
		attemptCancel()
		if physLink != nil {
			common.Interrupt(physLink.Reader)
			common.Interrupt(physLink.Writer)
		}
		return
	}
	if m.Closed() || !m.IsSuspended() {
		attemptCancel()
		common.Interrupt(physLink.Reader)
		common.Interrupt(physLink.Writer)
		return
	}

	myEpoch := m.epoch.Add(1)
	m.rx.seal()
	snapRx, snapTip := m.rx.tipSnapshot()
	errors.LogInfo(context.Background(), "multiplex resume: redial token ", tokenString(m.token), " epoch ", myEpoch, " snapRx ", snapRx)
	traceLogRecv("redial", snapRx)

	payload := encodeResume(ResumePayload{
		Token:   m.token,
		Epoch:   myEpoch,
		RxCount: snapRx,
		Hash:    snapTip,
		HasHash: true,
	})
	if err := writeControlFrame(physLink.Writer, SessionStatusResume, payload); err != nil {
		attemptCancel()
		common.Interrupt(physLink.Reader)
		common.Interrupt(physLink.Writer)
		return
	}

	if g := m.gate.Load(); g != nil {
		ep := g.swapTarget(physLink.Writer)
		m.targetEpoch.Store(ep)
	}
	gen := m.rx.newGeneration()
	m.replacePhys(*physLink, attemptCancel)

	runDone := make(chan struct{})
	go m.carrier.runPhys(physCtx, gen, physLink.Reader, nil, runDone)

	rem = time.Until(m.suspendDeadline())
	if rem <= 0 {
		attemptCancel()
		common.Interrupt(physLink.Reader)
		common.Interrupt(physLink.Writer)
		return
	}
	if rem < wait {
		wait = rem
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-runDone:
	case <-m.ctx.Done():
		attemptCancel()
	case <-m.negReply:
		attemptCancel()
		common.Interrupt(physLink.Reader)
		common.Interrupt(physLink.Writer)
	case <-m.reboundCh:
	case <-timer.C:
		if m.IsSuspended() && m.rebindAcceptedEpoch.Load() != myEpoch {
			attemptCancel()
			common.Interrupt(physLink.Reader)
			common.Interrupt(physLink.Writer)
		}
	}
}

func (m *ClientWorker) handleClientResumeReply(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !m.resume.Enabled {
		return nonParkable(errors.New("unexpected resume status"))
	}
	if !meta.Option.Has(OptionData) {
		return nil
	}
	raw, err := readControlFrame(reader)
	if err != nil {
		if strings.Contains(err.Error(), "control frame too large") {
			return nonParkable(err)
		}
		return err
	}
	if len(raw) < minResumePayloadLen {
		return nonParkable(errors.New("short resume payload"))
	}
	rp, err := decodeResume(raw)
	if err != nil {
		return nonParkable(err)
	}
	if rp.Token != m.token {
		return nonParkable(errors.New("resume token mismatch"))
	}
	prevSaw := m.sawResumeReply.Swap(true)
	if m.tag != "" {
		clearV2Fails(m.tag)
	}
	curEpoch := m.epoch.Load()
	if rp.Epoch == 0 {
		g := m.gate.Load()
		if !prevSaw && m.IsSuspended() && rp.RxCount == 0 && m.rx.Value() == 0 && (g == nil || g.ackedCount() == 0) {
			rp.Epoch = curEpoch
		} else {
			select {
			case m.negReply <- struct{}{}:
			default:
			}
			return nil
		}
	}
	if rp.Epoch != curEpoch || !m.IsSuspended() {
		return nil
	}
	g := m.gate.Load()
	if g != nil && rp.RxCount > g.TxCount() {
		return nonParkable(errors.New("resume count beyond sent"))
	}
	if rp.HasHash && g != nil {
		if ok, drift, local := g.verifyRxHash(rp.RxCount, rp.Hash); drift {
			errors.LogWarning(context.Background(), "multiplex resume: RESUME DRIFT token ", tokenString(m.token), " rx ", rp.RxCount, " peer ", rp.Hash, " local ", local)
			return nonParkable(errors.New("resume content drift"))
		} else if !ok {
			errors.LogInfo(context.Background(), "multiplex resume: hash outside retained window, skipping drift check")
		}
	}
	if m.rebindAcceptedEpoch.Swap(curEpoch) == curEpoch {
		return nil
	}
	flushEpoch := m.targetEpoch.Load()
	go func() {
		flushed := 0
		if g := m.gate.Load(); g != nil {
			sent := g.TxCount()
			if err := g.flushSinceEpoch(rp.RxCount, flushEpoch); err != nil {
				errors.LogInfoInner(context.Background(), err, "multiplex resume: rebind flush failed")
				if err != errStaleEpoch {
					m.enterSuspend()
				}
				return
			}
			if !m.clearSuspendedForEpoch(flushEpoch, rp.RxCount) {
				errors.LogInfo(context.Background(), "multiplex resume: stale rebind flush skipped unsuspend token ", tokenString(m.token))
				return
			}
			if sent > rp.RxCount {
				flushed = int(sent - rp.RxCount)
			}
		} else {
			m.clearSuspendedForEpoch(flushEpoch, rp.RxCount)
		}
		errors.LogInfo(context.Background(), "multiplex resume: reattached token ", tokenString(m.token), " replayed ", flushed, " frames")
	}()
	return nil
}

func (m *ClientWorker) handleStatusAck(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !m.resume.Enabled {
		return nonParkable(errors.New("unexpected ack status"))
	}
	if !meta.Option.Has(OptionData) {
		return nil
	}
	raw, err := readControlFrame(reader)
	if err != nil {
		if strings.Contains(err.Error(), "control frame too large") {
			return nonParkable(err)
		}
		return err
	}
	if len(raw) < minAckPayloadLen {
		return nonParkable(errors.New("short ack payload"))
	}
	ap, err := decodeAck(raw)
	if err != nil {
		return nonParkable(err)
	}
	if g := m.gate.Load(); g != nil {
		if ap.RxCount > g.TxCount() {
			errors.LogWarning(context.Background(), "multiplex resume: ack count beyond sent token ", tokenString(m.token), " rx ", ap.RxCount, " tx ", g.TxCount())
			return nonParkable(errors.New("ack count beyond sent"))
		}
		g.ack(ap.RxCount)
		if ap.HasHash {
			if ok, drift, local := g.verifyRxHash(ap.RxCount, ap.Hash); drift {
				errors.LogWarning(context.Background(), "multiplex resume: RESUME DRIFT token ", tokenString(m.token), " rx ", ap.RxCount, " peer ", ap.Hash, " local ", local)
				return nonParkable(errors.New("resume content drift"))
			} else if !ok {
				errors.LogInfo(context.Background(), "multiplex resume: hash outside retained window, skipping drift check")
			}
		}
	}
	return nil
}

func (m *ClientWorker) watchHalfOpen() {
	timeout := m.resume.AckTimeout
	if timeout <= 0 {
		timeout = 4 * time.Second
	}
	tick := 2 * time.Second
	if timeout/2 < tick {
		tick = timeout / 2
	}
	if tick < 50*time.Millisecond {
		tick = 50 * time.Millisecond
	}
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-t.C:
		}
		g := m.gate.Load()
		if g == nil || m.IsSuspended() || m.Closed() {
			continue
		}
		idle := time.Since(g.lastAckRecv())
		if halfOpenTripped(g.UnackedBytes(), idle, g.unackedAge(), timeout) {
			m.halfOpenTriggered.Store(true)
			m.enterSuspend()
			m.startSupervisor()
		}
	}
}

func (m *ClientWorker) ackHeartbeat() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-t.C:
		}
		g := m.gate.Load()
		if g == nil || m.IsSuspended() || m.ActiveConnections() == 0 {
			continue
		}
		m.ackMu.mu.Lock()
		count, tip := m.rx.tipSnapshot()
		if count > m.ackMu.lastSent {
			m.ackMu.lastSent = count
		}
		m.ackMu.lastTime = time.Now()
		m.ackMu.mu.Unlock()
		g.writeAck(count, tip)
	}
}
