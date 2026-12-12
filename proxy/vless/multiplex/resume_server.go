package multiplex

// Server-side Resume/Ack handling, park-for-resume, adoption, half-open
// watchdog, and ack heartbeat.

import (
	"context"
	"strings"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
)

func (w *ServerWorker) tokenString() string {
	w.rsMu.Lock()
	t := w.resumeToken
	w.rsMu.Unlock()
	return tokenString(t)
}

func (w *ServerWorker) gateTx() uint64 {
	if g := w.gate.Load(); g != nil {
		return g.TxCount()
	}
	return 0
}

func (w *ServerWorker) adoptEntry(ctx context.Context, rp ResumePayload, entry *suspendedWorker) error {
	if ch := entry.quiesced; ch != nil {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
		}
	}
	if rp.HasHash {
		if g := entry.gate; g != nil {
			if ok, drift, local := g.verifyRxHash(rp.RxCount, rp.Hash); drift {
				errors.LogWarning(ctx, "multiplex resume: RESUME DRIFT token ", tokenString(rp.Token), " rx ", rp.RxCount, " peer ", rp.Hash, " local ", local)
				closeParkedSessions(entry)
				return nonParkable(errors.New("resume content drift"))
			} else if !ok {
				errors.LogInfo(ctx, "multiplex resume: hash outside retained window, skipping drift check")
			}
		}
	}

	var reparented []*Session
	for _, s := range entry.sessions {
		if s == nil {
			continue
		}
		var ok bool
		if old := s.getParent(); old != nil && old != w.carrier {
			old.Lock()
			ok = s.reparent(w.carrier)
			old.Unlock()
		} else {
			ok = s.reparent(w.carrier)
		}
		if ok {
			reparented = append(reparented, s)
		}
	}

	var adopted []*Session
	w.Lock()
	for _, s := range reparented {
		if s.phase == outputDone && !s.hasPendingEnd() {
			continue
		}
		w.sessions[s.ID] = s
		if s.phase == outputOpen {
			w.active++
		}
		if s.phase == outputDone && s.hasPendingEnd() {
			w.queueReadyLocked(s)
		}
		adopted = append(adopted, s)
	}
	w.Unlock()

	if entry.oldCarrier != nil {
		XTCPManager.rebindCarrier(entry.oldCarrier, w.carrier)
	}

	for _, s := range adopted {
		if s.isReadyToWrite() {
			w.Lock()
			if w.sessions[s.ID] == s {
				w.queueReadyLocked(s)
			}
			w.Unlock()
		}
	}

	w.rx.restore(entry.rx, entry.tipRx)
	traceLogRecv("adopt", entry.rx)
	traceLogSendWindow("adopt", rp.RxCount)
	traceDumpAdopt("", entry.rx, rp.RxCount)

	var flushEpoch uint64
	w.rsMu.Lock()
	if entry.gate != nil {
		w.gate.Store(entry.gate)
		flushEpoch = entry.gate.swapTarget(w.link.Writer)
		if entry.done != nil {
			entry.gate.swapDone(entry.done.wait())
		}
	}
	w.resumeToken = rp.Token
	w.resumeEpoch = rp.Epoch
	w.resumeHasToken = true
	w.resumeUser = entry.user
	w.resumeDone = entry.done
	liveRegAdd(rp.Token, w, rp.Epoch, entry.user)
	if w.gate.Load() == nil {
		g := newCarrierGate(w.link.Writer, w.ctx.Done(), DefaultResumePolicy())
		g.dir = "down"
		if w.resumeDone != nil {
			g.swapDone(w.resumeDone.wait())
		}
		flushEpoch = g.targetEpoch.Load()
		w.gate.Store(g)
	}
	w.rsMu.Unlock()

	if g := w.gate.Load(); g != nil {
		g.SetLabel(tokenString(rp.Token))
		g.touchAckTime()
		g.setOnCarrierError(func() {
			w.parkForResume(context.Background())
		})
		go w.watchHalfOpen()
		go w.ackHeartbeat()
	}

	replyRx, replyTip := w.rx.tipSnapshot()
	rpayload := encodeResume(ResumePayload{
		Token:   rp.Token,
		Epoch:   rp.Epoch,
		RxCount: replyRx,
		Hash:    replyTip,
		HasHash: true,
	})
	if err := writeControlFrame(w.link.Writer, SessionStatusResume, rpayload); err != nil {
		return err
	}

	go func() {
		replayed := 0
		if g := w.gate.Load(); g != nil {
			sent := g.TxCount()
			if err := g.flushSinceEpoch(rp.RxCount, flushEpoch); err != nil {
				errors.LogInfoInner(context.Background(), err, "multiplex resume: rebind flush failed")
				return
			}
			if !g.ackAndUnsuspend(flushEpoch, rp.RxCount) {
				errors.LogInfo(context.Background(), "multiplex resume: stale rebind flush skipped unsuspend token ", tokenString(rp.Token), " epoch ", rp.Epoch)
				return
			}
			if sent > rp.RxCount {
				replayed = int(sent - rp.RxCount)
			}
		}
		errors.LogInfo(context.Background(), "multiplex resume: adopted token ", tokenString(rp.Token), " epoch ", rp.Epoch, " replayed ", replayed, " frames")
	}()
	return nil
}

func (w *ServerWorker) handleStatusResume(ctx context.Context, meta *FrameMetadata, reader *buf.BufferedReader) error {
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

	entry, found, err := hsAdopt(rp.Token, func(e *suspendedWorker) error {
		return validateRebind(e.tx, e.epoch, e.user, rp, w.localUser)
	})
	if err != nil {
		return nonParkable(err)
	}
	if found {
		return w.adoptEntry(ctx, rp, entry)
	}

	if lw := liveStaleFor(rp.Token, rp.Epoch, w.localUser); lw != nil && lw != w {
		lw.parkForResume(ctx)
		entry, found, err := hsAdopt(rp.Token, func(e *suspendedWorker) error {
			return validateRebind(e.tx, e.epoch, e.user, rp, w.localUser)
		})
		if err != nil {
			return nonParkable(err)
		}
		if found {
			errors.LogInfo(ctx, "multiplex resume: force-parked stale carrier for token ", tokenString(rp.Token), " epoch ", rp.Epoch)
			return w.adoptEntry(ctx, rp, entry)
		}
	}

	w.rsMu.Lock()
	w.resumeToken = rp.Token
	w.resumeEpoch = rp.Epoch
	w.resumeHasToken = true
	w.resumeUser = w.localUser
	liveRegAdd(rp.Token, w, rp.Epoch, w.localUser)
	if w.gate.Load() == nil {
		g := newCarrierGate(w.link.Writer, w.ctx.Done(), DefaultResumePolicy())
		g.dir = "down"
		if w.resumeDone == nil {
			w.resumeDone = newTokenDone()
		}
		g.swapDone(w.resumeDone.wait())
		g.setOnCarrierError(func() {
			w.parkForResume(context.Background())
		})
		w.gate.Store(g)
		go w.watchHalfOpen()
		go w.ackHeartbeat()
	}
	w.rsMu.Unlock()
	if g := w.gate.Load(); g != nil {
		g.SetLabel(tokenString(rp.Token))
	}

	negRx, negTip := w.rx.tipSnapshot()
	rpayload := encodeResume(ResumePayload{
		Token:   rp.Token,
		Epoch:   0,
		RxCount: negRx,
		Hash:    negTip,
		HasHash: true,
	})
	if err := writeControlFrame(w.link.Writer, SessionStatusResume, rpayload); err != nil {
		return err
	}
	return nil
}

func (w *ServerWorker) parkForResume(ctx context.Context) bool {
	w.rsMu.Lock()
	defer w.rsMu.Unlock()
	if w.parkOnce.Load() {
		return true
	}
	if !w.resumeHasToken {
		return false
	}
	w.Lock()
	if w.active == 0 {
		w.Unlock()
		return false
	}
	w.parkOnce.Store(true)
	snap := w.rx.sealAndSnapshot()
	_, snapTip := w.rx.tipSnapshot()
	traceLogRecv("park", snap)

	parkedSessions := w.sessions
	parkedActive := w.active
	w.sessions = make(map[uint16]*Session)
	w.ready = make(map[uint16]*Session)
	w.active = 0
	w.unknown = 0
	w.control.Broadcast()
	w.Unlock()

	user := w.resumeUser
	if user == "" {
		user = w.localUser
	}
	if w.resumeDone == nil {
		w.resumeDone = newTokenDone()
	}
	g := w.gate.Load()
	if g != nil {
		g.setSuspended(true)
		g.swapDone(w.resumeDone.wait())
	}
	liveRegRemove(w.resumeToken, w)
	hsPut(w.resumeToken, &suspendedWorker{
		sessions:   parkedSessions,
		active:     parkedActive,
		oldCarrier: w.carrier,
		gate:       g,
		tx:         w.gateTx(),
		rx:         snap,
		tipRx:      snapTip,
		epoch:      w.resumeEpoch,
		user:       user,
		done:       w.resumeDone,
		quiesced:   w.quiesced,
	})
	w.interruptPhys()
	errors.LogInfo(ctx, "multiplex resume: parked ", parkedActive, " sessions token ", tokenString(w.resumeToken), " epoch ", w.resumeEpoch, " for rebind")
	return true
}

func (w *ServerWorker) handleStatusAck(meta *FrameMetadata, reader *buf.BufferedReader) error {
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
	if g := w.gate.Load(); g != nil {
		if ap.RxCount > g.TxCount() {
			errors.LogWarning(context.Background(), "multiplex resume: ack count beyond sent token ", w.tokenString(), " rx ", ap.RxCount, " tx ", g.TxCount())
			return nonParkable(errors.New("ack count beyond sent"))
		}
		g.ack(ap.RxCount)
		if ap.HasHash {
			if ok, drift, local := g.verifyRxHash(ap.RxCount, ap.Hash); drift {
				errors.LogWarning(context.Background(), "multiplex resume: RESUME DRIFT token ", w.tokenString(), " rx ", ap.RxCount, " peer ", ap.Hash, " local ", local)
				return nonParkable(errors.New("resume content drift"))
			} else if !ok {
				errors.LogInfo(context.Background(), "multiplex resume: hash outside retained window, skipping drift check")
			}
		}
	}
	return nil
}

func (w *ServerWorker) watchHalfOpen() {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-t.C:
		}
		if w.parkOnce.Load() || w.Closed() {
			return
		}
		g := w.gate.Load()
		if g == nil || g.isSuspended() {
			continue
		}
		idle := time.Since(g.lastAckRecv())
		if halfOpenTripped(g.UnackedBytes(), idle, g.unackedAge(), 4*time.Second) {
			w.parkForResume(context.Background())
			return
		}
	}
}

func (w *ServerWorker) ackHeartbeat() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-t.C:
		}
		if w.parkOnce.Load() {
			return
		}
		g := w.gate.Load()
		if g == nil || w.ActiveConnections() == 0 {
			continue
		}
		w.ackMu.mu.Lock()
		count, tip := w.rx.tipSnapshot()
		if count > w.ackMu.lastSent {
			w.ackMu.lastSent = count
		}
		w.ackMu.lastTime = time.Now()
		w.ackMu.mu.Unlock()
		g.writeAck(count, tip)
	}
}
