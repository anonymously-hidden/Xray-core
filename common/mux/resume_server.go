package mux

// Server-side Resume/Ack handling. Resume arrives as the first frame of a
// fresh v2 carrier and rebinds a suspended worker's sessions; Ack only
// advances accounting.

import (
	"context"
	"time"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
)

// maybeSendAck emits Ack{rxCount, tip} throttled, via the gate once present.
// A trailing ack is scheduled when rate-limited with unacked rx, so a
// burst's last frame is never left unacked: without it the peer's
// half-open detector would trip on a healthy-but-quiet carrier.
func (w *ServerWorker) maybeSendAck() {
	if w.gate.Load() == nil {
		return
	}
	intervalMs := int64(500)
	interval := time.Duration(intervalMs) * time.Millisecond
	now := time.Now()
	w.ackMu.mu.Lock()
	count, tip := w.rx.tipSnapshot()
	advanced := count != w.ackMu.lastSent
	// Frame-count trigger: bulk traffic must not wait out the whole
	// timer per window; combined with the timer below this bounds both
	// ack latency and ack rate. 8 frames ≈ a quarter of the default
	// per-stream window, so a lone bulk stream still acks promptly.
	if advanced && (count-w.ackMu.lastSent >= 8 || now.Sub(w.ackMu.lastTime) >= interval) {
		w.ackMu.lastSent = count
		w.ackMu.lastTime = now
		w.ackMu.mu.Unlock()
		if g := w.gate.Load(); g != nil {
			g.writeAck(count, tip)
		}
		return
	}
	if advanced && !w.ackMu.pending {
		w.ackMu.pending = true
		wait := interval - now.Sub(w.ackMu.lastTime)
		w.ackMu.mu.Unlock()
		time.AfterFunc(wait, w.sendTrailingAck)
		return
	}
	w.ackMu.mu.Unlock()
}

// sendTrailingAck emits the delayed ack scheduled by maybeSendAck.
func (w *ServerWorker) sendTrailingAck() {
	w.ackMu.mu.Lock()
	w.ackMu.pending = false
	count, tip := w.rx.tipSnapshot()
	if count == w.ackMu.lastSent {
		w.ackMu.mu.Unlock()
		return
	}
	w.ackMu.lastSent = count
	w.ackMu.lastTime = time.Now()
	w.ackMu.mu.Unlock()
	if g := w.gate.Load(); g != nil {
		g.writeAck(count, tip)
	}
}

// liveStaleFor reports whether a live worker under the same token is a
// stale carrier for this Resume: strictly older epoch, same user binding.
// Checked under the live worker's rsMu; the registry lock must NOT be
// held here (see liveReg rules).
func liveStaleFor(lw *ServerWorker, rp ResumePayload, user string) bool {
	lw.rsMu.Lock()
	defer lw.rsMu.Unlock()
	if rp.Epoch <= lw.resumeEpoch {
		return false
	}
	u := lw.resumeUser
	if u == "" {
		u = lw.localUser
	}
	return u == user
}

// adoptEntry rebinds a validated handover entry onto this worker: table,
// gate, rx baseline, reply, and retained flush. Shared by the normal
// adopt path and the force-park path.
func (w *ServerWorker) adoptEntry(rp ResumePayload, entry *suspendedWorker) error {
	// The old run loop may still be delivering (it exits only when
	// its carrier errors): wait for its quiesce before adopting, or
	// its late deliveries land out of order with our replay.
	if ch := entry.quiesced; ch != nil {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
		}
	}
	// Adopt the parked table, gate (with retain store) and rx baseline.
	// Fail closed on content drift: the peer's (rx, hash) tip must match
	// our sent history. A mismatch means the streams diverged (silent
	// corruption); close instead of replaying into it. Outside the
	// retained window the check is impossible — log and proceed.
	if rp.HasHash {
		if g := entry.gate; g != nil {
			if ok, drift, local := g.verifyRxHash(rp.RxCount, rp.Hash); drift {
				errors.LogWarning(context.Background(), "mux resume: RESUME DRIFT token ", tokenString(rp.Token), " rx ", rp.RxCount, " peer ", rp.Hash, " local ", local)
				closeEntry(entry)
				return nonParkable(errors.New("resume content drift"))
			} else if !ok {
				errors.LogInfo(context.Background(), "mux resume: hash outside retained window, skipping drift check")
			}
		}
	}
	entry.manager.Reparent(w.sessionManager.Load())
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
	liveRegPut(rp.Token, w, rp.Epoch, entry.user)
	if w.gate.Load() == nil {
		g := newCarrierGate(w.link.Writer, w.done.Wait(), DefaultResumePolicy())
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
	}
	// Re-arm onto this worker: the adopted gate still points at the
	// parking worker's park callback (a no-op on its empty manager),
	// which would leave write errors spinning instead of parking.
	// Refresh the half-open clock before starting watchHalfOpen so a long
	// park+replay window doesn't trip the detector on the fresh carrier.
	if g := w.gate.Load(); g != nil {
		g.touchAckTime()
		g.setOnCarrierError(func() {
			w.parkForResume(context.Background())
		})
		go w.watchHalfOpen()
		go w.ackHeartbeat()
	}
	// Reply with our rx so the client replays exactly what we
	// missed, then flush our retained suffix past the client's rx,
	// and only then unsuspend: live writes must never precede the
	// replay, or the peer double-counts. Count and tip come from one
	// atomic snapshot so they can never describe different instants.
	replyRx, replyTip := w.rx.tipSnapshot()
	reply := FrameMetadata{SessionStatus: SessionStatusResume}
	reply.Option.Set(OptionData)
	rpayload := encodeResume(ResumePayload{Token: rp.Token, Epoch: rp.Epoch, RxCount: replyRx, Hash: replyTip, HasHash: true})
	if err := writeMetaWithFrame(w.link.Writer, reply, buf.MultiBuffer{rpayload}); err != nil {
		return err
	}
	replayed := 0
	// Flush runs off the reader loop (bidirectional unacked data
	// above the pipe buffers would deadlock two inline flushes).
	// The carrier stays readable meanwhile.
	go func() {
		if g := w.gate.Load(); g != nil {
			sent := g.TxCount()
			if err := g.flushSinceEpoch(rp.RxCount, flushEpoch); err != nil {
				errors.LogInfoInner(context.Background(), err, "mux resume: rebind flush failed")
				return
			}
			// Free what the peer confirms, advance the ack clock, and
			// unsuspend atomically only if our target epoch is still live.
			if !g.ackAndUnsuspend(flushEpoch, rp.RxCount) {
				errors.LogInfo(context.Background(), "mux resume: stale rebind flush skipped unsuspend token ", tokenString(rp.Token), " epoch ", rp.Epoch)
				return
			}
			if sent > rp.RxCount {
				replayed = int(sent - rp.RxCount)
			}
		}
		errors.LogInfo(context.Background(), "mux resume: adopted token ", tokenString(rp.Token), " epoch ", rp.Epoch, " replayed ", replayed, " frames")
	}()
	return nil
}

func (w *ServerWorker) handleStatusResume(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !meta.Option.Has(OptionData) {
		return nil
	}
	raw, err := readControlFrame(reader)
	if err != nil {
		if err == errFrameTooLarge {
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

	// Rebind takes precedence over announce: a fresh carrier bearing a
	// parked token reattaches sessions. Validated and consumed under a
	// single lock so concurrent rebinds can't both pass.
	entry, found, err := hsAdopt(rp.Token, func(e *suspendedWorker) error {
		return validateRebind(e.tx, e.epoch, e.user, rp, w.localUser)
	})
	if err != nil {
		return nonParkable(err)
	}
	if found {
		return w.adoptEntry(rp, entry)
	}

	// Unknown token: either a fresh announce, or a redial racing a park
	// (half-open: the old carrier still looks alive server-side). Check
	// the live registry first: a live worker under the same token with an
	// older epoch is the stale carrier — force-park it and adopt at once
	// instead of answering epoch-0 and wasting a redial cycle.
	if lw := liveRegFind(rp.Token); lw != nil && lw != w && liveStaleFor(lw, rp, w.localUser) {
		lw.parkForResume(context.Background())
		entry, found, err := hsAdopt(rp.Token, func(e *suspendedWorker) error {
			return validateRebind(e.tx, e.epoch, e.user, rp, w.localUser)
		})
		if err != nil {
			return nonParkable(err)
		}
		if found {
			errors.LogInfo(context.Background(), "mux resume: force-parked stale carrier for token ", tokenString(rp.Token), " epoch ", rp.Epoch)
			return w.adoptEntry(rp, entry)
		}
	}
	// Truly unknown: a fresh announce, or a redial the park hasn't
	// reached yet. Answer with epoch 0 ("nothing parked") instead of
	// silence so the client retries on cadence instead of stalling one
	// redial for 8s. The client ignores epoch-0 replies without resuming.
	w.rsMu.Lock()
	w.resumeToken = rp.Token
	w.resumeEpoch = rp.Epoch
	w.resumeHasToken = true
	w.resumeUser = w.localUser
	liveRegPut(rp.Token, w, rp.Epoch, w.localUser)
	if w.gate.Load() == nil {
		g := newCarrierGate(w.link.Writer, w.done.Wait(), DefaultResumePolicy())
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
	reply := FrameMetadata{SessionStatus: SessionStatusResume}
	reply.Option.Set(OptionData)
	negRx, negTip := w.rx.tipSnapshot()
	rpayload := encodeResume(ResumePayload{Token: rp.Token, Epoch: 0, RxCount: negRx, Hash: negTip, HasHash: true})
	if err := writeMetaWithFrame(w.link.Writer, reply, buf.MultiBuffer{rpayload}); err != nil {
		return err
	}
	return nil
}

func (w *ServerWorker) handleStatusAck(meta *FrameMetadata, reader *buf.BufferedReader) error {
	if !meta.Option.Has(OptionData) {
		return nil
	}
	raw, err := readControlFrame(reader)
	if err != nil {
		if err == errFrameTooLarge {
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
			errors.LogWarning(context.Background(), "mux resume: ack count beyond sent token ", w.tokenString(), " rx ", ap.RxCount, " tx ", g.TxCount())
			return nonParkable(errors.New("ack count beyond sent"))
		}
		g.ack(ap.RxCount)
		if ap.HasHash {
			if ok, drift, local := g.verifyRxHash(ap.RxCount, ap.Hash); drift {
				errors.LogWarning(context.Background(), "mux resume: RESUME DRIFT token ", w.tokenString(), " rx ", ap.RxCount, " peer ", ap.Hash, " local ", local)
				return nonParkable(errors.New("resume content drift"))
			} else if !ok {
				errors.LogInfo(context.Background(), "mux resume: hash outside retained window, skipping drift check")
			}
		}
	}
	return nil
}

// watchHalfOpen forces park when bytes sit unacked past AckTimeout.
func (w *ServerWorker) watchHalfOpen() {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-w.done.Wait():
			return
		case <-t.C:
		}
		if w.parkOnce.Load() || w.done.Done() {
			return
		}
		g := w.gate.Load()
		if g == nil || g.isSuspended() {
			continue
		}
		idle := time.Since(g.lastAckRecv())
		if halfOpenTripped(g.UnackedBytes(), idle, g.unackedAge(), 4*time.Second) {
			// Park via a synthetic path: reuse run()'s park by closing
			// nothing, just parking directly.
			w.parkForResume(context.Background())
			return
		}
	}
}

// ackHeartbeat: server twin of ClientWorker.ackHeartbeat. Stops when this
// worker parks (the adopting worker runs its own heartbeat on the shared gate,
// so a parked worker must never keep sending its stale rx).
func (w *ServerWorker) ackHeartbeat() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-w.done.Wait():
			return
		case <-t.C:
		}
		if w.parkOnce.Load() {
			return
		}
		g := w.gate.Load()
		if g == nil || w.sessionManager.Load().Size() == 0 {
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
