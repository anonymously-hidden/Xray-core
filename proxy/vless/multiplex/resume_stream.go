package multiplex

// Suspend-capable carrier gate: owns the transmit counter, bounded retain
// buffer, and suspend/replay state between session writers and the carrier.

import (
	"context"
	"hash/crc32"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xtls/xray-core/common/bitmask"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/serial"
)

func countedFrame(status SessionStatus, opt bitmask.Byte, metaLen int, netByte byte, hasNet bool) bool {
	switch status {
	case SessionStatusNew:
		return hasNet && netByte != byte(TargetNetworkUDP)
	case SessionStatusKeep:
		if !opt.Has(OptionData) {
			return false
		}
		if !opt.Has(OptionSeq) && hasNet && netByte == byte(TargetNetworkUDP) {
			return false
		}
		return true
	case SessionStatusEnd:
		return true
	default:
		return false
	}
}

func parseMetaPrefix(b []byte) (status SessionStatus, opt bitmask.Byte, metaLen int, netByte byte, hasNet bool, ok bool) {
	if len(b) < 6 {
		return 0, 0, 0, 0, false, false
	}
	metaLen = int(uint16(b[0])<<8 | uint16(b[1]))
	if len(b) < 2+metaLen {
		return 0, 0, 0, 0, false, false
	}
	status = SessionStatus(b[4])
	opt = bitmask.Byte(b[5])
	if metaLen > 4 {
		netByte = b[6]
		hasNet = true
	}
	return status, opt, metaLen, netByte, hasNet, true
}

func writeMetaWithFrame(writer buf.Writer, meta FrameMetadata, data buf.MultiBuffer) error {
	frame := buf.New()
	if len(data) == 1 {
		frame.UDP = data[0].UDP
	}
	if err := meta.WriteTo(frame); err != nil {
		frame.Release()
		buf.ReleaseMulti(data)
		return err
	}
	if _, err := serial.WriteUint16(frame, uint16(data.Len())); err != nil {
		frame.Release()
		buf.ReleaseMulti(data)
		return err
	}
	mb2 := make(buf.MultiBuffer, 0, len(data)+1)
	mb2 = append(mb2, frame)
	mb2 = append(mb2, data...)
	return writer.WriteMultiBuffer(mb2)
}

var errStaleEpoch = errors.New("stale carrier epoch")

type retainedFrame struct {
	seq      uint64
	sid      uint16
	raw      []byte
	storedAt time.Time
	h        uint64
}

type carrierGate struct {
	mu        sync.Mutex
	suspended bool
	done      <-chan struct{}
	target    buf.Writer
	policy    ResumePolicy

	// sendMu serializes store+forward so wire order matches seq order.
	// Ack accounting and flush never take sendMu.
	sendMu sync.Mutex

	tx             Counter
	frames         []retainedFrame
	storedByte     int64
	streamBytes    map[uint16]int64
	lastFlushMax   uint64
	lastFlushEpoch uint64
	hashTip        uint64
	hashTipSeq     uint64
	hashBase       uint64
	hashBaseSeq    uint64
	onCarrierError func()

	// flushMu serializes rebind flushes against live writers' coverage check+write.
	flushMu     sync.Mutex
	targetEpoch atomic.Uint64
	activeFlush atomic.Int64
	flushID     atomic.Uint64
	label       atomic.Value // string
	dir         string

	ackCh          chan struct{}
	resumeCh       chan struct{}
	pendingAck     uint64
	pendingHash    uint64
	hasPending     bool
	ackEmitRunning bool
	ackEmitPending bool
	ackEmitRx      uint64
	ackEmitHash    uint64

	ackRecvMu   sync.Mutex
	lastAckTime time.Time
}

func newCarrierGate(target buf.Writer, done <-chan struct{}, policy ResumePolicy) *carrierGate {
	if !policy.Enabled {
		policy = DisabledPolicy()
	} else {
		def := DefaultResumePolicy()
		if policy.MaxStreamBuffer <= 0 {
			policy.MaxStreamBuffer = def.MaxStreamBuffer
		}
		if policy.MaxWorkerBuffer <= 0 {
			policy.MaxWorkerBuffer = def.MaxWorkerBuffer
		}
	}
	return &carrierGate{
		target:      target,
		done:        done,
		policy:      policy,
		streamBytes: make(map[uint16]int64),
		ackCh:       make(chan struct{}),
		resumeCh:    make(chan struct{}),
		lastAckTime: time.Now(),
	}
}

func (g *carrierGate) notifyAck() {
	g.mu.Lock()
	close(g.ackCh)
	g.ackCh = make(chan struct{})
	g.mu.Unlock()
}

func (g *carrierGate) notifyResume() {
	g.mu.Lock()
	close(g.resumeCh)
	g.resumeCh = make(chan struct{})
	g.mu.Unlock()
}

func (g *carrierGate) swapDone(done <-chan struct{}) {
	g.mu.Lock()
	g.done = done
	close(g.ackCh)
	g.ackCh = make(chan struct{})
	close(g.resumeCh)
	g.resumeCh = make(chan struct{})
	g.mu.Unlock()
}

func (g *carrierGate) isSuspended() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.suspended
}

func (g *carrierGate) touchAckTime() {
	g.ackRecvMu.Lock()
	g.lastAckTime = time.Now()
	g.ackRecvMu.Unlock()
}

func (g *carrierGate) TxCount() uint64 { return g.tx.Value() }

func (g *carrierGate) ackedCount() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hashBaseSeq
}

func (g *carrierGate) UnackedBytes() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.storedByte
}

func (g *carrierGate) setSuspended(s bool) bool {
	g.mu.Lock()
	changed := g.suspended != s
	g.suspended = s
	if s {
		g.targetEpoch.Add(1)
	}
	g.mu.Unlock()
	if !s {
		g.notifyResume()
	}
	return changed
}

func (g *carrierGate) swapTarget(t buf.Writer) uint64 {
	g.mu.Lock()
	g.target = t
	ep := g.targetEpoch.Add(1)
	g.mu.Unlock()
	return ep
}

func (g *carrierGate) gateLabel() string {
	if v := g.label.Load(); v != nil {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return "?"
}

func (g *carrierGate) SetLabel(s string) {
	g.label.Store(s)
}

func (g *carrierGate) ackLocked(n uint64) {
	popped := 0
	for popped < len(g.frames) && g.frames[popped].seq <= n {
		f := &g.frames[popped]
		g.hashBase, g.hashBaseSeq = f.h, f.seq
		g.storedByte -= int64(len(f.raw))
		g.streamBytes[f.sid] -= int64(len(f.raw))
		if g.streamBytes[f.sid] <= 0 {
			delete(g.streamBytes, f.sid)
		}
		f.raw = nil
		popped++
	}
	if popped > 0 {
		rem := len(g.frames) - popped
		if rem == 0 {
			if cap(g.frames) > 256 {
				g.frames = nil
			} else {
				g.frames = g.frames[:0]
			}
		} else {
			copy(g.frames, g.frames[popped:])
			clear(g.frames[rem:])
			g.frames = g.frames[:rem]
			if cap(g.frames) > 256 && rem*4 < cap(g.frames) {
				compacted := make([]retainedFrame, rem, rem*2)
				copy(compacted, g.frames)
				g.frames = compacted
			}
		}
	}
}

func (g *carrierGate) ack(n uint64) {
	g.mu.Lock()
	g.ackLocked(n)
	g.mu.Unlock()
	g.touchAckTime()
	g.notifyAck()
}

func (g *carrierGate) ackAndUnsuspend(expectedEpoch, n uint64) bool {
	g.mu.Lock()
	if g.targetEpoch.Load() != expectedEpoch {
		g.mu.Unlock()
		return false
	}
	g.ackLocked(n)
	g.suspended = false
	close(g.ackCh)
	g.ackCh = make(chan struct{})
	close(g.resumeCh)
	g.resumeCh = make(chan struct{})
	g.mu.Unlock()
	g.touchAckTime()
	return true
}

func (g *carrierGate) clearSuspendedForEpoch(expectedEpoch, peerRx uint64) bool {
	return g.ackAndUnsuspend(expectedEpoch, peerRx)
}

func (g *carrierGate) frameAtLocked(seq uint64) (*retainedFrame, bool) {
	if len(g.frames) == 0 {
		return nil, false
	}
	first := g.frames[0].seq
	if seq < first {
		return nil, false
	}
	idx := seq - first
	if idx < uint64(len(g.frames)) && g.frames[idx].seq == seq {
		return &g.frames[idx], true
	}
	for i := range g.frames {
		if g.frames[i].seq == seq {
			return &g.frames[i], true
		}
		if g.frames[i].seq > seq {
			break
		}
	}
	return nil, false
}

func (g *carrierGate) verifyRxHash(rx, h uint64) (ok bool, drift bool, local uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if rx == g.hashBaseSeq {
		return true, h != g.hashBase, g.hashBase
	}
	if f, found := g.frameAtLocked(rx); found {
		return true, f.h != h, f.h
	}
	return false, false, 0
}

func (g *carrierGate) unackedAge() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.frames) == 0 {
		return 0
	}
	return time.Since(g.frames[0].storedAt)
}

func (g *carrierGate) lastAckRecv() time.Time {
	g.ackRecvMu.Lock()
	defer g.ackRecvMu.Unlock()
	return g.lastAckTime
}

func (g *carrierGate) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if !g.policy.Enabled {
		return g.target.WriteMultiBuffer(mb)
	}
	if len(mb) == 0 {
		return nil
	}
	return g.writeCounted(mb)
}

func (g *carrierGate) writeCounted(mb buf.MultiBuffer) error {
	status, opt, metaLen, netByte, hasNet, ok := parseMetaPrefix(mb[0].Bytes())
	if !ok {
		return g.forwardUncounted(mb)
	}
	sid := uint16(0)
	if first := mb[0].Bytes(); len(first) >= 4 {
		sid = uint16(first[2])<<8 | uint16(first[3])
	}
	if !countedFrame(status, opt, metaLen, netByte, hasNet) {
		return g.forwardUncounted(mb)
	}
	var need int64
	for _, b := range mb {
		need += int64(len(b.Bytes()))
	}
	// Reserve credit before sendMu so a cap-blocked stream doesn't stall other senders.
	for {
		if err := g.reserve(need, sid); err != nil {
			buf.ReleaseMulti(mb)
			return err
		}
		g.sendMu.Lock()
		seq, retry, err := g.retain(mb, need, sid)
		if err != nil {
			g.sendMu.Unlock()
			return err
		}
		if !retry {
			defer g.sendMu.Unlock()
			return g.forwardRetained(seq)
		}
		g.sendMu.Unlock()
	}
}

func (g *carrierGate) forwardRetained(seq uint64) error {
	for {
		g.mu.Lock()
		if g.isDoneLocked() {
			g.mu.Unlock()
			return io.ErrClosedPipe
		}
		if g.suspended {
			g.mu.Unlock()
			if err := g.waitResume(); err != nil {
				return err
			}
			continue
		}
		g.mu.Unlock()

		g.flushMu.Lock()
		g.mu.Lock()
		if g.isDoneLocked() {
			g.mu.Unlock()
			g.flushMu.Unlock()
			return io.ErrClosedPipe
		}
		if g.suspended {
			g.mu.Unlock()
			g.flushMu.Unlock()
			if err := g.waitResume(); err != nil {
				return err
			}
			continue
		}
		if seq <= g.lastFlushMax && g.lastFlushEpoch == g.targetEpoch.Load() {
			g.mu.Unlock()
			g.flushMu.Unlock()
			return nil
		}
		target := g.target
		epoch := g.targetEpoch.Load()
		g.mu.Unlock()
		raw, ok := g.rawCopyOf(seq)
		if !ok {
			g.flushMu.Unlock()
			return nil
		}
		if err := target.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(raw)}); err != nil {
			g.flushMu.Unlock()
			g.requestSuspend()
			continue
		}
		traceWriteCount(epoch, seq)
		g.flushMu.Unlock()
		return nil
	}
}

func (g *carrierGate) setOnCarrierError(f func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.onCarrierError = f
}

func (g *carrierGate) reserve(need int64, sid uint16) error {
	g.mu.Lock()
	for g.storedByte+need > g.policy.MaxWorkerBuffer || g.streamBytes[sid]+need > g.policy.MaxStreamBuffer {
		if g.isDoneLocked() {
			g.mu.Unlock()
			return io.ErrClosedPipe
		}
		ackCh := g.ackCh
		done := g.done
		g.mu.Unlock()
		select {
		case <-ackCh:
		case <-done:
			return io.ErrClosedPipe
		}
		g.mu.Lock()
	}
	g.mu.Unlock()
	return nil
}

func (g *carrierGate) retain(mb buf.MultiBuffer, need int64, sid uint16) (seq uint64, retry bool, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.isDoneLocked() {
		buf.ReleaseMulti(mb)
		return 0, false, io.ErrClosedPipe
	}
	if g.storedByte+need > g.policy.MaxWorkerBuffer || g.streamBytes[sid]+need > g.policy.MaxStreamBuffer {
		return 0, true, nil
	}
	raw := make([]byte, 0, need)
	// Digest payload (mb[1:]) before releasing pooled buffers.
	var ln int
	hh := crc32.NewIEEE()
	for i, b := range mb {
		by := b.Bytes()
		raw = append(raw, by...)
		if i > 0 {
			ln += len(by)
			hh.Write(by)
		}
	}
	buf.ReleaseMulti(mb)
	g.tx.mu.Lock()
	g.tx.n++
	seq = g.tx.n
	g.tx.mu.Unlock()
	h := chainFP(g.hashTip, seq, sid, ln, hh.Sum32())
	g.hashTip, g.hashTipSeq = h, seq
	g.frames = append(g.frames, retainedFrame{seq: seq, sid: sid, raw: raw, storedAt: time.Now(), h: h})
	g.storedByte += int64(len(raw))
	g.streamBytes[sid] += int64(len(raw))
	traceRetain(g, seq, sid, ln, hh.Sum32())
	return seq, false, nil
}

func (g *carrierGate) rawCopyOf(seq uint64) ([]byte, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if f, ok := g.frameAtLocked(seq); ok {
		cp := make([]byte, len(f.raw))
		copy(cp, f.raw)
		return cp, true
	}
	return nil, false
}

func (g *carrierGate) requestSuspend() {
	g.mu.Lock()
	f := g.onCarrierError
	g.mu.Unlock()
	if f != nil {
		go f()
	}
}

func (g *carrierGate) isDoneLocked() bool {
	select {
	case <-g.done:
		return true
	default:
		return false
	}
}

func (g *carrierGate) waitResume() error {
	for {
		g.mu.Lock()
		if g.isDoneLocked() {
			g.mu.Unlock()
			return io.ErrClosedPipe
		}
		if !g.suspended {
			g.mu.Unlock()
			return nil
		}
		resumeCh := g.resumeCh
		done := g.done
		g.mu.Unlock()
		select {
		case <-resumeCh:
		case <-done:
			return io.ErrClosedPipe
		case <-time.After(time.Second):
		}
	}
}

func (g *carrierGate) forwardUncounted(mb buf.MultiBuffer) error {
	g.mu.Lock()
	if g.isDoneLocked() {
		g.mu.Unlock()
		buf.ReleaseMulti(mb)
		return io.ErrClosedPipe
	}
	if g.suspended {
		g.mu.Unlock()
		buf.ReleaseMulti(mb)
		return nil
	}
	target := g.target
	g.mu.Unlock()
	return target.WriteMultiBuffer(mb)
}

// writeAck schedules Ack{rx, hash} on a coalescing emitter off the reader loop
// (or records it for the rebind flush while suspended).
func (g *carrierGate) writeAck(rx, h uint64) {
	g.mu.Lock()
	if g.isDoneLocked() {
		g.mu.Unlock()
		return
	}
	if g.suspended {
		if !g.hasPending || rx > g.pendingAck {
			g.pendingAck = rx
			g.pendingHash = h
			g.hasPending = true
		}
		g.mu.Unlock()
		return
	}
	if !g.ackEmitPending || rx >= g.ackEmitRx {
		g.ackEmitRx = rx
		g.ackEmitHash = h
		g.ackEmitPending = true
	}
	if !g.ackEmitRunning {
		g.ackEmitRunning = true
		go g.drainAckEmit()
	}
	g.mu.Unlock()
}

func (g *carrierGate) drainAckEmit() {
	for {
		g.mu.Lock()
		if g.isDoneLocked() || !g.ackEmitPending {
			g.ackEmitRunning = false
			g.mu.Unlock()
			return
		}
		if g.suspended {
			if !g.hasPending || g.ackEmitRx > g.pendingAck {
				g.pendingAck = g.ackEmitRx
				g.pendingHash = g.ackEmitHash
				g.hasPending = true
			}
			g.ackEmitPending = false
			g.ackEmitRunning = false
			g.mu.Unlock()
			return
		}
		rx, h := g.ackEmitRx, g.ackEmitHash
		g.ackEmitPending = false
		target := g.target
		g.mu.Unlock()

		payload := encodeAck(AckPayload{RxCount: rx, Hash: h, HasHash: true})
		if err := writeControlFrame(target, SessionStatusAck, payload); err != nil {
			g.mu.Lock()
			if g.suspended && (!g.hasPending || rx > g.pendingAck) {
				g.pendingAck = rx
				g.pendingHash = h
				g.hasPending = true
			}
			g.mu.Unlock()
		}
	}
}

func (g *carrierGate) flushSince(peerRx uint64) error {
	return g.flushSinceEpoch(peerRx, g.targetEpoch.Load())
}

func (g *carrierGate) flushSinceEpoch(peerRx, expectedEpoch uint64) error {
	g.flushMu.Lock()
	defer g.flushMu.Unlock()
	if n := g.activeFlush.Add(1); n > 1 {
		errors.LogWarning(context.Background(), "multiplex resume: concurrent flush execution detected (canary)")
	}
	defer g.activeFlush.Add(-1)
	id := g.flushID.Add(1)
	epoch := expectedEpoch
	if g.targetEpoch.Load() != epoch {
		return errStaleEpoch
	}
	g.mu.Lock()
	if g.targetEpoch.Load() != epoch {
		g.mu.Unlock()
		return errStaleEpoch
	}
	var ackToSend, ackHashToSend uint64
	hasAck := g.hasPending
	if hasAck {
		ackToSend = g.pendingAck
		ackHashToSend = g.pendingHash
		g.hasPending = false
	}
	target := g.target
	low := peerRx
	var frames [][]byte
	var fseqs []uint64
	maxSent := low
	for _, f := range g.frames {
		if f.seq > low {
			cp := make([]byte, len(f.raw))
			copy(cp, f.raw)
			frames = append(frames, cp)
			fseqs = append(fseqs, f.seq)
			if f.seq > maxSent {
				maxSent = f.seq
			}
		}
	}
	g.mu.Unlock()
	errors.LogInfo(context.Background(), "multiplex resume: flush#", id, " ", g.gateLabel(), " peerRx ", peerRx, " fromSeq ", low+1, " toSeq ", maxSent, " frames ", len(frames))
	traceLogFlush(id, g.gateLabel(), fseqs)
	restorePendingAck := func() {
		if !hasAck {
			return
		}
		g.mu.Lock()
		if !g.hasPending || ackToSend > g.pendingAck {
			g.pendingAck = ackToSend
			g.pendingHash = ackHashToSend
			g.hasPending = true
		}
		g.mu.Unlock()
	}
	if hasAck {
		if g.targetEpoch.Load() != epoch {
			restorePendingAck()
			return errStaleEpoch
		}
		payload := encodeAck(AckPayload{RxCount: ackToSend, Hash: ackHashToSend, HasHash: true})
		if err := writeControlFrame(target, SessionStatusAck, payload); err != nil {
			restorePendingAck()
			return err
		}
	}
	for i, raw := range frames {
		if g.targetEpoch.Load() != epoch {
			return errStaleEpoch
		}
		if err := target.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytes(raw)}); err != nil {
			return err
		}
		traceWriteCount(epoch, fseqs[i])
	}
	g.mu.Lock()
	if g.targetEpoch.Load() != epoch {
		g.mu.Unlock()
		return errStaleEpoch
	}
	g.lastFlushMax, g.lastFlushEpoch = maxSent, epoch
	g.mu.Unlock()
	return nil
}
